package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ── Domain types ──────────────────────────────────────────────────────────────

type Product struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Price int    `json:"price"` // cents
	Stock int    `json:"stock"`
}

type OrderRequest struct {
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}

type OrderResult struct {
	OrderID   string `json:"order_id"`
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
	Total     int    `json:"total"` // cents
}

// ── Shared state ──────────────────────────────────────────────────────────────

var (
	inventoryMu sync.RWMutex
	inventory   = map[string]*Product{
		"sku-001": {ID: "sku-001", Name: "Wireless Keyboard", Price: 4999, Stock: 10},
		"sku-002": {ID: "sku-002", Name: "USB-C Hub", Price: 2999, Stock: 5},
		"sku-003": {ID: "sku-003", Name: "Monitor Stand", Price: 7999, Stock: 3},
	}

	orderSeq atomic.Int64

	// FIX 1 — totalOrders e totalRevenue promovidos de int64 para atomic.Int64.
	//
	// O bug original incrementava os contadores com ++ e += sem qualquer
	// sincronização. Essas operações compilam para load+add+store (três
	// instruções), e sob acesso concorrente as goroutines podem intercalar
	// essas etapas, causando lost-updates silenciosos no contador.
	//
	// atomic.Int64.Add executa uma única instrução atômica de hardware
	// (LOCK XADD em x86), eliminando a janela de corrida.
	totalOrders  atomic.Int64
	totalRevenue atomic.Int64
)

// ── Inventory helpers ─────────────────────────────────────────────────────────

// reserveStock verifica disponibilidade e decrementa o estoque de forma atômica.
//
// FIX 2 — Corrigida race condition TOCTOU (Time-Of-Check / Time-Of-Use).
//
// A implementação original realizava a leitura do estoque sob RLock e o
// decremento sob WLock separados. O intervalo entre o RUnlock e o Lock
// criava uma janela de corrida: duas goroutines podiam simultaneamente
// observar estoque positivo, passar na verificação, e cada uma subtrair
// qty independentemente — levando o estoque a valores negativos (oversell).
//
// A correção usa um único WLock cobrindo tanto a verificação quanto o
// decremento. Nenhuma outra goroutine pode observar ou modificar o estoque
// entre as duas operações enquanto o lock estiver ativo.
func reserveStock(productID string, qty int) (*Product, error) {
	inventoryMu.Lock()
	defer inventoryMu.Unlock()

	product, ok := inventory[productID]
	if !ok {
		return nil, fmt.Errorf("product not found: %s", productID)
	}

	// Verificação e decremento atômicos sob o mesmo WLock — sem janela de corrida.
	if product.Stock < qty {
		return nil, fmt.Errorf("insufficient stock: have %d, need %d", product.Stock, qty)
	}
	product.Stock -= qty
	return product, nil
}

// ── Handlers ──────────────────────────────────────────────────────────────────

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"}) //nolint:errcheck
}

func listProductsHandler(w http.ResponseWriter, _ *http.Request) {
	inventoryMu.RLock()
	defer inventoryMu.RUnlock()

	products := make([]*Product, 0, len(inventory))
	for _, p := range inventory {
		products = append(products, p)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(products) //nolint:errcheck
}

func getProductHandler(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	inventoryMu.RLock()
	product, ok := inventory[id]
	inventoryMu.RUnlock()

	if !ok {
		http.Error(w, "product not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(product) //nolint:errcheck
}

func createOrderHandler(w http.ResponseWriter, r *http.Request) {
	var req OrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if req.Quantity <= 0 {
		http.Error(w, "quantity must be positive", http.StatusBadRequest)
		return
	}

	result, err := processOrder(r.Context(), req)
	if err != nil {
		slog.Error("order failed", "product_id", req.ProductID, "qty", req.Quantity, "err", err)
		totalOrders.Add(1) // FIX 1: operação atômica
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	totalOrders.Add(1)                    // FIX 1: operação atômica
	totalRevenue.Add(int64(result.Total)) // FIX 1: operação atômica

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(result) //nolint:errcheck
}

func statsHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"total_orders":   totalOrders.Load(),  // FIX 1: leitura atômica
		"total_revenue":  totalRevenue.Load(), // FIX 1: leitura atômica
		"order_sequence": orderSeq.Load(),
		"goroutines":     runtime.NumGoroutine(),
	}) //nolint:errcheck
}

// ── Order processing ──────────────────────────────────────────────────────────

// processOrder executa um pedido com deadline máximo de 5 segundos.
//
// FIX 3 — Substituído time.After por time.NewTimer com defer timer.Stop().
//
// time.After(d) cria um timer interno que nunca é cancelado quando o select
// retorna por outro case (caminho feliz). O timer permanece vivo no heap do
// runtime pelo tempo total configurado (5s), acumulando vazamentos sob carga.
// A 200 req/s isso mantém ~1 000 timers ativos simultaneamente.
//
// Com time.NewTimer + Stop(), o timer é cancelado imediatamente ao sair
// do select via defer, liberando o recurso sem esperar o disparo.
func processOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	type outcome struct {
		result *OrderResult
		err    error
	}

	ch := make(chan outcome, 1)

	go func() {
		// Simulate variable processing latency (payment gateway, DB write, …)
		time.Sleep(time.Duration(rand.IntN(80)+20) * time.Millisecond)

		product, err := reserveStock(req.ProductID, req.Quantity)
		if err != nil {
			ch <- outcome{err: err}
			return
		}

		seq := orderSeq.Add(1)
		ch <- outcome{result: &OrderResult{
			OrderID:   fmt.Sprintf("ORD-%06d", seq),
			ProductID: req.ProductID,
			Quantity:  req.Quantity,
			Total:     product.Price * req.Quantity,
		}}
	}()

	// FIX 3: timer explicitamente cancelado ao sair do select.
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case res := <-ch:
		return res.result, res.err
	case <-timer.C:
		return nil, fmt.Errorf("order processing timeout")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ── Background auditor ────────────────────────────────────────────────────────

// auditInventory monitora a consistência do inventário periodicamente.
func auditInventory(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			inventoryMu.RLock()
			for id, p := range inventory {
				if p.Stock < 0 {
					slog.Error("inventory inconsistency detected",
						"product_id", id,
						"stock", p.Stock,
						"detail", "stock is negative — possible TOCTOU race in reserveStock",
					)
				}
			}
			inventoryMu.RUnlock()

			if n := runtime.NumGoroutine(); n > 30 {
				slog.Warn("goroutine count elevated",
					"goroutines", n,
					"detail", "possible timer leak — check processOrder",
				)
			}
		}
	}
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go auditInventory(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("GET /products", listProductsHandler)
	mux.HandleFunc("GET /products/{id}", getProductHandler)
	mux.HandleFunc("POST /orders", createOrderHandler)
	mux.HandleFunc("GET /stats", statsHandler)

	slog.Info("inventory service started", "addr", ":8080")
	if err := http.ListenAndServe(":8080", withLogging(mux)); err != nil {
		slog.Error("server terminated", "err", err)
	}
}

// ── Middleware ────────────────────────────────────────────────────────────────

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}

func withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)

		level := slog.LevelInfo
		if rw.status >= 500 {
			level = slog.LevelError
		} else if rw.status >= 400 {
			level = slog.LevelWarn
		}
		slog.Log(r.Context(), level, "request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rw.status,
			"duration", time.Since(start).String(),
		)
	})
}
