package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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
		"sku-003": {ID: "sku-003", Name: "Monitor Stand", Price: 7999, Stock: 1},
	}

	orderSeq atomic.Int64

	// FIX (BUG 1): totalOrders e totalRevenue agora usam atomic.Int64,
	// eliminando a data race causada por incrementos não-sincronizados em
	// múltiplas goroutines concorrentes.
	totalOrders  atomic.Int64
	totalRevenue atomic.Int64
)

// ── Inventory helpers ─────────────────────────────────────────────────────────

// reserveStock verifica disponibilidade e decrementa o estoque atomicamente.
//
// FIX (BUG 2 — TOCTOU): a versão anterior realizava o check sob RLock e
// liberava o lock antes de adquirir WLock para decrementar. O intervalo
// entre RUnlock e Lock criava uma janela de corrida onde duas goroutines
// concorrentes podiam ler o mesmo valor de estoque positivo, passar no
// check e ambas decrementarem — levando o estoque a valores negativos.
//
// A correção usa um único WLock cobrindo tanto o check quanto o decremento,
// eliminando completamente a janela de TOCTOU.
func reserveStock(productID string, qty int) (*Product, error) {
	inventoryMu.Lock()
	defer inventoryMu.Unlock()

	product, ok := inventory[productID]
	if !ok {
		return nil, fmt.Errorf("product not found: %s", productID)
	}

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
		totalOrders.Add(1) // FIX (BUG 1): uso de atomic
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	totalOrders.Add(1)                          // FIX (BUG 1): uso de atomic
	totalRevenue.Add(int64(result.Total))       // FIX (BUG 1): uso de atomic

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(result) //nolint:errcheck
}

func statsHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"total_orders":   totalOrders.Load(),
		"total_revenue":  totalRevenue.Load(),
		"order_sequence": orderSeq.Load(),
		"goroutines":     runtime.NumGoroutine(),
	}) //nolint:errcheck
}

// ── Order processing ──────────────────────────────────────────────────────────

// processOrder executa um pedido com deadline máximo de 5 segundos.
//
// FIX (BUG 3 — goroutine/timer leak): a versão anterior usava time.After(),
// que cria internamente um *time.Timer cujo canal nunca é drenado nem o
// timer cancelado quando o select retorna pelo caminho feliz (ch recebido
// antes do timeout). Isso mantinha o timer vivo no heap de timers do runtime
// Go pelos 5 segundos completos, acumulando vazamento sob carga.
//
// A correção usa time.NewTimer + defer timer.Stop(), garantindo que o timer
// seja liberado imediatamente após o select retornar, independente do caso
// selecionado.
func processOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	type outcome struct {
		result *OrderResult
		err    error
	}

	ch := make(chan outcome, 1)

	go func() {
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

	// FIX (BUG 3): timer explícito com Stop() no defer para evitar leak.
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
					"detail", "possible leak — check time.After usage in processOrder",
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
