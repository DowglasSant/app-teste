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

	// FIX 1 — totalOrders e totalRevenue agora usam atomic.Int64,
	// garantindo incrementos seguros sob concorrência sem necessidade de mutex.
	totalOrders  atomic.Int64
	totalRevenue atomic.Int64
)

// ── Inventory helpers ─────────────────────────────────────────────────────────

// reserveStock verifica disponibilidade e decrementa o estoque atomicamente.
//
// FIX 2 — Eliminado o TOCTOU (Time-Of-Check / Time-Of-Use).
//
// Anteriormente, o check ocorria sob RLock e o decrement sob WLock separados,
// criando uma janela de corrida entre os dois. Agora ambas as operações
// (verificação e decremento) ocorrem dentro de um único WLock, tornando-as
// atômicas em relação a outras goroutines.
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

	// Check e decrement sob o mesmo WLock — sem janela de corrida.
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
		totalOrders.Add(1) // FIX 1: incremento atômico
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	totalOrders.Add(1)                        // FIX 1: incremento atômico
	totalRevenue.Add(int64(result.Total))     // FIX 1: incremento atômico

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
// FIX 3 — Eliminado o vazamento de goroutine/timer causado por time.After.
//
// time.After cria um timer interno que nunca é cancelado quando o select
// retorna pelo canal ch (caminho feliz), mantendo o timer vivo por 5 segundos.
// A correção usa time.NewTimer com defer timer.Stop(), garantindo que o timer
// seja liberado imediatamente após o select retornar, independentemente do motivo.
func processOrder(ctx context.Context, req OrderRequest) (*OrderResult, error) {
	type outcome struct {
		result *OrderResult
		err    error
	}

	ch := make(chan outcome, 1)

	go func() {
		// Simula latência variável de processamento (gateway de pagamento, escrita em DB, …)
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

	// FIX 3: usar time.NewTimer + defer Stop() em vez de time.After,
	// evitando que o timer fique vivo desnecessariamente após o select retornar.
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

// auditInventory monitora inconsistências no inventário.
// Com o FIX 2 aplicado, stock negativo não deve mais ocorrer.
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
