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

	// orderSeq uses atomic correctly — intentional contrast to make a reviewer
	// think the developer is fluent with concurrency-safe operations.
	orderSeq atomic.Int64

	// BUG 1 — totalOrders and totalRevenue are incremented concurrently
	// without synchronization. A plain int64++ compiles to a load+add+store
	// sequence that is NOT atomic; under concurrent goroutines the CPU can
	// interleave these three steps, causing lost updates and silent drift.
	// `go test -race` catches this; regular tests won't.
	// The presence of atomic.Int64 above makes reviewers assume the author
	// understood the requirement — which is exactly why this slips through.
	totalOrders  int64
	totalRevenue int64
)

// ── Inventory helpers ─────────────────────────────────────────────────────────

// reserveStock checks availability then decrements stock.
//
// BUG 2 — TOCTOU (Time-Of-Check / Time-Of-Use) race condition.
//
// The availability check runs under RLock. That lock is RELEASED before
// acquiring WLock to perform the decrement. The gap between RUnlock and
// WLock is a race window: a second concurrent request can read the same
// (still-positive) stock value, pass the same availability check, and
// reach the decrement — causing both to subtract from stock independently,
// driving it negative (oversell).
//
// This pattern looks correct to most reviewers because every individual
// critical section is properly guarded. The bug lives in the transition
// between sections. Go's sync.RWMutex cannot atomically upgrade a read
// lock to a write lock, so developers commonly fall into this pattern.
//
// The fix is a single WLock covering both check and decrement.
func reserveStock(productID string, qty int) (*Product, error) {
	// Phase 1: read current stock under read lock.
	inventoryMu.RLock()
	product, ok := inventory[productID]
	if !ok {
		inventoryMu.RUnlock()
		return nil, fmt.Errorf("product not found: %s", productID)
	}
	available := product.Stock
	inventoryMu.RUnlock() // ← lock released here

	// ← RACE WINDOW: another goroutine can enter Phase 1, observe the same
	//   `available` value, pass the check below, and reach Phase 2 simultaneously.

	if available < qty {
		return nil, fmt.Errorf("insufficient stock: have %d, need %d", available, qty)
	}

	// Phase 2: decrement under write lock.
	inventoryMu.Lock()
	defer inventoryMu.Unlock()
	// Both racing goroutines eventually arrive here and each subtracts qty —
	// total deduction is 2×qty, stock can go negative.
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
		totalOrders++ // BUG 1: unprotected
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	totalOrders++                          // BUG 1: unprotected
	totalRevenue += int64(result.Total)    // BUG 1: unprotected

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(result) //nolint:errcheck
}

func statsHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"total_orders":   totalOrders,
		"total_revenue":  totalRevenue,
		"order_sequence": orderSeq.Load(),
		"goroutines":     runtime.NumGoroutine(),
	}) //nolint:errcheck
}

// ── Order processing ──────────────────────────────────────────────────────────

// processOrder executes an order with a hard deadline.
//
// BUG 3 — Goroutine leak via time.After.
//
// time.After(d) internally creates a time.Timer whose channel is sent to
// after d. When the order completes before the timeout fires (the common
// case), the select returns on the `ch` channel — but the underlying timer
// is NEVER stopped. It remains alive in the Go runtime's timer heap for the
// full 5 seconds, keeping the backing goroutine and channel allocated.
//
// At 200 requests/second this sustains ~1 000 leaked timer objects at any
// point in time. The goroutine count visible via /stats climbs steadily.
// Under sustained load this manifests as elevated memory and GC pressure.
//
// The fix is one line: replace time.After with time.NewTimer and call
// timer.Stop() in a defer. This is documented in the time.After godoc
// ("The underlying Timer will not be recovered by the garbage collector
// if the timer fires"), yet it appears frequently in real codebases.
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

	select {
	case res := <-ch:
		return res.result, res.err
	case <-time.After(5 * time.Second): // ← timer never cancelled on the happy path
		return nil, fmt.Errorf("order processing timeout")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ── Background auditor ────────────────────────────────────────────────────────

// auditInventory is the canary in the coalmine.
// When BUG 2 fires and stock goes negative, this goroutine logs level=ERROR —
// the pattern the watcher is configured to detect.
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

			// BUG 3 symptom: goroutine count grows under load.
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
