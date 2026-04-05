package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// resetInventory restaura o inventário e contadores para um estado conhecido.
func resetInventory() {
	inventoryMu.Lock()
	defer inventoryMu.Unlock()
	inventory = map[string]*Product{
		"sku-001": {ID: "sku-001", Name: "Wireless Keyboard", Price: 4999, Stock: 10},
		"sku-002": {ID: "sku-002", Name: "USB-C Hub", Price: 2999, Stock: 5},
		"sku-003": {ID: "sku-003", Name: "Monitor Stand", Price: 7999, Stock: 3},
	}
	orderSeq.Store(0)
	totalOrders.Store(0)
	totalRevenue.Store(0)
}

// ---------------------------------------------------------------------------
// FIX 2 — TOCTOU em reserveStock
// ---------------------------------------------------------------------------

// TestReserveStock_NoNegativeStock dispara N goroutines concorrentes tentando
// reservar 1 unidade do sku-003 (estoque inicial = 3). Ao final, o estoque
// nunca pode ser negativo e o total de reservas aceitas não pode exceder 3.
func TestReserveStock_NoNegativeStock(t *testing.T) {
	const (
		initialStock = 3
		goroutines   = 50
	)

	resetInventory()

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		success int
	)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := reserveStock("sku-003", 1)
			if err == nil {
				mu.Lock()
				success++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	// Exatamente initialStock pedidos devem ter sido aceitos.
	if success != initialStock {
		t.Errorf("esperava %d reservas bem-sucedidas, obteve %d", initialStock, success)
	}

	// Estoque final deve ser exatamente 0, nunca negativo.
	inventoryMu.RLock()
	finalStock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()

	if finalStock != 0 {
		t.Errorf("estoque final deveria ser 0, mas é %d", finalStock)
	}
}

// TestReserveStock_InsufficientStock garante erro ao tentar reservar mais do que há.
func TestReserveStock_InsufficientStock(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-003", 999)
	if err == nil {
		t.Fatal("esperava erro de estoque insuficiente, não obteve nenhum")
	}
}

// TestReserveStock_ProductNotFound garante erro para produto inexistente.
func TestReserveStock_ProductNotFound(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-999", 1)
	if err == nil {
		t.Fatal("esperava erro de produto não encontrado, não obteve nenhum")
	}
}

// ---------------------------------------------------------------------------
// FIX 1 — Contadores atômicos (totalOrders / totalRevenue)
// ---------------------------------------------------------------------------

// TestAtomicCounters_ConcurrentOrders verifica que totalOrders e totalRevenue
// são incrementados corretamente sob alta concorrência, sem perda de atualizações.
func TestAtomicCounters_ConcurrentOrders(t *testing.T) {
	resetInventory()

	// Aumenta o estoque para suportar muitos pedidos simultâneos.
	inventoryMu.Lock()
	inventory["sku-001"].Stock = 500
	inventoryMu.Unlock()

	const workers = 100
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := OrderRequest{ProductID: "sku-001", Quantity: 1}
			result, err := processOrder(context.Background(), req)
			if err != nil {
				return
			}
			totalOrders.Add(1)
			totalRevenue.Add(int64(result.Total))
		}()
	}
	wg.Wait()

	orders := totalOrders.Load()
	if orders != workers {
		t.Errorf("esperava %d pedidos, contabilizou %d", workers, orders)
	}

	expectedRevenue := int64(workers) * 4999
	if rev := totalRevenue.Load(); rev != expectedRevenue {
		t.Errorf("receita esperada %d, obtida %d", expectedRevenue, rev)
	}
}

// ---------------------------------------------------------------------------
// FIX 3 — Sem vazamento de timer em processOrder
// ---------------------------------------------------------------------------

// TestProcessOrder_ContextCancelled verifica que processOrder trata corretamente
// contextos já cancelados (simula timeout do cliente).
func TestProcessOrder_ContextCancelled(t *testing.T) {
	resetInventory()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancela imediatamente

	_, err := processOrder(ctx, OrderRequest{ProductID: "sku-001", Quantity: 1})
	if err == nil {
		t.Fatal("esperava erro de contexto cancelado, não obteve nenhum")
	}
}

// TestProcessOrder_Success valida o caminho feliz de processOrder.
func TestProcessOrder_Success(t *testing.T) {
	resetInventory()

	result, err := processOrder(context.Background(), OrderRequest{
		ProductID: "sku-001",
		Quantity:  2,
	})
	if err != nil {
		t.Fatalf("erro inesperado: %v", err)
	}
	if result.Quantity != 2 {
		t.Errorf("quantidade esperada 2, obtida %d", result.Quantity)
	}
	if result.Total != 4999*2 {
		t.Errorf("total esperado %d, obtido %d", 4999*2, result.Total)
	}
}

// ---------------------------------------------------------------------------
// Handlers HTTP
// ---------------------------------------------------------------------------

func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	healthHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperava status 200, obteve %d", rr.Code)
	}
}

func TestListProductsHandler(t *testing.T) {
	resetInventory()
	req := httptest.NewRequest(http.MethodGet, "/products", nil)
	rr := httptest.NewRecorder()
	listProductsHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperava status 200, obteve %d", rr.Code)
	}
	var products []*Product
	if err := json.NewDecoder(rr.Body).Decode(&products); err != nil {
		t.Fatalf("falha ao decodificar resposta: %v", err)
	}
	if len(products) != 3 {
		t.Errorf("esperava 3 produtos, obteve %d", len(products))
	}
}

func TestCreateOrderHandler_InvalidBody(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString("INVALID"))
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("esperava status 400, obteve %d", rr.Code)
	}
}

func TestCreateOrderHandler_InvalidQuantity(t *testing.T) {
	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 0})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBuffer(body))
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("esperava status 400, obteve %d", rr.Code)
	}
}

func TestCreateOrderHandler_Success(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-002", Quantity: 1})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBuffer(body))
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("esperava status 201, obteve %d", rr.Code)
	}
}

// TestCreateOrderHandler_NegativeStock garante que pedidos concorrentes via HTTP
// nunca deixam o estoque negativo — testa o fix TOCTOU de ponta a ponta.
func TestCreateOrderHandler_NegativeStock(t *testing.T) {
	resetInventory() // sku-003 começa com Stock=3

	const workers = 30
	var wg sync.WaitGroup
	results := make([]int, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			body, _ := json.Marshal(OrderRequest{ProductID: "sku-003", Quantity: 1})
			req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBuffer(body))
			rr := httptest.NewRecorder()
			createOrderHandler(rr, req)
			results[idx] = rr.Code
		}(i)
	}
	wg.Wait()

	var successCount int
	for _, code := range results {
		if code == http.StatusCreated {
			successCount++
		}
	}

	if successCount > 3 {
		t.Errorf("apenas 3 pedidos deveriam ter sido aceitos, mas %d foram", successCount)
	}

	inventoryMu.RLock()
	finalStock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()

	if finalStock < 0 {
		t.Errorf("estoque negativo detectado: %d — TOCTOU race ainda presente!", finalStock)
	}

	t.Logf("pedidos aceitos: %d/30 | estoque final: %d", successCount, finalStock)
}

func TestStatsHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	rr := httptest.NewRecorder()
	statsHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperava status 200, obteve %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// Teste de alta concorrência — cobertura ampla de todos os fixes
// ---------------------------------------------------------------------------

// TestHighConcurrency_AllFixes é um teste de fumaça que exercita os três fixes
// simultaneamente. Com o race detector (go test -race) detectaria races residuais.
func TestHighConcurrency_AllFixes(t *testing.T) {
	resetInventory()
	inventoryMu.Lock()
	for _, p := range inventory {
		p.Stock = 100
	}
	inventoryMu.Unlock()

	skus := []string{"sku-001", "sku-002", "sku-003"}
	var wg sync.WaitGroup

	// Pedidos concorrentes
	for i := 0; i < 60; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sku := skus[i%len(skus)]
			body, _ := json.Marshal(OrderRequest{ProductID: sku, Quantity: 1})
			req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBuffer(body))
			rr := httptest.NewRecorder()
			createOrderHandler(rr, req)
		}(i)
	}

	// Leituras concorrentes ao mesmo tempo
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/products", nil)
			rr := httptest.NewRecorder()
			listProductsHandler(rr, req)
		}()
	}

	wg.Wait()

	// Verifica integridade final do inventário
	inventoryMu.RLock()
	for id, p := range inventory {
		if p.Stock < 0 {
			t.Errorf("estoque negativo em %s: %d — race condition ainda presente!", id, p.Stock)
		}
	}
	inventoryMu.RUnlock()

	t.Logf("orders=%d revenue=%d", totalOrders.Load(), totalRevenue.Load())
}

// ---------------------------------------------------------------------------
// Benchmark
// ---------------------------------------------------------------------------

func BenchmarkReserveStock_Concurrent(b *testing.B) {
	inventoryMu.Lock()
	inventory["sku-001"].Stock = b.N + 1
	inventoryMu.Unlock()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			reserveStock("sku-001", 1) //nolint:errcheck
		}
		_ = fmt.Sprintf("%d", i)
	})
}
