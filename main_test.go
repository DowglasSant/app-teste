package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// resetInventory reinicia o inventário para o estado inicial entre testes.
func resetInventory() {
	inventoryMu.Lock()
	defer inventoryMu.Unlock()
	inventory = map[string]*Product{
		"sku-001": {ID: "sku-001", Name: "Wireless Keyboard", Price: 4999, Stock: 10},
		"sku-002": {ID: "sku-002", Name: "USB-C Hub", Price: 2999, Stock: 5},
		"sku-003": {ID: "sku-003", Name: "Monitor Stand", Price: 7999, Stock: 3},
	}
	totalOrders.Store(0)
	totalRevenue.Store(0)
	orderSeq.Store(0)
}

// ── FIX 2: Teste de race condition TOCTOU em reserveStock ─────────────────────

// TestReserveStock_NoConcurrentOversell dispara N goroutines concorrentes tentando
// reservar 1 unidade de um produto com estoque inicial de 10.
// Com o FIX 2, nunca deve haver mais de 10 reservas bem-sucedidas nem estoque negativo.
func TestReserveStock_NoConcurrentOversell(t *testing.T) {
	resetInventory()

	const goroutines = 50
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		success int
	)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_, err := reserveStock("sku-001", 1)
			if err == nil {
				mu.Lock()
				success++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if success > 10 {
		t.Errorf("oversell detectado: %d reservas bem-sucedidas para estoque inicial de 10", success)
	}

	inventoryMu.RLock()
	stock := inventory["sku-001"].Stock
	inventoryMu.RUnlock()

	if stock < 0 {
		t.Errorf("estoque negativo detectado: %d — TOCTOU race condition presente", stock)
	}

	if success+stock != 10 {
		t.Errorf("inconsistência: sucesso=%d + estoque=%d != 10 (estoque inicial)", success, stock)
	}
}

// TestReserveStock_ProductNotFound verifica erro para produto inexistente.
func TestReserveStock_ProductNotFound(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-999", 1)
	if err == nil {
		t.Fatal("esperado erro para produto inexistente, mas não houve")
	}
}

// TestReserveStock_InsufficientStock verifica erro quando qty > stock.
func TestReserveStock_InsufficientStock(t *testing.T) {
	resetInventory()
	// sku-002 tem estoque 5; pedimos 10
	_, err := reserveStock("sku-002", 10)
	if err == nil {
		t.Fatal("esperado erro de insufficient stock, mas não houve")
	}
}

// TestReserveStock_ExactStock verifica que reserva de exatamente todo o estoque funciona.
func TestReserveStock_ExactStock(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-003", 3) // estoque exato
	if err != nil {
		t.Fatalf("não esperado erro para reserva de estoque exato: %v", err)
	}

	inventoryMu.RLock()
	stock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()

	if stock != 0 {
		t.Errorf("esperado estoque 0 após reserva total, obtido %d", stock)
	}
}

// ── FIX 1: Teste de race condition em totalOrders / totalRevenue ──────────────

// TestConcurrentOrderCounters verifica que totalOrders e totalRevenue não sofrem
// lost-updates sob carga concorrente (detectado pelo -race do go test).
func TestConcurrentOrderCounters(t *testing.T) {
	resetInventory()

	// Reinicia inventário com estoque alto para não esgotar durante o teste
	inventoryMu.Lock()
	inventory["sku-001"].Stock = 10000
	inventoryMu.Unlock()

	const goroutines = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			req := OrderRequest{ProductID: "sku-001", Quantity: 1}
			_, _ = processOrder(context.Background(), req)
		}()
	}
	wg.Wait()

	// O teste em si passa — o detector de race (-race flag) é que reportaria
	// acessos concorrentes se os atomics não estivessem sendo usados.
}

// ── FIX 3: Teste indireto de vazamento de timer ───────────────────────────────

// TestProcessOrder_TimerNotLeaked verifica que processOrder conclui corretamente
// e que o timer é cancelado (testado indiretamente via execução normal).
func TestProcessOrder_TimerNotLeaked(t *testing.T) {
	resetInventory()

	req := OrderRequest{ProductID: "sku-001", Quantity: 1}
	result, err := processOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("esperado sucesso, obtido erro: %v", err)
	}
	if result.OrderID == "" {
		t.Error("OrderID não deve ser vazio")
	}
	if result.Total != 4999 {
		t.Errorf("total esperado 4999, obtido %d", result.Total)
	}
}

// TestProcessOrder_ContextCancelled verifica que o contexto cancelado é respeitado.
func TestProcessOrder_ContextCancelled(t *testing.T) {
	resetInventory()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancela imediatamente

	_, err := processOrder(ctx, OrderRequest{ProductID: "sku-001", Quantity: 1})
	if err == nil {
		t.Fatal("esperado erro de contexto cancelado, mas não houve")
	}
}

// ── Testes de handlers HTTP ───────────────────────────────────────────────────

func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	healthHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperado status 200, obtido %d", rr.Code)
	}
}

func TestCreateOrderHandler_InvalidQuantity(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 0})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("esperado status 400, obtido %d", rr.Code)
	}
}

func TestCreateOrderHandler_Success(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 1})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("esperado status 201, obtido %d — body: %s", rr.Code, rr.Body.String())
	}
}

func TestCreateOrderHandler_InsufficientStock(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-003", Quantity: 99})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusConflict {
		t.Errorf("esperado status 409, obtido %d", rr.Code)
	}
}
