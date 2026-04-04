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

// resetInventory reinicia o inventário para um estado conhecido antes de cada teste.
func resetInventory() {
	inventoryMu.Lock()
	defer inventoryMu.Unlock()
	inventory = map[string]*Product{
		"sku-001": {ID: "sku-001", Name: "Wireless Keyboard", Price: 4999, Stock: 10},
		"sku-002": {ID: "sku-002", Name: "USB-C Hub", Price: 2999, Stock: 5},
		"sku-003": {ID: "sku-003", Name: "Monitor Stand", Price: 7999, Stock: 1},
	}
	totalOrders.Store(0)
	totalRevenue.Store(0)
	orderSeq.Store(0)
}

// ── BUG 2: TOCTOU race em reserveStock ───────────────────────────────────────

// TestReserveStock_NoConcurrentOversell dispara N goroutines simultâneas
// tentando reservar o último item do sku-003 (stock=1). Após todas
// completarem, exatamente 1 deve ter sucesso e o estoque nunca deve ser
// negativo. Esse teste falha de forma confiável com a implementação bugada
// (RLock → RUnlock → Lock) e passa com a correção (WLock único).
// Execute com: go test -race -run TestReserveStock_NoConcurrentOversell
func TestReserveStock_NoConcurrentOversell(t *testing.T) {
	resetInventory()

	const goroutines = 20
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		successes int
		failures  int
	)

	// Barreira para disparar todas as goroutines ao mesmo tempo.
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // aguarda sinal simultâneo
			_, err := reserveStock("sku-003", 1)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
			} else {
				failures++
			}
		}()
	}

	close(start) // dispara todas ao mesmo tempo
	wg.Wait()

	// Exatamente 1 goroutine deve ter reservado com sucesso (stock inicial = 1).
	if successes != 1 {
		t.Errorf("esperado 1 sucesso, obtido %d (oversell detectado)", successes)
	}
	if failures != goroutines-1 {
		t.Errorf("esperado %d falhas, obtido %d", goroutines-1, failures)
	}

	// O estoque nunca pode ser negativo.
	inventoryMu.RLock()
	stock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()
	if stock < 0 {
		t.Errorf("estoque negativo detectado: %d — TOCTOU race não corrigida", stock)
	}
}

// TestReserveStock_ProductNotFound garante retorno correto para produto inexistente.
func TestReserveStock_ProductNotFound(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-999", 1)
	if err == nil {
		t.Fatal("esperado erro para produto inexistente, obtido nil")
	}
}

// TestReserveStock_InsufficientStock garante retorno correto quando qty > stock.
func TestReserveStock_InsufficientStock(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-003", 99)
	if err == nil {
		t.Fatal("esperado erro de estoque insuficiente, obtido nil")
	}
}

// TestReserveStock_ExactStock garante que reservar exatamente o estoque disponível funciona.
func TestReserveStock_ExactStock(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-003", 1)
	if err != nil {
		t.Fatalf("esperado sucesso ao reservar estoque exato, obtido: %v", err)
	}

	inventoryMu.RLock()
	stock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()
	if stock != 0 {
		t.Errorf("estoque deveria ser 0 após reserva, obtido %d", stock)
	}
}

// ── BUG 1: data race em totalOrders / totalRevenue ───────────────────────────

// TestAtomicCounters_NoConcurrentRace verifica que múltiplas ordens
// concorrentes resultam em contadores corretos. Deve ser executado com
// -race para detectar a data race da versão bugada.
func TestAtomicCounters_NoConcurrentRace(t *testing.T) {
	resetInventory()

	const goroutines = 10
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			totalOrders.Add(1)
			totalRevenue.Add(4999)
		}()
	}

	close(start)
	wg.Wait()

	if got := totalOrders.Load(); got != goroutines {
		t.Errorf("totalOrders: esperado %d, obtido %d", goroutines, got)
	}
	if got := totalRevenue.Load(); got != goroutines*4999 {
		t.Errorf("totalRevenue: esperado %d, obtido %d", goroutines*4999, got)
	}
}

// ── BUG 3: goroutine leak via time.After ─────────────────────────────────────

// TestProcessOrder_NoTimerLeak verifica que processOrder completa sem
// deixar recursos pendentes (o race detector + análise de goroutines
// capturaria o leak em escala; aqui verificamos a semântica funcional).
func TestProcessOrder_NoTimerLeak(t *testing.T) {
	resetInventory()

	result, err := processOrder(context.Background(), OrderRequest{
		ProductID: "sku-001",
		Quantity:  1,
	})
	if err != nil {
		t.Fatalf("processOrder falhou inesperadamente: %v", err)
	}
	if result == nil {
		t.Fatal("resultado não deveria ser nil")
	}
	if result.ProductID != "sku-001" {
		t.Errorf("product_id incorreto: %s", result.ProductID)
	}
	if result.Total != 4999 {
		t.Errorf("total incorreto: esperado 4999, obtido %d", result.Total)
	}
}

// TestProcessOrder_ContextCancelled verifica que o cancelamento de contexto
// é respeitado e retorna erro adequado.
func TestProcessOrder_ContextCancelled(t *testing.T) {
	resetInventory()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancela imediatamente

	_, err := processOrder(ctx, OrderRequest{
		ProductID: "sku-001",
		Quantity:  1,
	})
	if err == nil {
		t.Fatal("esperado erro de contexto cancelado, obtido nil")
	}
}

// ── Handlers HTTP ─────────────────────────────────────────────────────────────

func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	healthHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("falha ao decodificar resposta: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("status inesperado: %s", body["status"])
	}
}

func TestListProductsHandler(t *testing.T) {
	resetInventory()
	req := httptest.NewRequest(http.MethodGet, "/products", nil)
	rr := httptest.NewRecorder()
	listProductsHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperado 200, obtido %d", rr.Code)
	}

	var products []*Product
	if err := json.NewDecoder(rr.Body).Decode(&products); err != nil {
		t.Fatalf("falha ao decodificar resposta: %v", err)
	}
	if len(products) != 3 {
		t.Errorf("esperado 3 produtos, obtido %d", len(products))
	}
}

func TestCreateOrderHandler_Success(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 2})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusCreated {
		t.Errorf("esperado 201, obtido %d — body: %s", rr.Code, rr.Body.String())
	}

	var result OrderResult
	if err := json.NewDecoder(rr.Body).Decode(&result); err != nil {
		t.Fatalf("falha ao decodificar resposta: %v", err)
	}
	if result.Total != 4999*2 {
		t.Errorf("total incorreto: esperado %d, obtido %d", 4999*2, result.Total)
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
		t.Errorf("esperado 409, obtido %d", rr.Code)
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
		t.Errorf("esperado 400, obtido %d", rr.Code)
	}
}

func TestCreateOrderHandler_InvalidBody(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader([]byte("not-json")))
	rr := httptest.NewRecorder()
	createOrderHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("esperado 400, obtido %d", rr.Code)
	}
}

func TestStatsHandler(t *testing.T) {
	resetInventory()
	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	rr := httptest.NewRecorder()
	statsHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("esperado 200, obtido %d", rr.Code)
	}
}

// TestConcurrentOrders_StockNeverNegative é o teste de regressão principal
// para o BUG 2. Simula carga concorrente real sobre o endpoint de pedidos
// e garante que nenhum produto termine com estoque negativo.
func TestConcurrentOrders_StockNeverNegative(t *testing.T) {
	resetInventory()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", createOrderHandler)
	server := httptest.NewServer(mux)
	defer server.Close()

	const goroutines = 50
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			body, _ := json.Marshal(OrderRequest{ProductID: "sku-003", Quantity: 1})
			resp, err := http.Post(
				fmt.Sprintf("%s/orders", server.URL),
				"application/json",
				bytes.NewReader(body),
			)
			if err == nil {
				resp.Body.Close()
			}
		}()
	}

	close(start)
	wg.Wait()

	inventoryMu.RLock()
	stock := inventory["sku-003"].Stock
	inventoryMu.RUnlock()

	if stock < 0 {
		t.Errorf("estoque negativo após carga concorrente: %d — TOCTOU race não corrigida", stock)
	}
	// Stock inicial era 1, então deve ser 0 (uma reserva bem-sucedida) ou 1 (nenhuma).
	if stock > 1 {
		t.Errorf("estoque maior que inicial: %d — estado inesperado", stock)
	}
}
