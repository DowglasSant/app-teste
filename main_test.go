package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"
)

// resetInventory restaura o inventário para o estado inicial entre testes.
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

// ── BUG 2: TOCTOU em reserveStock ────────────────────────────────────────────

// TestReserveStock_NaoPermiteEstoqueNegativo verifica que requisições
// concorrentes nunca levam o estoque abaixo de zero (regressão do BUG 2).
func TestReserveStock_NaoPermiteEstoqueNegativo(t *testing.T) {
	resetInventory()

	// sku-003 começa com Stock=3. Disparamos 10 goroutines pedindo 1 unidade cada.
	// Apenas 3 devem ter sucesso; as demais devem receber erro de insufficient stock.
	const goroutines = 10
	const productID = "sku-003"
	const qty = 1

	var (
		wgReady sync.WaitGroup
		wgDone  sync.WaitGroup
		mu      sync.Mutex
		success int
		failure int
	)

	// Barreira para maximizar a concorrência: todas as goroutines aguardam
	// antes de chamar reserveStock ao mesmo tempo.
	startCh := make(chan struct{})

	wgReady.Add(goroutines)
	wgDone.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wgDone.Done()
			wgReady.Done()
			<-startCh // aguarda o sinal de largada

			_, err := reserveStock(productID, qty)
			mu.Lock()
			if err == nil {
				success++
			} else {
				failure++
			}
			mu.Unlock()
		}()
	}

	wgReady.Wait()  // espera todas estarem prontas
	close(startCh)  // largada simultânea
	wgDone.Wait()   // aguarda todas terminarem

	// Verifica que o estoque nunca ficou negativo.
	inventoryMu.RLock()
	finalStock := inventory[productID].Stock
	inventoryMu.RUnlock()

	if finalStock < 0 {
		t.Errorf("BUG 2 (TOCTOU): estoque ficou negativo: %d", finalStock)
	}

	// Exatamente 3 pedidos devem ter sido aceitos (Stock inicial = 3).
	if success != 3 {
		t.Errorf("esperado 3 pedidos aceitos, obteve %d (estoque final: %d)", success, finalStock)
	}
	if failure != goroutines-3 {
		t.Errorf("esperado %d pedidos rejeitados, obteve %d", goroutines-3, failure)
	}

	t.Logf("sucesso=%d falha=%d estoque_final=%d", success, failure, finalStock)
}

// TestReserveStock_ProdutoNaoEncontrado verifica retorno de erro correto.
func TestReserveStock_ProdutoNaoEncontrado(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-inexistente", 1)
	if err == nil {
		t.Fatal("esperava erro para produto inexistente, obteve nil")
	}
}

// TestReserveStock_EstoqueInsuficiente verifica rejeição quando qty > stock.
func TestReserveStock_EstoqueInsuficiente(t *testing.T) {
	resetInventory()
	_, err := reserveStock("sku-003", 99)
	if err == nil {
		t.Fatal("esperava erro de estoque insuficiente, obteve nil")
	}
}

// ── BUG 1: Contadores não-atômicos ────────────────────────────────────────────

// TestContadoresAtomicos_SemRaceCondition verifica que totalOrders e
// totalRevenue não sofrem lost updates sob carga concorrente (regressão do BUG 1).
// Execute com: go test -race ./... para detecção pelo race detector.
func TestContadoresAtomicos_SemRaceCondition(t *testing.T) {
	resetInventory()

	// Adiciona estoque suficiente para todos os pedidos.
	inventoryMu.Lock()
	inventory["sku-001"].Stock = 1000
	inventoryMu.Unlock()

	const workers = 50
	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			totalOrders.Add(1)
			totalRevenue.Add(4999)
		}()
	}

	wg.Wait()

	if got := totalOrders.Load(); got != workers {
		t.Errorf("BUG 1 (race em totalOrders): esperado %d, obteve %d", workers, got)
	}
	if got := totalRevenue.Load(); got != workers*4999 {
		t.Errorf("BUG 1 (race em totalRevenue): esperado %d, obteve %d", workers*4999, got)
	}
}

// ── BUG 3: Goroutine/timer leak via time.After ────────────────────────────────

// TestProcessOrder_SemLeakDeTimer verifica que goroutines não acumulam
// após múltiplos pedidos bem-sucedidos (regressão do BUG 3).
func TestProcessOrder_SemLeakDeTimer(t *testing.T) {
	resetInventory()

	inventoryMu.Lock()
	inventory["sku-001"].Stock = 200
	inventoryMu.Unlock()

	// Captura baseline de goroutines antes dos pedidos.
	runtime.GC()
	baseline := runtime.NumGoroutine()

	const requests = 30
	for i := 0; i < requests; i++ {
		_, err := processOrder(context.Background(), OrderRequest{
			ProductID: "sku-001",
			Quantity:  1,
		})
		if err != nil {
			t.Fatalf("pedido %d falhou inesperadamente: %v", i, err)
		}
	}

	// Aguarda timers potencialmente pendentes drenarem do scheduler.
	time.Sleep(100 * time.Millisecond)
	runtime.GC()

	after := runtime.NumGoroutine()
	leaked := after - baseline

	// Tolerância: permite até 5 goroutines extras (goroutines do runtime/teste).
	// Com BUG 3, cada pedido vaza 1 timer goroutine → esperaríamos ~30 extras.
	const tolerance = 5
	if leaked > tolerance {
		t.Errorf("BUG 3 (timer leak): %d goroutines extras detectadas após %d pedidos (baseline=%d, after=%d)",
			leaked, requests, baseline, after)
	}
	t.Logf("goroutines: baseline=%d após=%d delta=%d", baseline, after, leaked)
}

// ── Testes de handlers HTTP ───────────────────────────────────────────────────

func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	healthHandler(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("esperado 200, obteve %d", w.Code)
	}
	var body map[string]string
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("falha ao decodificar resposta: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("esperado status=ok, obteve %q", body["status"])
	}
}

func TestCreateOrderHandler_Sucesso(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 1})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	createOrderHandler(w, req)

	if w.Code != http.StatusCreated {
		t.Errorf("esperado 201, obteve %d — body: %s", w.Code, w.Body.String())
	}
	var result OrderResult
	if err := json.NewDecoder(w.Body).Decode(&result); err != nil {
		t.Fatalf("falha ao decodificar OrderResult: %v", err)
	}
	if result.ProductID != "sku-001" {
		t.Errorf("ProductID inesperado: %q", result.ProductID)
	}
}

func TestCreateOrderHandler_QuantidadeInvalida(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-001", Quantity: 0})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	createOrderHandler(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("esperado 400, obteve %d", w.Code)
	}
}

func TestCreateOrderHandler_EstoqueEsgotado(t *testing.T) {
	resetInventory()

	body, _ := json.Marshal(OrderRequest{ProductID: "sku-003", Quantity: 99})
	req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	createOrderHandler(w, req)

	if w.Code != http.StatusConflict {
		t.Errorf("esperado 409, obteve %d", w.Code)
	}
}

func TestStatsHandler(t *testing.T) {
	resetInventory()

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	w := httptest.NewRecorder()
	statsHandler(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("esperado 200, obteve %d", w.Code)
	}
	var stats map[string]any
	if err := json.NewDecoder(w.Body).Decode(&stats); err != nil {
		t.Fatalf("falha ao decodificar stats: %v", err)
	}
	for _, key := range []string{"total_orders", "total_revenue", "order_sequence", "goroutines"} {
		if _, ok := stats[key]; !ok {
			t.Errorf("campo ausente no stats: %q", key)
		}
	}
}
