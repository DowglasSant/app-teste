package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestGetUserHandler_NilEmail verifica que GET /users/2 não entra em panic
// quando o Email do usuário é nil (BUG 1 corrigido).
func TestGetUserHandler_NilEmail(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/users/2", nil)
	req.SetPathValue("id", "2")
	rr := httptest.NewRecorder()

	// Não deve panicar
	getUserHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("resposta inválida: %v", err)
	}
	if body["name"] != "Bob" {
		t.Errorf("esperado name=Bob, obtido %q", body["name"])
	}
	// Email nil deve ser retornado como string vazia
	if body["email"] != "" {
		t.Errorf("esperado email vazio, obtido %q", body["email"])
	}
}

// TestGetUserHandler_WithEmail verifica que usuários com email válido continuam funcionando.
func TestGetUserHandler_WithEmail(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/users/1", nil)
	req.SetPathValue("id", "1")
	rr := httptest.NewRecorder()

	getUserHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("resposta inválida: %v", err)
	}
	if body["email"] != "alice@example.com" {
		t.Errorf("esperado alice@example.com, obtido %q", body["email"])
	}
}

// TestGetUserHandler_NotFound verifica retorno 404 para id inexistente.
func TestGetUserHandler_NotFound(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/users/99", nil)
	req.SetPathValue("id", "99")
	rr := httptest.NewRecorder()

	getUserHandler(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("esperado 404, obtido %d", rr.Code)
	}
}

// TestDivideHandler_DivideByZero verifica que GET /divide?a=10&b=0 retorna 400
// sem panicar (BUG 2 corrigido).
func TestDivideHandler_DivideByZero(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/divide?a=10&b=0", nil)
	rr := httptest.NewRecorder()

	// Não deve panicar
	divideHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("esperado 400, obtido %d", rr.Code)
	}
}

// TestDivideHandler_OK verifica divisão normal.
func TestDivideHandler_OK(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/divide?a=10&b=2", nil)
	rr := httptest.NewRecorder()

	divideHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]int
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("resposta inválida: %v", err)
	}
	if body["result"] != 5 {
		t.Errorf("esperado result=5, obtido %d", body["result"])
	}
}

// TestProcessHandler_NilMap verifica que POST /process não panics com
// mapa nil (BUG 3 corrigido).
func TestProcessHandler_NilMap(t *testing.T) {
	payload := `{"key":"value","count":42}`
	req := httptest.NewRequest(http.MethodPost, "/process", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()

	// Não deve panicar
	processHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]any
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("resposta inválida: %v", err)
	}
	if body["key"] != "value" {
		t.Errorf("esperado key=value, obtido %v", body["key"])
	}
}

// TestProcessHandler_InvalidPayload verifica retorno 400 com JSON inválido.
func TestProcessHandler_InvalidPayload(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/process", bytes.NewBufferString("não é json"))
	rr := httptest.NewRecorder()

	processHandler(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("esperado 400, obtido %d", rr.Code)
	}
}

// TestHealthHandler verifica que /health retorna 200.
func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()

	healthHandler(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("esperado 200, obtido %d", rr.Code)
	}

	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("resposta inválida: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("esperado status=ok, obtido %q", body["status"])
	}
}
