package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"time"
)

// User representa um usuário do sistema.
type User struct {
	ID    int
	Name  string
	Email *string // ponteiro — pode ser nil, o que vai causar panic
}

func strPtr(s string) *string { return &s }

// users é o "banco de dados" em memória.
// BUG 1: User 2 tem Email nil — qualquer acesso a *user.Email vai panicar.
var users = map[int]*User{
	1: {ID: 1, Name: "Alice", Email: strPtr("alice@example.com")},
	2: {ID: 2, Name: "Bob", Email: nil}, // <- Email nil intencional
	3: {ID: 3, Name: "Carol", Email: strPtr("carol@example.com")},
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	mux := http.NewServeMux()

	// Rotas normais
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("GET /users/{id}", getUserHandler)
	mux.HandleFunc("GET /divide", divideHandler)
	mux.HandleFunc("POST /process", processHandler)

	// Rota de trigger manual para testes
	mux.HandleFunc("GET /trigger/{bug}", triggerHandler)

	// Middleware de recovery — captura panics, loga como ERROR e retorna 500
	handler := withRecovery(withLogging(mux))

	// Goroutine com bug que gera erros periódicos
	// BUG 3: tenta escrever em mapa nil a cada 45 segundos
	go buggyWorker()

	slog.Info("app-teste: servidor iniciado", "addr", ":8080")
	if err := http.ListenAndServe(":8080", handler); err != nil {
		slog.Error("servidor encerrado", "err", err)
	}
}

// healthHandler sempre retorna 200 — usado pelo agente para health check.
func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"}) //nolint:errcheck
}

// getUserHandler retorna dados de um usuário.
// BUG 1: dereferences *user.Email sem checar nil → panic em user 2.
func getUserHandler(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		http.Error(w, "id inválido", http.StatusBadRequest)
		return
	}

	user, ok := users[id]
	if !ok {
		http.Error(w, "usuário não encontrado", http.StatusNotFound)
		return
	}

	// BUG: *user.Email vai panicar quando Email == nil (user id=2)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{ //nolint:errcheck
		"name":  user.Name,
		"email": *user.Email,
	})
}

// divideHandler divide dois números.
// BUG 2: divisão por zero quando b=0 → panic.
func divideHandler(w http.ResponseWriter, r *http.Request) {
	a, _ := strconv.Atoi(r.URL.Query().Get("a"))
	b, _ := strconv.Atoi(r.URL.Query().Get("b"))

	// BUG: sem checar b == 0
	result := a / b

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"result": result}) //nolint:errcheck
}

// processHandler processa um payload JSON.
// BUG: escreve em mapa não inicializado quando cache é nil.
func processHandler(w http.ResponseWriter, r *http.Request) {
	var payload map[string]any
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "payload inválido", http.StatusBadRequest)
		return
	}

	// BUG: cache nunca é inicializado — escrita vai panicar
	var cache map[string]any
	for k, v := range payload {
		cache[k] = v // panic: assignment to entry in nil map
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(cache) //nolint:errcheck
}

// triggerHandler aciona bugs manualmente via GET /trigger/{bug}.
// Útil para testar o watcher sem esperar o worker.
func triggerHandler(w http.ResponseWriter, r *http.Request) {
	bug := r.PathValue("bug")
	switch bug {
	case "nil-pointer":
		// Aciona bug 1: GET /users/2
		getUserHandler(w, r.WithContext(r.Context()))
		http.Redirect(w, r, "/users/2", http.StatusFound)
	case "divide-zero":
		// Redireciona para rota com divisão por zero
		http.Redirect(w, r, "/divide?a=10&b=0", http.StatusFound)
	case "nil-map":
		// Aciona processHandler com payload válido
		http.Redirect(w, r, "/process", http.StatusFound)
	default:
		http.Error(w, "bug desconhecido. opções: nil-pointer, divide-zero, nil-map", http.StatusBadRequest)
	}
}

// buggyWorker roda em background e falha periodicamente.
// BUG 3: tenta escrever em mapa nil, gerando panic a cada 45s.
func buggyWorker() {
	ticker := time.NewTicker(45 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		func() {
			defer func() {
				if r := recover(); r != nil {
					slog.Error("PANIC no worker background",
						"error", r,
						"stack", string(debug.Stack()),
					)
				}
			}()

			var cache map[string]int // nil map — intencional
			cache["tick"] = 1       // panic: assignment to entry in nil map
		}()
	}
}

// ── Middlewares ──────────────────────────────────────────────────────────────

// withRecovery captura panics, loga como ERROR com stack trace e retorna 500.
// Sem esse middleware, um panic derrubaria o servidor inteiro.
func withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("PANIC recovered",
					"error", rec,
					"path", r.URL.Path,
					"method", r.Method,
					"stack", string(debug.Stack()),
				)
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// withLogging loga cada requisição com método, path, status e duração.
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

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}
