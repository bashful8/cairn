// Package httpapi is the HTTP adapter.
package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Checker reports whether one dependency is usable.
type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

type health struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// NewHealthHandler serves GET /healthz → 200 {"status":"ok"} and GET /readyz → runs all checkers in parallel,
// each with timeout; 200 {"status":"ok","checks":{"postgres":"ok"}} or 503 {"status":"failing","checks":{"nats":"<error>"}}.
func NewHealthHandler(checkers []Checker, timeout time.Duration) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, health{Status: "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		results := make([]error, len(checkers))
		var wg sync.WaitGroup
		for i, c := range checkers {
			wg.Go(func() { results[i] = check(r.Context(), c, timeout) })
		}
		wg.Wait()

		code, body := http.StatusOK, health{Status: "ok", Checks: map[string]string{}}
		for i, c := range checkers {
			body.Checks[c.Name()] = "ok"
			if err := results[i]; err != nil {
				code, body.Status = http.StatusServiceUnavailable, "failing"
				body.Checks[c.Name()] = err.Error()
			}
		}
		writeJSON(w, code, body)
	})
	return mux
}

// check enforces the timeout even on a checker that ignores its context.
func check(ctx context.Context, c Checker, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Check(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body) // the client is gone if this fails
}
