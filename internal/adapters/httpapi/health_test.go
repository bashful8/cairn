package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fake struct {
	name  string
	check func(context.Context) error
}

func (f fake) Name() string                    { return f.name }
func (f fake) Check(ctx context.Context) error { return f.check(ctx) }

func TestHealth(t *testing.T) {
	ok := fake{"postgres", func(context.Context) error { return nil }}
	bad := fake{"nats", func(context.Context) error { return errors.New("down") }}
	release := make(chan struct{})
	defer close(release)
	stuck := fake{"stuck", func(context.Context) error { <-release; return nil }}

	cases := []struct {
		name, method, path string
		checkers           []Checker
		code               int
		body               string
	}{
		{"live even if deps fail", "GET", "/healthz", []Checker{bad}, 200, `{"status":"ok"}`},
		{"ready", "GET", "/readyz", []Checker{ok}, 200, `{"status":"ok","checks":{"postgres":"ok"}}`},
		{"failing", "GET", "/readyz", []Checker{ok, bad}, 503, `{"status":"failing","checks":{"nats":"down","postgres":"ok"}}`},
		{"timeout", "GET", "/readyz", []Checker{stuck}, 503, `{"status":"failing","checks":{"stuck":"context deadline exceeded"}}`},
		{"method", "POST", "/healthz", nil, 405, "Method Not Allowed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			NewHealthHandler(c.checkers, 50*time.Millisecond).ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
			if got := strings.TrimSpace(rec.Body.String()); rec.Code != c.code || got != c.body {
				t.Fatalf("got %d %s, want %d %s", rec.Code, got, c.code, c.body)
			}
			if c.code != http.StatusMethodNotAllowed && rec.Header().Get("Content-Type") != "application/json" {
				t.Error("missing content type")
			}
		})
	}
}
