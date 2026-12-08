package app

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"

	"github.com/leandrolor/cairn/internal/platform/config"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestServeHTTPDrainsInFlightRequests(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, ln, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			close(started)
			<-release
		}), quiet)
	}()

	status := make(chan int, 1)
	go func() {
		res, err := http.Get("http://" + ln.Addr().String())
		if err != nil {
			status <- 0
			return
		}
		res.Body.Close()
		status <- res.StatusCode
	}()

	<-started
	cancel()
	close(release)
	if code := <-status; code != 200 {
		t.Errorf("in-flight request got %d", code)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBadPostgresURL(t *testing.T) {
	cfg := config.Config{PostgresURL: "postgres://%zz"}
	if err := Serve(context.Background(), cfg, "all", quiet); err == nil {
		t.Error("serve: want error")
	}
	if err := Migrate(context.Background(), cfg, quiet); err == nil {
		t.Error("migrate: want error")
	}
}
