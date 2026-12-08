//go:build integration

package app

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/leandrolor/cairn/internal/platform/config"
	"github.com/leandrolor/cairn/internal/platform/testenv"
)

func TestMigrateThenServeIsReady(t *testing.T) {
	testenv.NATS(t) // skips when NATS is not configured
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	cfg := config.Config{
		HTTPAddr:    addr,
		PostgresURL: testenv.PostgresURL(t),
		NATSURL:     os.Getenv("CAIRN_TEST_NATS_URL"),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := Migrate(ctx, cfg, quiet); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, cfg, "all", quiet) }()

	var body []byte
	for range 100 {
		res, err := http.Get("http://" + addr + "/readyz")
		if err == nil {
			body, _ = io.ReadAll(res.Body)
			res.Body.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if want := `{"status":"ok","checks":{"nats":"ok","postgres":"ok"}}` + "\n"; string(body) != want {
		t.Errorf("readyz = %q", body)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
