//go:build integration

package e2e

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Verifies: R-ING-01 when the worker process is killed while holding unacknowledged events
func TestKilledWorkerLosesNothing(t *testing.T) {
	w := newWorld(t, "single")
	admin, _ := w.start("admin")
	key := w.setup(admin, "default")
	api, _ := w.start("api")
	ctx := context.Background()

	bin := filepath.Join(t.TempDir(), "cairn")
	if out, err := exec.Command("go", "build", "-tags", "noduckdb", "-o", bin, "../../cmd/cairn").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	worker := func() *exec.Cmd {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		ln.Close()
		cmd := exec.Command(bin, "serve", "--mode=worker")
		cmd.Env = append(os.Environ(), "CAIRN_PG_URL="+w.cfg.PostgresURL, "CAIRN_NATS_URL="+w.cfg.NATSURL,
			"CAIRN_HTTP_ADDR="+addr, "CAIRN_STREAM_MAX_BYTES="+strconv.FormatInt(w.cfg.StreamMaxBytes, 10),
			"CAIRN_SELF_TELEMETRY=false", "ARCHIVE_TARGET=")
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		return cmd
	}

	const requests, each = 20, 100
	one := `{"code":"sales.order.placed","payload":{"total":1}}`
	for range requests {
		w.send(api, key, "["+strings.TrimSuffix(strings.Repeat(one+",", each), ",")+"]")
	}

	// Holding the table makes the worker stop between fetching and committing.
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE events.events IN EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	first := worker()
	w.eventually("worker blocked mid-insert", func() bool {
		var n int
		err := w.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&n)
		return err == nil && n > 0
	})
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	worker()
	// The killed worker's messages come back after the 30 s acknowledgement wait.
	deadline := time.Now().Add(90 * time.Second)
	for w.count("true") != requests*each {
		if time.Now().After(deadline) {
			t.Fatalf("stored %d of %d", w.count("true"), requests*each)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
