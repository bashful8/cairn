//go:build integration

package e2e

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/leandrolor/cairn/internal/platform/app"
)

// Verifies: R-OPS-01
func TestStatusShowsBacklogWithoutExternalTools(t *testing.T) {
	w := newWorld(t, "single")
	admin, _ := w.start("admin")
	key := w.setup(admin, "default")
	api, _ := w.start("api")
	w.send(api, key, `{"code":"sales.order.placed","payload":{"total":1}}`)

	w.must(401, "GET", admin+"/status", key, "")
	got := w.must(200, "GET", admin+"/status", adminToken, "")
	if got["backlog_batches"] != 1.0 || got["dead_letters"] != 0.0 || got["database_bytes"] == 0.0 {
		t.Fatalf("status: %v", got)
	}
	w.start("worker")
	w.eventually("drained", func() bool {
		return w.must(200, "GET", admin+"/status", adminToken, "")["backlog_batches"] == 0.0
	})
}

// Verifies: R-OPS-01 — status answers during the stall it is meant to show.
func TestStatusWhileEventsAreLocked(t *testing.T) {
	w := newWorld(t, "single")
	admin, _ := w.start("admin")
	ctx := context.Background()
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE events.events IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	got := w.must(200, "GET", admin+"/status", adminToken, "")
	if got["warning"] == nil || got["unexported_rows"] != nil || got["database_bytes"] == 0.0 {
		t.Fatalf("status: %v", got)
	}
}

// Verifies: R-OPS-01 — a client sending bad events shows up in status.
func TestStatusCountsRejections(t *testing.T) {
	w := newWorld(t, "single")
	base, stop := w.start("all")
	key := w.setup(base, "default")
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1}}`)
	if status, got := w.call("POST", base+"/v1/events", key,
		`[{"code":"no.such.event"},{"code":"no.such.event"},{"code":"sales.order.placed"}]`); status != 202 {
		t.Fatal(status, got)
	}
	stop() // shutting down saves what was counted
	admin, _ := w.start("admin")
	got, _ := w.must(200, "GET", admin+"/status", adminToken, "")["rejected_since_yesterday"].(map[string]any)
	if got["default/shop unknown_code"] != 2.0 || got["default/shop schema_invalid"] != 1.0 {
		t.Fatalf("rejected: %v", got)
	}
}

// Verifies: R-PRF-01 (that `cairn bench` measures; the SLO itself needs the reference machine)
func TestBench(t *testing.T) {
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1}}`)
	res, err := app.Bench(t.Context(), base, key, "sales.order.placed", 500, 10, time.Second, `{"total":1}`)
	if err != nil || res.Failed != 0 || res.Accepted == 0 || res.P99 == 0 {
		t.Fatalf("%+v %v", res, err)
	}
	w.eventually("all stored", func() bool { return w.count("true") == res.Accepted+1 })
}

func TestIndexedAttributesAndSelfTelemetry(t *testing.T) {
	w := newWorld(t, "single")
	w.cfg.NoSelfTelemetry = false
	base, _ := w.start("all")
	key := w.setup(base, "default")
	o := base + "/admin/v1/orgs/default"
	schema := `{"type":"object","properties":{"total":{"type":"number"},"note":{"type":"string"}},"required":["total"]}`
	w.must(201, "POST", o+"/events", adminToken, `{"app":"shop","code":"sales.order.placed","schema":`+schema+`,"attributes":{"note":{"indexed":true},"total":{"indexed":true}}}`)
	indexes := func() (n int) {
		err := w.pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_indexes
			WHERE schemaname='events' AND tablename='events' AND indexname LIKE 'attr\_%'`).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if got := indexes(); got != 2 {
		t.Fatalf("indexes: %d", got)
	}
	// A value too long for a btree must still be stored.
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1,"note":"`+strings.Repeat("n", 20_000)+`"}}`)
	w.eventually("stored", func() bool { return w.count("event_code='sales.order.placed'") == 1 })
	w.eventually("self report", func() bool {
		var n int
		err := w.pool.QueryRow(context.Background(), "SELECT count(*) FROM events.events WHERE event_code='cairn.status.reported'").Scan(&n)
		return err == nil && n >= 1
	})

	for _, status := range []string{"deprecated", "retired"} {
		w.must(200, "POST", o+"/events/sales.order.placed/status", adminToken, `{"app":"shop","status":"`+status+`"}`)
	}
	if got := indexes(); got != 0 {
		t.Fatalf("indexes after retiring: %d", got)
	}
}

// The TypeScript SDK against the real server.
func TestTypeScriptSDKLive(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1}}`)
	cmd := exec.CommandContext(t.Context(), node, "--input-type=module", "-e", `
		import { Cairn } from "../../sdk/typescript/src/index.ts";
		const c = new Cairn({ url: process.env.URL, key: process.env.KEY });
		c.track("sales.order.placed", { payload: { total: 2 }, actor_id: "sdk" });
		c.track("no.such.event");
		const r = await c.flush();
		if (r.delivered !== 1 || r.rejected[0]?.code !== "unknown_code") throw new Error(JSON.stringify(r));`)
	cmd.Env = append(os.Environ(), "URL="+base, "KEY="+key)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	w.eventually("stored", func() bool { return w.count("actor_id='sdk'") == 1 })
}
