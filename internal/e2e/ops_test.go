//go:build integration

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bashful8/cairn/internal/catalog"
	"github.com/bashful8/cairn/internal/platform/app"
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
	// They are built per partition in the background, without blocking writes, and end up valid.
	built := func() bool {
		n, err := catalog.PendingIndexes(context.Background(), w.pool)
		return err == nil && n == 0
	}
	partitionIndexes := func() (n, partitions int) {
		ctx := context.Background()
		err := w.pool.QueryRow(ctx, `SELECT count(*) FROM pg_inherits h JOIN pg_class p ON p.oid=h.inhparent
			WHERE starts_with(p.relname,'attr_') AND p.relkind='I'`).Scan(&n)
		if err == nil {
			err = w.pool.QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent='events.events'::regclass`).Scan(&partitions)
		}
		if err != nil {
			t.Fatal(err)
		}
		return n, partitions
	}
	w.eventually("indexes built", func() bool {
		n, parts := partitionIndexes()
		return built() && parts == 1 && n == 2
	})
	// A partition made after the indexes were declared gets its own, whether Postgres creates them with
	// the partition or the builder has to.
	if _, err := w.pool.Exec(context.Background(), `CREATE TABLE events.events_2099_01 PARTITION OF events.events
		FOR VALUES FROM ('2099-01-01') TO ('2099-02-01')`); err != nil {
		t.Fatal(err)
	}
	if err := (&catalog.Store{Pool: w.pool}).BuildIndexes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n, parts := partitionIndexes(); !built() || parts != 2 || n != 4 {
		t.Fatalf("after a new partition: %d indexes on %d partitions", n, parts)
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

// A build interrupted at any point is finished by the next one: the child index may be missing, whole
// but not attached, or left invalid by a cancelled CREATE INDEX CONCURRENTLY.
func TestIndexBuildResumesAfterInterruption(t *testing.T) {
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1}}`)
	w.eventually("stored", func() bool { return w.count("event_code='sales.order.placed'") == 1 })
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := w.pool.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	store := &catalog.Store{Pool: w.pool}
	partition := "events_" + time.Now().UTC().Format("2006_01")
	parent := "attr_00000000000000000000000000000000_aaaaaaaaaaaa"
	sum := sha256.Sum256([]byte(parent + "/" + partition))
	child := "attrp_" + hex.EncodeToString(sum[:10])
	exec(`CREATE INDEX ` + parent + ` ON ONLY events.events USING hash ((payload->>'total')) WHERE event_code='x'`)
	built := func() bool { n, err := catalog.PendingIndexes(ctx, w.pool); return err == nil && n == 0 }
	if built() {
		t.Fatal("a declared index over an existing partition starts out valid")
	}

	// Whole but not attached: the crash fell between the two statements.
	exec(`CREATE INDEX ` + child + ` ON events.` + partition + ` USING hash ((payload->>'total')) WHERE event_code='x'`)
	if err := store.BuildIndexes(ctx); err != nil || !built() {
		t.Fatalf("attach: %v, built=%v", err, built())
	}

	// Invalid: a second index, whose child a cancelled concurrent build left behind.
	parent2 := "attr_00000000000000000000000000000000_bbbbbbbbbbbb"
	sum = sha256.Sum256([]byte(parent2 + "/" + partition))
	child2 := "attrp_" + hex.EncodeToString(sum[:10])
	exec(`CREATE INDEX ` + parent2 + ` ON ONLY events.events USING hash ((payload->>'total')) WHERE event_code='y'`)
	exec(`CREATE INDEX ` + child2 + ` ON events.` + partition + ` USING hash ((payload->>'total')) WHERE event_code='y'`)
	exec(`UPDATE pg_index SET indisvalid=false WHERE indexrelid='events.` + child2 + `'::regclass`)
	if err := store.BuildIndexes(ctx); err != nil || !built() {
		t.Fatalf("rebuild: %v, built=%v", err, built())
	}
	var valid bool
	if err := w.pool.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid='events.`+child2+`'::regclass`).Scan(&valid); err != nil || !valid {
		t.Fatalf("rebuilt index: valid=%v %v", valid, err)
	}
	// Nothing left to do is not an error, and a second builder does not wait for the first.
	if err := store.BuildIndexes(ctx); err != nil {
		t.Fatal(err)
	}
}
