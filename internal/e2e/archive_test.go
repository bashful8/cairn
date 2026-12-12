//go:build integration && !noduckdb

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/bashful8/cairn/internal/adapters/duck"
	"github.com/bashful8/cairn/internal/adapters/filestore"
	"github.com/bashful8/cairn/internal/archive"
	"github.com/bashful8/cairn/internal/catalog"
	"github.com/bashful8/cairn/internal/delta"
	"github.com/bashful8/cairn/internal/domain"
	"github.com/bashful8/cairn/internal/mcpserver"
	"github.com/bashful8/cairn/internal/platform/app"
)

// seed stores three events (two by u1, one by u2) with a PII attribute on the event.
func seed(t *testing.T) (*world, *archive.Archive) {
	w := newWorld(t, "single")
	base, stop := w.start("all")
	key := w.setup(base, "default")
	o := base + "/admin/v1/orgs/default"
	w.must(201, "POST", o+"/events", adminToken, `{"app":"shop","code":"sales.order.placed","schema":{"type":"object","properties":{"total":{"type":"number"},"email":{"type":"string"}},"required":["total"]},"attributes":{"email":{"pii":true}}}`)
	w.eventually("v2", func() bool {
		_, out := w.call("POST", base+"/v1/events", key, `{"code":"sales.order.placed","schema_version":2,"event_id":"x"}`)
		return out["rejected"].([]any)[0].(map[string]any)["code"] == "schema_invalid"
	})
	for i, actor := range []string{"u1", "u1", "u2"} {
		w.send(base, key, fmt.Sprintf(`{"code":"sales.order.placed","actor_id":%q,"payload":{"total":%d,"email":"%s@x.test"}}`, actor, i+1, actor))
	}
	w.eventually("stored", func() bool { return w.count("true") == 3 })
	stop()
	a := &archive.Archive{Pool: w.pool, Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}}
	return w, a
}

// tomorrow makes today's events a complete day.
func tomorrow() time.Time { return time.Now().Add(24 * time.Hour) }

const everything = "SELECT event_id, event_code, actor_id, occurred_at, payload FROM all_events ORDER BY event_id"

func snapshot(t *testing.T, a *archive.Archive, mask bool) string {
	t.Helper()
	res, err := a.Query(context.Background(), "default", everything, mask)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Verifies: R-ARC-01, R-ARC-03, R-QRY-01
func TestExportPruneAndQueryEquality(t *testing.T) {
	_, a := seed(t)
	ctx := context.Background()
	before := snapshot(t, a, false)
	if !strings.Contains(before, "u2@x.test") {
		t.Fatal(before)
	}
	if n, err := a.Export(ctx); err != nil || n != 0 {
		t.Fatalf("an incomplete day was exported: %d %v", n, err)
	}
	if rows, _, err := a.Prune(ctx, 0, 0); err != nil || rows != 0 {
		t.Fatalf("pruned unarchived rows: %d %v", rows, err)
	}
	a.Now = tomorrow
	if n, err := a.Export(ctx); err != nil || n != 3 {
		t.Fatalf("export: %d %v", n, err)
	}
	if n, err := a.Export(ctx); err != nil || n != 0 {
		t.Fatalf("second export: %d %v", n, err)
	}
	if got := snapshot(t, a, false); got != before {
		t.Fatalf("after export:\n%s\n%s", before, got)
	}
	if rows, parts, err := a.Prune(ctx, 0, 0); err != nil || rows != 3 || parts != 0 {
		t.Fatalf("prune: %d %d %v", rows, parts, err)
	}
	if got := snapshot(t, a, false); got != before {
		t.Fatalf("after prune:\n%s\n%s", before, got)
	}
	m, err := a.Manifests(ctx, "default")
	if err != nil || len(m) != 1 || m[0].Rows != 3 || !strings.Contains(m[0].Path, "org=default/received_date=") {
		t.Fatalf("manifest: %+v %v", m, err)
	}

	masked := snapshot(t, a, true)
	if strings.Contains(masked, "@x.test") || !strings.Contains(masked, "total") {
		t.Fatalf("mask: %s", masked)
	}
	for _, evil := range []string{
		"SELECT * FROM read_csv('/etc/passwd')",
		"COPY all_events TO '/tmp/cairn-leak.csv'",
		"SET enable_external_access = true",
	} {
		if _, err := a.Query(ctx, "default", evil, false); err == nil {
			t.Errorf("allowed: %s", evil)
		}
	}

	a.Now = func() time.Time { return time.Now().Add(100 * 24 * time.Hour) }
	if _, parts, err := a.Prune(ctx, 0, 90*24*time.Hour); err != nil || parts != 1 {
		t.Fatalf("retention: %d %v", parts, err)
	}
}

// Verifies: R-ARC-02
func TestRestoreRebuildsPostgres(t *testing.T) {
	w, a := seed(t)
	ctx := context.Background()
	before := snapshot(t, a, false)
	a.Now = tomorrow
	if _, err := a.Export(ctx); err != nil {
		t.Fatal(err)
	}
	audit := func() (n int) {
		if err := w.pool.QueryRow(ctx, "SELECT count(*) FROM ops.catalog_audit").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	history := audit()
	if _, err := a.Restore(ctx); err == nil {
		t.Fatal("restore over a live database must refuse")
	}
	if _, err := w.pool.Exec(ctx, "DROP SCHEMA catalog, events, views, ops CASCADE"); err != nil {
		t.Fatal(err)
	}
	if err := app.Migrate(ctx, w.cfg, quiet); err != nil {
		t.Fatal(err)
	}
	if n, err := a.Restore(ctx); err != nil || n != 3 {
		t.Fatalf("restore: %d %v", n, err)
	}
	if w.count("archived_at IS NOT NULL") != 3 {
		t.Fatal("rows not restored")
	}
	if got := snapshot(t, a, false); got != before {
		t.Fatalf("restored:\n%s\n%s", before, got)
	}
	var views int
	if err := w.pool.QueryRow(ctx, "SELECT count(*) FROM pg_views WHERE schemaname='views'").Scan(&views); err != nil || views != 1 {
		t.Fatalf("views: %d %v", views, err)
	}
	// The audit history comes back, and new entries continue after it.
	if got := audit(); got != history || history == 0 {
		t.Fatalf("audit: %d of %d", got, history)
	}
	store := &catalog.Store{Pool: w.pool}
	if _, err := store.CreateToken(ctx, "admin", w.org("default")); err != nil {
		t.Fatal(err)
	}
}

// Verifies: R-PRV-01
func TestSubjectExportAndPurge(t *testing.T) {
	w, a := seed(t)
	ctx := context.Background()
	a.Now = tomorrow
	if _, err := a.Export(ctx); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	if n, err := a.SubjectExport(ctx, "default", "u1", &out); err != nil || n != 2 {
		t.Fatalf("export: %d %v", n, err)
	}
	if strings.Contains(out.String(), "u2@") {
		t.Fatal("exported another subject")
	}
	a.Now = nil
	if _, err := a.SubjectPurge(ctx, "default", "u1"); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a, false); strings.Contains(got, "u1") || !strings.Contains(got, "u2") {
		t.Fatalf("after purge: %s", got)
	}
	if w.count("actor_id='u1'") != 0 {
		t.Fatal("hot rows remain")
	}

	// A late redelivery of the erased subject is dropped by the worker.
	base, _ := w.start("all")
	o := base + "/admin/v1/orgs/default"
	key := w.must(201, "POST", o+"/apps/shop/keys", adminToken, `{"env":"prod","kind":"secret"}`)["key"].(string)
	w.send(base, key, `[{"code":"sales.order.placed","actor_id":"u1","payload":{"total":1}},{"code":"sales.order.placed","actor_id":"u3","payload":{"total":1}}]`)
	w.eventually("u3 stored", func() bool { return w.count("actor_id='u3'") == 1 })
	if w.count("actor_id='u1'") != 0 {
		t.Fatal("denylist not applied")
	}
}

// Verifies: R-IMP-01
func TestImportIsIdempotentAndBypassesHotPath(t *testing.T) {
	w, a := seed(t)
	ctx := context.Background()
	line := func(id uuid.UUID, total int) string {
		return fmt.Sprintf(`{"code":"sales.order.placed","event_id":%q,"occurred_at":"2020-03-04T05:06:07Z","payload":{"total":%d}}`+"\n", id, total)
	}
	one, two := uuid.New(), uuid.New()
	for i, c := range []struct {
		file string
		want int
	}{{line(one, 1), 1}, {line(one, 1), 0}, {line(one, 1) + line(two, 2), 1}} {
		if n, err := a.Import(ctx, "default", "shop", "prod", strings.NewReader(c.file)); err != nil || n != c.want {
			t.Fatalf("import %d: %d %v", i, n, err)
		}
	}
	// Verifies: R-OPS-01 — an import must not look like an export.
	exports := func() (n int) {
		if err := w.pool.QueryRow(ctx, "SELECT count(*) FROM ops.export_state").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if exports() != 0 {
		t.Fatal("import recorded as an export")
	}
	if _, err := a.Export(ctx); err != nil || exports() != 1 {
		t.Fatalf("export not recorded: %d %v", exports(), err)
	}
	if _, err := a.Import(ctx, "default", "shop", "prod", strings.NewReader(line(uuid.New(), 1)+`{"code":"no.such.event"}`)); err == nil {
		t.Fatal("invalid file accepted")
	}
	res, err := a.Query(ctx, "default", "SELECT count(*) FROM all_events WHERE trust='imported'", false)
	if err != nil || fmt.Sprint(res.Rows[0][0]) != "2" {
		t.Fatalf("query: %v %v", res.Rows, err)
	}
	if w.count("trust='imported'") != 0 {
		t.Fatal("import touched Postgres")
	}
	// Verifies: R-ARC-02, R-PRV-01 — imports meet the rules that restore and privacy rely on.
	odd := func(extra string) string {
		return `{"code":"sales.order.placed","event_id":"` + uuid.NewString() +
			`","occurred_at":"2024-02-01T00:00:00Z","payload":{"total":1},` + extra + "}\n"
	}
	if _, err := a.Import(ctx, "default", "shop", "prod", strings.NewReader(odd(`"actor_id":"a\u0000b"`))); err == nil {
		t.Fatal("U+0000 accepted")
	}
	if n, err := a.Import(ctx, "default", "shop", "prod", strings.NewReader(odd(`"ip":"203.0.113.77"`))); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	full, err := a.Query(ctx, "default", "SELECT ip FROM all_events WHERE ip LIKE '203.%'", false)
	if err != nil || len(full.Rows) != 1 || full.Rows[0][0] != "203.0.113.0" {
		t.Fatalf("ip: %v %v", full.Rows, err)
	}
}

// Verifies: R-MCP-01, R-MCP-02
func TestMCPDiscoversAndOnlyDrafts(t *testing.T) {
	w, a := seed(t)
	ctx := context.Background()
	server, client := mcp.NewInMemoryTransports()
	ss, err := mcpserver.New(&catalog.Store{Pool: w.pool}, a, w.org("default")).Connect(ctx, server, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "0"}, nil).Connect(ctx, client, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	call := func(name string, args map[string]any) (string, bool) {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(res)
		return string(b), res.IsError
	}
	if got, bad := call("list_events", nil); bad || !strings.Contains(got, "sales.order.placed") {
		t.Fatalf("list: %s", got)
	}
	draft := map[string]any{"app": "shop", "code": "sales.order.shipped", "description": "d", "schema": map[string]any{"type": "object"}}
	if got, bad := call("propose_event", draft); bad || !strings.Contains(got, "draft") {
		t.Fatalf("propose: %s", got)
	}
	draft["code"] = "sales.order.placed"
	if got, bad := call("propose_event", draft); !bad {
		t.Fatalf("changed a live event: %s", got)
	}
	var live int
	if err := w.pool.QueryRow(ctx, "SELECT count(*) FROM catalog.event_definitions WHERE status<>'draft'").Scan(&live); err != nil || live != 1 {
		t.Fatalf("live events: %d %v", live, err)
	}
	got, bad := call("query", map[string]any{"sql": everything})
	if bad || strings.Contains(got, "@x.test") {
		t.Fatalf("query must mask PII: %s", got)
	}
}

// deltaTable replays the Delta log of an organization through the archive's store, and checks that every
// file it lists exists.
func deltaTable(t *testing.T, a *archive.Archive, org string) delta.State {
	t.Helper()
	ctx := context.Background()
	root := "archive/org=" + org + "/"
	paths, err := a.Store.List(ctx, root+delta.LogDir)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(paths) // names carry the version, zero-padded
	var commits [][]byte
	for _, p := range paths {
		if _, ok := delta.ParseVersion(p); !ok {
			continue
		}
		local, err := a.Store.Local(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(local)
		if err != nil {
			t.Fatal(err)
		}
		commits = append(commits, data)
	}
	st, err := delta.Replay(commits)
	if err != nil {
		t.Fatal(err)
	}
	present, err := a.Store.List(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	for p := range st.Files {
		if !slices.Contains(present, root+p) {
			t.Fatalf("the table lists a file that is not there: %s", p)
		}
	}
	return st
}

// sameAsManifests fails unless the table lists exactly the parts the manifests do, with their row counts.
func sameAsManifests(t *testing.T, a *archive.Archive) delta.State {
	t.Helper()
	st := deltaTable(t, a, "default")
	ms, err := a.Manifests(context.Background(), "default")
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != len(st.Files) {
		t.Fatalf("%d manifests, %d files in the table: %+v", len(ms), len(st.Files), st.Files)
	}
	for _, m := range ms {
		f, ok := st.Files[strings.TrimPrefix(m.Path, "archive/org=default/")]
		if !ok || f.Rows != m.Rows {
			t.Fatalf("part %s: %+v", m.Path, f)
		}
	}
	return st
}

// Verifies: R-ARC-04
func TestDeltaTableTracksExportImportAndPurge(t *testing.T) {
	_, a := seed(t)
	a.Delta = true
	ctx := context.Background()

	a.Now = tomorrow
	if _, err := a.Export(ctx); err != nil {
		t.Fatal(err)
	}
	st := sameAsManifests(t, a)
	if st.Version != 0 || len(st.Files) != 1 {
		t.Fatalf("after export: %+v", st)
	}
	if n, err := a.Export(ctx); err != nil || n != 0 || deltaTable(t, a, "default").Version != 0 {
		t.Fatalf("an export that did nothing wrote to the log: %d %v", n, err)
	}
	ds, err := a.DeltaStatus(ctx)
	if got := ds["default"]; err != nil || got.Version != 0 || got.Files != 1 || !got.InSync() {
		t.Fatalf("status of a synced table: %+v %v", ds, err)
	}
	// A manifest the log does not list (a crashed sync) shows up as out of sync, and delta-sync repairs it.
	if err := a.Store.Delete(ctx, "archive/org=default/_delta_log/"+fmt.Sprintf("%020d.json", 0)); err != nil {
		t.Fatal(err)
	}
	if ds, err = a.DeltaStatus(ctx); err != nil || ds["default"].Version != -1 || ds["default"].InSync() {
		t.Fatalf("status of a missing log: %+v %v", ds, err)
	}
	if n, err := a.SyncDelta(ctx, ""); err != nil || n != 1 {
		t.Fatalf("repair: %d %v", n, err)
	}
	if ds, err = a.DeltaStatus(ctx); err != nil || !ds["default"].InSync() {
		t.Fatalf("status after repair: %+v %v", ds, err)
	}

	line := `{"code":"sales.order.placed","event_id":%q,"occurred_at":"2020-03-04T05:06:07Z","payload":{"total":1}}` + "\n"
	if _, err := a.Import(ctx, "default", "shop", "prod", strings.NewReader(fmt.Sprintf(line, uuid.New()))); err != nil {
		t.Fatal(err)
	}
	if st := sameAsManifests(t, a); st.Version != 1 || len(st.Files) != 2 {
		t.Fatalf("after import: %+v", st)
	}

	// The erased part leaves the table in the same entry that adds its replacement.
	before := deltaTable(t, a, "default").Files
	if _, err := a.SubjectPurge(ctx, "default", "u1"); err != nil {
		t.Fatal(err)
	}
	st = sameAsManifests(t, a)
	if st.Version != 2 || len(st.Files) != 2 {
		t.Fatalf("after purge: %+v", st)
	}
	changed := 0
	for p := range before {
		if _, ok := st.Files[p]; !ok {
			changed++
		}
	}
	if changed != 1 {
		t.Fatalf("purge replaced %d parts, want 1", changed)
	}

	// Retention removes parts from the table before the files go.
	a.Now = func() time.Time { return time.Now().Add(100 * 24 * time.Hour) }
	if _, parts, err := a.Prune(ctx, 0, 90*24*time.Hour); err != nil || parts == 0 {
		t.Fatalf("retention: %d %v", parts, err)
	}
	sameAsManifests(t, a)
}

// Without the flag the archive is what it was: no log.
func TestNoDeltaLogByDefault(t *testing.T) {
	_, a := seed(t)
	a.Now = tomorrow
	if _, err := a.Export(context.Background()); err != nil {
		t.Fatal(err)
	}
	root := a.Store.(filestore.Store).Root
	if _, err := os.Stat(filepath.Join(root, "archive", "org=default", delta.LogDir)); !os.IsNotExist(err) {
		t.Fatalf("a Delta log was written without CAIRN_ARCHIVE_DELTA: %v", err)
	}
}

// A query refuses an oversized hot set before reading it, and says what to do about it.
func TestQueryRefusesTooManyUnexportedEvents(t *testing.T) {
	_, a := seed(t)
	ctx := context.Background()
	if _, err := a.Query(ctx, "default", "SELECT count(*) FROM all_events", false); err != nil {
		t.Fatal(err)
	}
	a.HotLimit = 1
	_, err := a.Query(ctx, "default", "SELECT count(*) FROM all_events", false)
	if err == nil || !strings.Contains(err.Error(), "more than 1 events are not exported") ||
		!strings.Contains(err.Error(), "midnight UTC") {
		t.Fatalf("got %v", err)
	}
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("not reported as the caller's problem: %v", err)
	}
}
