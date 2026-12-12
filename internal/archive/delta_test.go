//go:build !noduckdb

package archive

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/bashful8/cairn/internal/adapters/duck"
	"github.com/bashful8/cairn/internal/adapters/filestore"
	"github.com/bashful8/cairn/internal/delta"
	"github.com/bashful8/cairn/internal/domain"
)

// These tests need no database: they use the same codec, store and manifests as an export, and check the
// Delta log against them.

var day = time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)

func newEvent(org, app, code string, at time.Time, n int) *domain.Event {
	return &domain.Event{
		EventID: uuid.New(), OrgID: uuid.NewSHA1(uuid.NameSpaceDNS, []byte(org)), AppID: uuid.NewSHA1(uuid.NameSpaceDNS, []byte(app)),
		Org: org, App: app, Env: "prod", Code: code, SchemaVersion: 1,
		OccurredAt: at.Add(1234 * time.Microsecond), ReceivedAt: at.Add(time.Second), ActorID: fmt.Sprintf("u%d", n),
		Trust: "signed", Context: json.RawMessage("{}"), Payload: json.RawMessage(fmt.Sprintf(`{"total":%d}`, n)),
	}
}

// putPart does what writePart does, minus the Postgres index.
func putPart(t *testing.T, a *Archive, dir string, m Manifest, events []*domain.Event) Manifest {
	t.Helper()
	ctx := context.Background()
	local := filepath.Join(t.TempDir(), "part.parquet")
	if err := a.Codec.Write(ctx, local, events); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(local)
	if err != nil {
		t.Fatal(err)
	}
	m.Path, m.Rows, m.Bytes, m.Stats = dir+"/"+partName(events), len(events), fi.Size(), statsOf(events)
	if err := a.Store.Put(ctx, m.Path, local); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.putBytes(ctx, manifestPath(m.Path), data); err != nil {
		t.Fatal(err)
	}
	return m
}

func dropPart(t *testing.T, a *Archive, path string) {
	t.Helper()
	ctx := context.Background()
	if err := a.Store.Delete(ctx, manifestPath(path)); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.Delete(ctx, path); err != nil {
		t.Fatal(err)
	}
}

func commits(t *testing.T, a *Archive, org string) []string {
	t.Helper()
	paths, err := a.Store.List(context.Background(), tableRoot(org)+delta.LogDir)
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func deltaFiles(t *testing.T, a *Archive, org string) delta.State {
	t.Helper()
	st, err := a.loadDelta(context.Background(), org)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestDeltaLogFollowsTheManifests(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	a := &Archive{Store: filestore.Store{Root: root}, Codec: duck.Codec{}, Delta: true, Now: func() time.Time { return day.Add(36 * time.Hour) }}

	daily := "archive/org=acme/received_date=2026-12-09/app=shop"
	p1 := putPart(t, a, daily, Manifest{Org: "acme", App: "shop", Day: "2026-12-09"}, []*domain.Event{
		newEvent("acme", "shop", "sales.order.placed", day.Add(time.Hour), 1),
		newEvent("acme", "shop", "sales.order.refunded", day.Add(2*time.Hour), 2),
	})
	imp := putPart(t, a, "archive/org=acme/imports/occurred_month=2020-01", Manifest{Org: "acme", App: "shop", Day: "2020-01"},
		[]*domain.Event{newEvent("acme", "shop", "sales.order.placed", time.Date(2020, 1, 5, 0, 0, 0, 0, time.UTC), 3)})
	other := putPart(t, a, "archive/org=other/received_date=2026-12-09/app=x", Manifest{Org: "other", App: "x", Day: "2026-12-09"},
		[]*domain.Event{newEvent("other", "x", "a.b.c", day, 4)})

	// Nothing is written without the flag.
	a.Delta = false
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true}, nil); err != nil || len(commits(t, a, "acme")) != 0 {
		t.Fatal("synced with Delta off", err)
	}
	a.Delta = true

	orgs, err := a.archiveOrgs(ctx)
	if err != nil || strings.Join(orgs, ",") != "acme,other" {
		t.Fatal(orgs, err)
	}
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true, "other": true}, nil); err != nil {
		t.Fatal(err)
	}
	st := deltaFiles(t, a, "acme")
	if st.Version != 0 || len(st.Files) != 2 || st.Files["received_date=2026-12-09/app=shop/"+partFile(p1)].Rows != 2 ||
		st.Files["imports/occurred_month=2020-01/"+partFile(imp)].Rows != 1 {
		t.Fatalf("%+v", st)
	}
	if st := deltaFiles(t, a, "other"); len(st.Files) != 1 {
		t.Fatalf("organizations share a table: %+v", st)
	}
	_ = other

	// Syncing again, even from a process that knows nothing, changes nothing.
	if _, changed, err := a.syncDelta(ctx, "acme", nil); err != nil || changed {
		t.Fatal("second sync committed", changed, err)
	}

	// A late part is one more entry; a purge swaps old for new in one entry.
	late := putPart(t, a, daily, Manifest{Org: "acme", App: "shop", Day: "2026-12-09"},
		[]*domain.Event{newEvent("acme", "shop", "sales.order.placed", day.Add(3*time.Hour), 5)})
	if _, changed, err := a.syncDelta(ctx, "acme", nil); err != nil || !changed || deltaFiles(t, a, "acme").Version != 1 {
		t.Fatal("late part", changed, err)
	}
	rewritten := putPart(t, a, daily, Manifest{Org: "acme", App: "shop", Day: "2026-12-09"},
		[]*domain.Event{newEvent("acme", "shop", "sales.order.placed", day.Add(time.Hour), 6)})
	if _, changed, err := a.syncDelta(ctx, "acme", map[string]bool{p1.Path: true}); err != nil || !changed {
		t.Fatal("purge", changed, err)
	}
	st = deltaFiles(t, a, "acme")
	if st.Version != 2 || len(st.Files) != 3 {
		t.Fatalf("%+v", st)
	}
	if _, ok := st.Files["received_date=2026-12-09/app=shop/"+partFile(p1)]; ok {
		t.Fatal("the erased part is still listed")
	}
	if _, ok := st.Files["received_date=2026-12-09/app=shop/"+partFile(rewritten)]; !ok {
		t.Fatal("the rewritten part is not listed")
	}
	dropPart(t, a, p1.Path)

	// A part that disappeared without a sync (retention, a crash) is removed on the next one.
	dropPart(t, a, late.Path)
	if _, changed, err := a.syncDelta(ctx, "acme", nil); err != nil || !changed || len(deltaFiles(t, a, "acme").Files) != 2 {
		t.Fatal("catch-up", changed, err)
	}

	// Orphans are not in the log, and the log is never taken for orphans.
	if err := a.removeOrphans(ctx, "acme"); err != nil || len(commits(t, a, "acme")) != 4 {
		t.Fatal(err, commits(t, a, "acme"))
	}

	// A hole in the log is refused rather than papered over.
	if err := os.Remove(filepath.Join(root, tableRoot("acme"), delta.CommitPath(1))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.syncDelta(ctx, "acme", nil); err == nil {
		t.Fatal("a log with a missing version was accepted")
	}
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true}, nil); err == nil || !a.deltaPending["acme"] {
		t.Fatal("a failed sync was not remembered", err)
	}
}

func partFile(m Manifest) string { return m.Path[strings.LastIndex(m.Path, "/")+1:] }

// Verifies: R-ARC-04
//
// Set CAIRN_TEST_DELTALAKE_PYTHON to a Python with the `deltalake` package to read the table with an
// independent implementation of the protocol.
func TestDeltaTableReadsWithDeltaRs(t *testing.T) {
	python := os.Getenv("CAIRN_TEST_DELTALAKE_PYTHON")
	if python == "" {
		t.Skip("CAIRN_TEST_DELTALAKE_PYTHON is not set")
	}
	ctx := context.Background()
	root := t.TempDir()
	a := &Archive{Store: filestore.Store{Root: root}, Codec: duck.Codec{}, Delta: true, Now: func() time.Time { return day.Add(36 * time.Hour) }}
	dir := "archive/org=acme/received_date=2026-12-09/app=shop"
	putPart(t, a, dir, Manifest{Org: "acme", App: "shop", Day: "2026-12-09"}, []*domain.Event{
		newEvent("acme", "shop", "sales.order.placed", day.Add(time.Hour), 1),
		newEvent("acme", "shop", "sales.order.refunded", day.Add(2*time.Hour), 2),
		newEvent("acme", "shop", "sales.order.placed", day.Add(3*time.Hour), 3),
	})
	gone := putPart(t, a, dir, Manifest{Org: "acme", App: "shop", Day: "2026-12-09"},
		[]*domain.Event{newEvent("acme", "shop", "sales.order.placed", day.Add(4*time.Hour), 4)})
	putPart(t, a, "archive/org=acme/imports/occurred_month=2020-01", Manifest{Org: "acme", App: "shop", Day: "2020-01"},
		[]*domain.Event{newEvent("acme", "shop", "legacy.order.placed", time.Date(2020, 1, 5, 9, 0, 0, 0, time.UTC), 5)})
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true}, nil); err != nil {
		t.Fatal(err)
	}
	// Erase one part: the table must stop listing it, and read cleanly once it is deleted.
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true}, map[string]bool{gone.Path: true}); err != nil {
		t.Fatal(err)
	}
	dropPart(t, a, gone.Path)

	// os._exit: delta-rs can hang the interpreter's shutdown after an error.
	script := `
import sys, os, json, warnings, traceback
warnings.simplefilter("ignore")
try:
    import pyarrow as pa
    from deltalake import DeltaTable
    dt = DeltaTable(sys.argv[1])
    tbl = dt.to_pyarrow_table()
    adds = pa.table(dt.get_add_actions(flatten=True)).to_pylist()
    print(json.dumps({
      "version": dt.version(),
      "rows": tbl.num_rows,
      "columns": tbl.column_names,
      "types": {f.name: str(f.type) for f in tbl.schema},
      "codes": sorted(set(tbl.column("event_code").to_pylist())),
      "files": len(dt.file_uris()),
      "adds": [{k: str(v) for k, v in a.items() if k.startswith(("min.", "max.", "num_records"))} for a in adds],
    }, default=str), flush=True)
    os._exit(0)
except BaseException:
    traceback.print_exc()
    sys.stderr.flush()
    os._exit(1)
`
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, python, "-c", script, filepath.Join(root, tableRoot("acme"))).CombinedOutput()
	if err != nil {
		t.Fatalf("delta-rs could not read the table: %v\n%s", err, out)
	}
	var got struct {
		Version int
		Rows    int
		Columns []string
		Types   map[string]string
		Codes   []string
		Files   int
		Adds    []map[string]string
	}
	if err := json.Unmarshal(out[strings.LastIndex(strings.TrimSpace(string(out)), "\n")+1:], &got); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if got.Rows != 4 || got.Files != 2 || got.Version != 1 || len(got.Columns) != len(delta.Columns) {
		t.Fatalf("%+v", got)
	}
	if strings.Join(got.Codes, ",") != "legacy.order.placed,sales.order.placed,sales.order.refunded" {
		t.Fatalf("%+v", got.Codes)
	}
	for _, c := range delta.Columns {
		if got.Types[c.Name] == "" {
			t.Errorf("column %s is not readable", c.Name)
		}
	}
	t.Logf("%s", out)
}

func TestHelpers(t *testing.T) {
	for in, want := range map[string]string{
		"archive/org=acme/received_date=2026-12-09/app=shop/part-a.parquet":     "acme",
		"_manifest/archive/org=acme/imports/occurred_month=2020-01/part-a.json": "acme",
		"_catalog/latest.json": "",
	} {
		if got := orgOf(in); got != want {
			t.Errorf("orgOf(%q) = %q, want %q", in, got, want)
		}
	}
	if got := partOf("_manifest/archive/org=a/x/part-1.json"); got != "archive/org=a/x/part-1.parquet" {
		t.Fatal(got)
	}
	if statsOf(nil) != nil {
		t.Fatal("stats of nothing")
	}
	e1 := newEvent("a", "b", "z.y.x", day.Add(2*time.Hour), 1)
	e2 := newEvent("a", "b", "a.b.c", day.Add(time.Hour), 2)
	e2.ReceivedAt = day.Add(5 * time.Hour).Add(123456789 * time.Nanosecond)
	s := statsOf([]*domain.Event{e1, e2})
	if s.MinCode != "a.b.c" || s.MaxCode != "z.y.x" || !s.MinOccurred.Equal(e2.OccurredAt) || !s.MaxOccurred.Equal(e1.OccurredAt) ||
		!s.MinReceived.Equal(e1.ReceivedAt) || s.MaxReceived.Nanosecond() != 123456000 {
		t.Fatalf("%+v", s)
	}
}

// Parts written before manifests carried sizes and statistics are listed too: measured, and without statistics.
func TestDeltaListsLegacyParts(t *testing.T) {
	ctx := context.Background()
	a := &Archive{Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}, Delta: true}
	m := putPart(t, a, "archive/org=acme/received_date=2026-12-01/app=shop", Manifest{Org: "acme", App: "shop", Day: "2026-12-01"},
		[]*domain.Event{newEvent("acme", "shop", "a.b.c", day, 1)})
	m.Bytes, m.Stats = 0, nil
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.putBytes(ctx, manifestPath(m.Path), data); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.syncDelta(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}
	f := deltaFiles(t, a, "acme").Files["received_date=2026-12-01/app=shop/"+partFile(m)]
	if f.Size <= 0 || f.Rows != 1 || f.Stats != nil {
		t.Fatalf("%+v", f)
	}
	raw, err := a.readBytes(ctx, tableRoot("acme")+delta.CommitPath(0))
	if err != nil || !strings.Contains(string(raw), `\"numRecords\":1`) || strings.Contains(string(raw), "minValues") {
		t.Fatalf("%s %v", raw, err)
	}
}

// A second process (a fresh Archive over the same store) finds the table as the first left it.
func TestDeltaSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	store := filestore.Store{Root: t.TempDir()}
	first := &Archive{Store: store, Codec: duck.Codec{}, Delta: true}
	putPart(t, first, "archive/org=acme/received_date=2026-12-01/app=shop", Manifest{Org: "acme", App: "shop", Day: "2026-12-01"},
		[]*domain.Event{newEvent("acme", "shop", "a.b.c", day, 1)})
	if _, _, err := first.syncDelta(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}
	second := &Archive{Store: store, Codec: duck.Codec{}, Delta: true}
	if _, changed, err := second.syncDelta(ctx, "acme", nil); err != nil || changed {
		t.Fatal("a restart rewrote the table", changed, err)
	}
	putPart(t, second, "archive/org=acme/received_date=2026-12-02/app=shop", Manifest{Org: "acme", App: "shop", Day: "2026-12-02"},
		[]*domain.Event{newEvent("acme", "shop", "a.b.c", day.Add(24*time.Hour), 2)})
	if _, changed, err := second.syncDelta(ctx, "acme", nil); err != nil || !changed || deltaFiles(t, first, "acme").Version != 1 {
		t.Fatal(changed, err)
	}
}

// An organization with no parts gets no table, and a store with nothing in it is fine.
func TestDeltaNothingToDo(t *testing.T) {
	ctx := context.Background()
	a := &Archive{Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}, Delta: true}
	if _, changed, err := a.syncDelta(ctx, "ghost", nil); err != nil || changed || len(commits(t, a, "ghost")) != 0 {
		t.Fatal(changed, err)
	}
	if orgs, err := a.archiveOrgs(ctx); err != nil || len(orgs) != 0 {
		t.Fatal(orgs, err)
	}
	a.Store = nil
	if _, err := a.SyncDelta(ctx, ""); err == nil {
		t.Fatal("SyncDelta without an archive")
	}
	a.Store, a.Delta = filestore.Store{Root: t.TempDir()}, false
	if _, err := a.SyncDelta(ctx, ""); err == nil {
		t.Fatal("SyncDelta with Delta off")
	}
	if err := a.CatchUpDelta(ctx); err != nil {
		t.Fatal("catch-up with Delta off", err)
	}
}

// addDay exports one more complete day for acme and syncs the log: one commit per call.
func addDay(t *testing.T, a *Archive, n int) Manifest {
	t.Helper()
	at := day.Add(time.Duration(n) * 24 * time.Hour)
	m := putPart(t, a, "archive/org=acme/received_date="+at.Format("2006-01-02")+"/app=shop",
		Manifest{Org: "acme", App: "shop", Day: at.Format("2006-01-02")},
		[]*domain.Event{newEvent("acme", "shop", "sales.order.placed", at, n)})
	if err := a.syncOrgs(context.Background(), map[string]bool{"acme": true}, nil); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestDeltaCheckpointEveryTenCommits(t *testing.T) {
	ctx := context.Background()
	a := &Archive{Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}, Delta: true}
	for n := 0; n < delta.CheckpointEvery-1; n++ { // versions 0..8
		addDay(t, a, n)
	}
	if v, err := a.lastCheckpoint(ctx, "acme"); err != nil || v != -1 {
		t.Fatalf("a checkpoint before it is due: %d %v", v, err)
	}
	addDay(t, a, 9) // version 9: ten commits
	v, err := a.lastCheckpoint(ctx, "acme")
	if err != nil || v != 9 {
		t.Fatalf("checkpoint at %d %v", v, err)
	}
	local, err := a.Store.Local(ctx, tableRoot("acme")+delta.CheckpointPath(9))
	if err != nil {
		t.Fatal(err)
	}
	// It holds the protocol, the metadata and every file, once.
	d, err := os.ReadFile(local)
	if err != nil || len(d) == 0 {
		t.Fatal(err)
	}
	ds, err := a.DeltaStatus(ctx)
	if err != nil || ds["acme"].Checkpoint != 9 || ds["acme"].Version != 9 || ds["acme"].Files != 10 {
		t.Fatalf("%+v %v", ds, err)
	}
	addDay(t, a, 10)
	if v, _ := a.lastCheckpoint(ctx, "acme"); v != 9 {
		t.Fatalf("a checkpoint one commit after the last: %d", v)
	}
	// A failed checkpoint is retried by the next sync and never loses the commit.
	a.Codec = failingCheckpoints{duck.Codec{}}
	for n := 11; n < 20; n++ {
		addDay(t, a, n)
	}
	if v, _ := a.lastCheckpoint(ctx, "acme"); v != 9 || deltaFiles(t, a, "acme").Version != 19 {
		t.Fatalf("checkpoint %d, version %d", v, deltaFiles(t, a, "acme").Version)
	}
	if !a.deltaPending["acme"] {
		t.Fatal("the failure was forgotten")
	}
	a.Codec = duck.Codec{}
	st, _, err := a.syncDelta(ctx, "acme", nil) // what CatchUpDelta does for each pending organization
	if err == nil {
		err = a.checkpointIfDue(ctx, "acme", st)
	}
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := a.lastCheckpoint(ctx, "acme"); v != 19 {
		t.Fatalf("not retried: %d", v)
	}
}

type failingCheckpoints struct{ duck.Codec }

func (failingCheckpoints) Checkpoint(context.Context, string, []byte) error {
	return fmt.Errorf("disk full")
}

// A reader that starts from the checkpoint must see exactly the table: delete the commits before it.
func TestDeltaCheckpointReadsWithDeltaRs(t *testing.T) {
	python := os.Getenv("CAIRN_TEST_DELTALAKE_PYTHON")
	if python == "" {
		t.Skip("CAIRN_TEST_DELTALAKE_PYTHON is not set")
	}
	ctx := context.Background()
	root := t.TempDir()
	a := &Archive{Store: filestore.Store{Root: root}, Codec: duck.Codec{}, Delta: true}
	for n := 0; n < 12; n++ {
		addDay(t, a, n)
	}
	gone := addDay(t, a, 12)
	if err := a.syncOrgs(ctx, map[string]bool{"acme": true}, map[string]bool{gone.Path: true}); err != nil { // commit 13 removes it
		t.Fatal(err)
	}
	dropPart(t, a, gone.Path)
	if v, err := a.lastCheckpoint(ctx, "acme"); err != nil || v != 9 {
		t.Fatalf("checkpoint %d %v", v, err)
	}
	for v := int64(0); v < 9; v++ { // what a log cleanup would leave
		if err := os.Remove(filepath.Join(root, tableRoot("acme"), delta.CommitPath(v))); err != nil {
			t.Fatal(err)
		}
	}
	script := `
import sys, os, json, traceback
try:
    from deltalake import DeltaTable
    dt = DeltaTable(sys.argv[1])
    print(json.dumps({"version": dt.version(), "files": len(dt.file_uris()), "rows": dt.to_pyarrow_table().num_rows}), flush=True)
    os._exit(0)
except BaseException:
    traceback.print_exc(); sys.stderr.flush(); os._exit(1)
`
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, python, "-c", script, filepath.Join(root, tableRoot("acme"))).CombinedOutput()
	if err != nil {
		t.Fatalf("delta-rs could not read from the checkpoint: %v\n%s", err, out)
	}
	var got struct{ Version, Files, Rows int }
	if err := json.Unmarshal(out[strings.LastIndex(strings.TrimSpace(string(out)), "\n")+1:], &got); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if got.Version != 13 || got.Files != 12 || got.Rows != 12 {
		t.Fatalf("%+v", got)
	}
}

func TestDeltaGuards(t *testing.T) {
	ctx := context.Background()
	if _, err := (&Archive{Delta: true}).SyncDelta(ctx, ""); err == nil || !strings.Contains(err.Error(), "ARCHIVE_TARGET") {
		t.Fatalf("without a store: %v", err)
	}
	off := &Archive{Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}}
	if _, err := off.SyncDelta(ctx, ""); err == nil || !strings.Contains(err.Error(), "CAIRN_ARCHIVE_DELTA") {
		t.Fatalf("with Delta off: %v", err)
	}
	if err := off.CatchUpDelta(ctx); err != nil { // nothing to do, and no database needed to know it
		t.Fatal(err)
	}
	if ds, err := off.DeltaStatus(ctx); err != nil || ds != nil {
		t.Fatalf("status with Delta off: %v %v", ds, err)
	}
	if (DeltaOrg{Files: 2, Parts: 3}).InSync() || !(DeltaOrg{Files: 3, Parts: 3}).InSync() {
		t.Fatal("InSync")
	}
}

// listFails makes the object store unreadable for one operation.
type listFails struct{ filestore.Store }

func (listFails) List(context.Context, string) ([]string, error) {
	return nil, fmt.Errorf("store down")
}

// A sync that fails is reported, remembered for the next maintenance run, and does not touch the log.
func TestDeltaFailedSyncIsRemembered(t *testing.T) {
	ctx := context.Background()
	a := &Archive{Store: listFails{filestore.Store{Root: t.TempDir()}}, Codec: duck.Codec{}, Delta: true}
	err := a.syncOrgs(ctx, map[string]bool{"acme": true}, nil)
	if err == nil || !strings.Contains(err.Error(), "store down") || !a.deltaPending["acme"] {
		t.Fatalf("%v pending=%v", err, a.deltaPending)
	}
	if _, err := a.DeltaStatus(ctx); err == nil {
		t.Fatal("status of an unreadable store succeeded")
	}
}

// A log with a gap is refused, not repaired: someone else changed the prefix.
func TestDeltaRefusesALogWithAGap(t *testing.T) {
	ctx := context.Background()
	a := &Archive{Store: filestore.Store{Root: t.TempDir()}, Codec: duck.Codec{}, Delta: true}
	addDay(t, a, 0)
	addDay(t, a, 1)
	if err := a.Store.Delete(ctx, tableRoot("acme")+delta.CommitPath(0)); err != nil {
		t.Fatal(err)
	}
	a.deltaStates = nil // as after a restart
	if _, err := a.loadDelta(ctx, "acme"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("got %v", err)
	}
}

// The state kept in memory only ever saves reads: a log that another process extended, or shortened, is
// followed.
func TestDeltaKeptStateFollowsTheLog(t *testing.T) {
	ctx := context.Background()
	store := filestore.Store{Root: t.TempDir()}
	a := &Archive{Store: store, Codec: duck.Codec{}, Delta: true}
	addDay(t, a, 0)
	other := &Archive{Store: store, Codec: duck.Codec{}, Delta: true} // the `cairn delta-sync` command
	addDay(t, other, 1)
	if st := deltaFiles(t, a, "acme"); st.Version != 1 || len(st.Files) != 2 {
		t.Fatalf("a commit by someone else: %+v", st)
	}
	if err := store.Delete(ctx, tableRoot("acme")+delta.CommitPath(1)); err != nil {
		t.Fatal(err)
	}
	if st := deltaFiles(t, a, "acme"); st.Version != 0 || len(st.Files) != 1 {
		t.Fatalf("a log that lost its last commit: %+v", st)
	}
}
