package delta

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func file(path string, rows int) File { return File{Path: path, Size: 100, Rows: rows} }

func apply(t *testing.T, commits [][]byte, want ...File) [][]byte {
	t.Helper()
	st, err := Replay(commits)
	if err != nil {
		t.Fatal(err)
	}
	data, changed, err := Commit(st, "tbl", want, now)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		commits = append(commits, data)
	}
	return commits
}

func paths(t *testing.T, commits [][]byte) []string {
	t.Helper()
	st, err := Replay(commits)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for p := range st.Files {
		out = append(out, p)
	}
	return out
}

func TestEmptyTableIsNotCreated(t *testing.T) {
	if got := apply(t, nil); len(got) != 0 {
		t.Fatalf("committed %d entries for nothing", len(got))
	}
}

func TestFirstCommitDeclaresTable(t *testing.T) {
	commits := apply(t, nil, file("received_date=2026-12-09/app=shop/part-a.parquet", 3))
	if len(commits) != 1 {
		t.Fatal(len(commits))
	}
	var kinds []string
	for _, line := range strings.Split(strings.TrimSpace(string(commits[0])), "\n") {
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		for k := range m {
			kinds = append(kinds, k)
		}
	}
	// Protocol and metadata must precede the files that depend on them.
	if got := strings.Join(kinds, ","); got != "commitInfo,protocol,metaData,add" {
		t.Fatal(got)
	}
	for _, want := range []string{`"timestampNtz"`, `"partitionColumns":[]`, `event_id`, `payload`, `timestamp_ntz`} {
		if !strings.Contains(string(commits[0]), want) {
			t.Errorf("missing %s", want)
		}
	}
}

func TestSyncAddsAndRemovesTheDifference(t *testing.T) {
	a, b, c := file("a.parquet", 1), file("b.parquet", 2), file("c.parquet", 3)
	commits := apply(t, nil, a, b)
	commits = apply(t, commits, a, b) // nothing changed: nothing written
	if len(commits) != 1 {
		t.Fatalf("an unchanged table was committed again: %d", len(commits))
	}
	commits = apply(t, commits, b, c) // a is gone, c is new, in one entry
	if len(commits) != 2 {
		t.Fatal(len(commits))
	}
	last := string(commits[1])
	if !strings.Contains(last, `"remove":{"path":"a.parquet"`) || !strings.Contains(last, `"path":"c.parquet"`) ||
		strings.Contains(last, `"protocol"`) || strings.Contains(last, `"path":"b.parquet"`) {
		t.Fatal(last)
	}
	st, err := Replay(commits)
	if err != nil || st.Version != 1 || len(st.Files) != 2 || st.Files["b.parquet"].Rows != 2 || st.Files["c.parquet"].Size != 100 {
		t.Fatalf("%+v %v", st, err)
	}
}

func TestRemovingEverythingKeepsTheTable(t *testing.T) {
	commits := apply(t, nil, file("a.parquet", 1))
	commits = apply(t, commits)
	if got := paths(t, commits); len(commits) != 2 || len(got) != 0 {
		t.Fatalf("%d commits, files %v", len(commits), got)
	}
}

func TestPathsAreEscaped(t *testing.T) {
	commits := apply(t, nil, file("received_date=2026-12-09/app=my shop/part#1.parquet", 1))
	if !strings.Contains(string(commits[0]), `"path":"received_date=2026-12-09/app=my%20shop/part%231.parquet"`) {
		t.Fatal(commits[0])
	}
}

func TestStatsRoundOutward(t *testing.T) {
	f := File{Path: "a.parquet", Rows: 2, Stats: &Stats{
		MinCode: "a.b.c", MaxCode: "x.y.z",
		MinOccurred: time.Date(2026, 12, 9, 10, 0, 0, 1_999_000, time.UTC), // 10:00:00.001999
		MaxOccurred: time.Date(2026, 12, 9, 11, 0, 0, 5_001_000, time.UTC), // 11:00:00.005001
		MinReceived: time.Date(2026, 12, 9, 10, 0, 1, 0, time.UTC),
		MaxReceived: time.Date(2026, 12, 9, 11, 0, 1, 0, time.UTC),
	}}
	got, err := f.statsJSON()
	if err != nil {
		t.Fatal(err)
	}
	var s struct {
		NumRecords int
		MinValues  map[string]string
		MaxValues  map[string]string
		NullCount  map[string]int
	}
	if err := json.Unmarshal([]byte(got), &s); err != nil {
		t.Fatal(err)
	}
	if s.NumRecords != 2 || s.MinValues["occurred_at"] != "2026-12-09T10:00:00.001" ||
		s.MaxValues["occurred_at"] != "2026-12-09T11:00:00.006" || s.MinValues["received_at"] != "2026-12-09T10:00:01.000" ||
		s.MaxValues["received_at"] != "2026-12-09T11:00:01.000" || s.MinValues["event_code"] != "a.b.c" ||
		s.MaxValues["event_code"] != "x.y.z" || len(s.NullCount) != 3 {
		t.Fatal(got)
	}
}

func TestLongCodesHaveNoCodeStats(t *testing.T) {
	long := strings.Repeat("a", maxStringStat+1)
	got, err := File{Path: "a", Rows: 1, Stats: &Stats{MinCode: "a", MaxCode: long, MinOccurred: now, MaxOccurred: now}}.statsJSON()
	if err != nil || strings.Contains(got, "event_code") || !strings.Contains(got, "occurred_at") {
		t.Fatal(got, err)
	}
}

func TestUnknownStatsStillCountRows(t *testing.T) {
	got, err := file("a", 7).statsJSON()
	if err != nil || got != `{"numRecords":7}` {
		t.Fatal(got, err)
	}
}

func TestParseVersion(t *testing.T) {
	for p, want := range map[string]bool{
		"_delta_log/00000000000000000012.json":               true,
		"archive/org=x/_delta_log/00000000000000000000.json": true,
		"_delta_log/00000000000000000010.checkpoint.parquet": false,
		"_delta_log/_last_checkpoint":                        false,
		"_delta_log/12.json":                                 false,
		"_delta_log/0000000000000000001a.json":               false,
	} {
		if _, ok := ParseVersion(p); ok != want {
			t.Errorf("%s: %v", p, ok)
		}
	}
	if v, _ := ParseVersion(CommitPath(42)); v != 42 {
		t.Fatal(v)
	}
}

func TestReplayRejectsGarbage(t *testing.T) {
	if _, err := Replay([][]byte{[]byte("not json\n")}); err == nil {
		t.Fatal("garbage accepted")
	}
}

func TestExtendAppliesOnlyWhatFollows(t *testing.T) {
	c := apply(t, nil, file("a.parquet", 1))
	c = apply(t, c, file("a.parquet", 1), file("b.parquet", 2))
	first, err := Replay(c[:1])
	if err != nil {
		t.Fatal(err)
	}
	next, err := Extend(first, c[1])
	if err != nil {
		t.Fatal(err)
	}
	full, _ := Replay(c)
	if next.Version != 1 || len(next.Files) != 2 || next.Files["b.parquet"].Rows != 2 || next.Version != full.Version {
		t.Fatalf("%+v", next)
	}
	if first.Version != 0 || len(first.Files) != 1 { // the state it started from is left alone
		t.Fatalf("Extend changed its input: %+v", first)
	}
}

func TestPathsWithEscapesAreTheSameFileAfterReplay(t *testing.T) {
	c := apply(t, nil, file("app=my shop/part#1.parquet", 1))
	st, err := Replay(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := st.Files["app=my shop/part#1.parquet"]; !ok {
		t.Fatalf("%v", st.Files)
	}
	// So syncing the same files again writes nothing.
	if _, changed, err := Commit(st, "tbl", []File{file("app=my shop/part#1.parquet", 1)}, now); err != nil || changed {
		t.Fatalf("changed=%v %v", changed, err)
	}
}

func TestCheckpointHoldsTheTableAsItIs(t *testing.T) {
	c := apply(t, nil, file("b.parquet", 2), file("a.parquet", 1))
	c = apply(t, c, file("b.parquet", 2), file("c.parquet", 3)) // a removed, c added
	st, err := Replay(c)
	if err != nil {
		t.Fatal(err)
	}
	data, n, err := CheckpointActions(st)
	if err != nil || n != 4 {
		t.Fatalf("%d actions, %v", n, err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	var keys, paths []string
	for _, l := range lines {
		var a map[string]json.RawMessage
		if err := json.Unmarshal([]byte(l), &a); err != nil || len(a) != 1 {
			t.Fatalf("%q: %v", l, err)
		}
		for k, v := range a {
			keys = append(keys, k)
			if k == "add" {
				var add struct{ Path string }
				_ = json.Unmarshal(v, &add)
				paths = append(paths, add.Path)
			}
		}
	}
	if strings.Join(keys, ",") != "protocol,metaData,add,add" || strings.Join(paths, ",") != "b.parquet,c.parquet" {
		t.Fatalf("keys %v, files %v", keys, paths)
	}

	// There is nothing to checkpoint before a first commit, or from a state that was not read from a log.
	if _, _, err := CheckpointActions(State{Version: -1}); err == nil {
		t.Fatal("checkpointed an empty table")
	}
}

func TestCheckpointNamesAndPointer(t *testing.T) {
	if got := CheckpointPath(10); got != "_delta_log/00000000000000000010.checkpoint.parquet" {
		t.Fatal(got)
	}
	// A checkpoint is not a commit.
	if _, ok := ParseVersion(CheckpointPath(10)); ok {
		t.Fatal("a checkpoint was read as a commit")
	}
	if _, ok := ParseVersion(LastCheckpointPath); ok {
		t.Fatal("_last_checkpoint was read as a commit")
	}
	v, err := ParseLastCheckpoint(LastCheckpoint(30, 12))
	if err != nil || v != 30 {
		t.Fatalf("%d %v", v, err)
	}
	for _, bad := range []string{"", "{}", "not json", `{"version":"x"}`} {
		if _, err := ParseLastCheckpoint([]byte(bad)); err == nil {
			t.Errorf("ParseLastCheckpoint(%q) succeeded", bad)
		}
	}
}
