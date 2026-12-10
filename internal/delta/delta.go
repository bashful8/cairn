// Package delta writes the transaction log that lets Spark and other engines read the archive's Parquet
// parts in place as a Delta table. It only builds and replays log entries; storage is the caller's.
//
// The table is unpartitioned: every part is one file, found through its path relative to the table root.
// Per-file statistics give engines the file skipping that partitioning would, without declaring
// partition columns the Parquet files do not carry.
package delta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// LogDir is the log's directory under the table root.
const LogDir = "_delta_log/"

// Columns are the archive's Parquet columns, in file order. Timestamps are written without a zone
// (UTC wall clock), so the table declares them timestamp_ntz.
var Columns = []Column{
	{"event_id", "string"}, {"org_id", "string"}, {"app_id", "string"}, {"org", "string"}, {"app", "string"},
	{"env", "string"}, {"event_code", "string"}, {"schema_version", "integer"},
	{"occurred_at", "timestamp_ntz"}, {"received_at", "timestamp_ntz"}, {"actor_id", "string"},
	{"anonymous_id", "string"}, {"device_id", "string"}, {"session_id", "string"}, {"tenant_id", "string"},
	{"trace_id", "string"}, {"causation_id", "string"}, {"app_version", "string"}, {"ip", "string"},
	{"user_agent", "string"}, {"locale", "string"}, {"origin", "string"}, {"trust", "string"},
	{"context", "string"}, {"payload", "string"},
}

// Column is one table column.
type Column struct{ Name, Type string }

// Stats summarise one part. Engines use them to skip parts a filter cannot match.
type Stats struct {
	MinCode     string    `json:"min_code"`
	MaxCode     string    `json:"max_code"`
	MinOccurred time.Time `json:"min_occurred"`
	MaxOccurred time.Time `json:"max_occurred"`
	MinReceived time.Time `json:"min_received"`
	MaxReceived time.Time `json:"max_received"`
}

// File is one part of the table.
type File struct {
	Path  string // relative to the table root, slash separated
	Size  int64
	Rows  int
	Stats *Stats // nil when unknown
}

// State is a table as the log describes it.
type State struct {
	Version int64 // -1: no log yet
	Files   map[string]File
}

// CommitPath is where version v lives, relative to the table root.
func CommitPath(v int64) string { return fmt.Sprintf("%s%020d.json", LogDir, v) }

// ParseVersion reads the version out of a commit's path (as CommitPath wrote it). Checkpoints, CRCs and
// other files in the log directory are not commits.
func ParseVersion(p string) (int64, bool) {
	digits, ok := strings.CutSuffix(p[strings.LastIndex(p, "/")+1:], ".json")
	if !ok || len(digits) != 20 {
		return 0, false
	}
	v, err := strconv.ParseInt(digits, 10, 64)
	return v, err == nil
}

type action struct {
	Add        *addAction       `json:"add,omitempty"`
	Remove     *removeAction    `json:"remove,omitempty"`
	MetaData   *json.RawMessage `json:"metaData,omitempty"`
	Protocol   *json.RawMessage `json:"protocol,omitempty"`
	CommitInfo map[string]any   `json:"commitInfo,omitempty"`
}

type addAction struct {
	Path             string            `json:"path"`
	PartitionValues  map[string]string `json:"partitionValues"`
	Size             int64             `json:"size"`
	ModificationTime int64             `json:"modificationTime"`
	DataChange       bool              `json:"dataChange"`
	Stats            string            `json:"stats,omitempty"`
}

type removeAction struct {
	Path              string `json:"path"`
	DeletionTimestamp int64  `json:"deletionTimestamp"`
	DataChange        bool   `json:"dataChange"`
	Size              int64  `json:"size,omitempty"`
}

// Replay rebuilds the table from its commits, which must be versions 0, 1, 2… in order.
// Anything but add and remove is only checked to be well-formed.
func Replay(commits [][]byte) (State, error) {
	st := State{Version: -1, Files: map[string]File{}}
	for v, data := range commits {
		for n, line := range bytes.Split(data, []byte("\n")) {
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			var a struct {
				Add *struct {
					Path  string `json:"path"`
					Size  int64  `json:"size"`
					Stats string `json:"stats"`
				} `json:"add"`
				Remove *struct {
					Path string `json:"path"`
				} `json:"remove"`
			}
			if err := json.Unmarshal(line, &a); err != nil {
				return st, fmt.Errorf("commit %d line %d: %w", v, n+1, err)
			}
			switch {
			case a.Add != nil:
				f := File{Path: a.Add.Path, Size: a.Add.Size}
				if a.Add.Stats != "" {
					var s struct {
						NumRecords int `json:"numRecords"`
					}
					if err := json.Unmarshal([]byte(a.Add.Stats), &s); err == nil {
						f.Rows = s.NumRecords
					}
				}
				st.Files[f.Path] = f
			case a.Remove != nil:
				delete(st.Files, a.Remove.Path)
			}
		}
		st.Version = int64(v)
	}
	return st, nil
}

// Commit returns the next log entry that makes the table list exactly want, and whether there is
// anything to write. A table with no files and no log is not created. id identifies the table for good.
func Commit(st State, id string, want []File, now time.Time) (data []byte, changed bool, err error) {
	wanted := make(map[string]File, len(want))
	for _, f := range want {
		wanted[f.Path] = f
	}
	var adds, removes []File
	for p, f := range wanted {
		if _, ok := st.Files[p]; !ok {
			adds = append(adds, f)
		}
	}
	for p, f := range st.Files {
		if _, ok := wanted[p]; !ok {
			removes = append(removes, f)
		}
	}
	fresh := st.Version < 0
	if len(adds) == 0 && len(removes) == 0 || fresh && len(adds) == 0 {
		return nil, false, nil
	}
	byPath := func(a, b File) int { return strings.Compare(a.Path, b.Path) }
	slices.SortFunc(adds, byPath)
	slices.SortFunc(removes, byPath)

	ms := now.UnixMilli()
	var out bytes.Buffer
	put := func(a any) error {
		b, err := json.Marshal(a)
		if err != nil {
			return err
		}
		out.Write(b)
		out.WriteByte('\n')
		return nil
	}
	info := map[string]any{"timestamp": ms, "operation": "CAIRN SYNC", "isBlindAppend": len(removes) == 0,
		"operationParameters": map[string]any{}}
	if err := put(action{CommitInfo: info}); err != nil {
		return nil, false, err
	}
	if fresh {
		proto := json.RawMessage(`{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["timestampNtz"],"writerFeatures":["timestampNtz"]}`)
		schema, err := schemaString()
		if err != nil {
			return nil, false, err
		}
		meta, err := json.Marshal(map[string]any{
			"id": id, "name": "events", "format": map[string]any{"provider": "parquet", "options": map[string]string{}},
			"schemaString": schema, "partitionColumns": []string{}, "configuration": map[string]string{}, "createdTime": ms,
		})
		if err != nil {
			return nil, false, err
		}
		m := json.RawMessage(meta)
		if err := put(action{Protocol: &proto}); err != nil {
			return nil, false, err
		}
		if err := put(action{MetaData: &m}); err != nil {
			return nil, false, err
		}
	}
	for _, f := range removes {
		if err := put(action{Remove: &removeAction{Path: f.Path, DeletionTimestamp: ms, DataChange: true, Size: f.Size}}); err != nil {
			return nil, false, err
		}
	}
	for _, f := range adds {
		stats, err := f.statsJSON()
		if err != nil {
			return nil, false, err
		}
		if err := put(action{Add: &addAction{Path: escapePath(f.Path), PartitionValues: map[string]string{}, Size: f.Size,
			ModificationTime: ms, DataChange: true, Stats: stats}}); err != nil {
			return nil, false, err
		}
	}
	return out.Bytes(), true, nil
}

func schemaString() (string, error) {
	type field struct {
		Name     string         `json:"name"`
		Type     string         `json:"type"`
		Nullable bool           `json:"nullable"`
		Metadata map[string]any `json:"metadata"`
	}
	fields := make([]field, len(Columns))
	for i, c := range Columns {
		fields[i] = field{c.Name, c.Type, true, map[string]any{}}
	}
	b, err := json.Marshal(map[string]any{"type": "struct", "fields": fields})
	return string(b), err
}

// escapePath URI-encodes a path, as the protocol wants; decoding is the reader's.
func escapePath(p string) string {
	segs := strings.Split(p, "/")
	for i, s := range segs {
		var b strings.Builder
		for _, c := range []byte(s) {
			switch {
			case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', strings.IndexByte("-_.~=", c) >= 0:
				b.WriteByte(c)
			default:
				fmt.Fprintf(&b, "%%%02X", c)
			}
		}
		segs[i] = b.String()
	}
	return strings.Join(segs, "/")
}

// maxStringStat is the longest string the protocol lets a statistic hold whole; a longer one is left out.
const maxStringStat = 32

// statsJSON is the add action's stats field. Timestamps have millisecond precision in the log, so a
// minimum is rounded down and a maximum up: a range may be wider than the data, never narrower.
func (f File) statsJSON() (string, error) {
	s := map[string]any{"numRecords": f.Rows}
	if f.Stats != nil && f.Rows > 0 {
		mins, maxs, nulls := map[string]any{}, map[string]any{}, map[string]any{}
		if len(f.Stats.MinCode) <= maxStringStat && len(f.Stats.MaxCode) <= maxStringStat && f.Stats.MaxCode != "" {
			mins["event_code"], maxs["event_code"], nulls["event_code"] = f.Stats.MinCode, f.Stats.MaxCode, 0
		}
		if !f.Stats.MinOccurred.IsZero() {
			mins["occurred_at"], maxs["occurred_at"], nulls["occurred_at"] =
				tsFloor(f.Stats.MinOccurred), tsCeil(f.Stats.MaxOccurred), 0
		}
		if !f.Stats.MinReceived.IsZero() {
			mins["received_at"], maxs["received_at"], nulls["received_at"] =
				tsFloor(f.Stats.MinReceived), tsCeil(f.Stats.MaxReceived), 0
		}
		if len(mins) > 0 {
			s["minValues"], s["maxValues"], s["nullCount"] = mins, maxs, nulls
		}
	}
	b, err := json.Marshal(s)
	return string(b), err
}

const tsLayout = "2006-01-02T15:04:05.000"

func tsFloor(t time.Time) string { return t.UTC().Truncate(time.Millisecond).Format(tsLayout) }

func tsCeil(t time.Time) string {
	t = t.UTC()
	if c := t.Truncate(time.Millisecond); !c.Equal(t) {
		t = c.Add(time.Millisecond)
	}
	return t.Format(tsLayout)
}
