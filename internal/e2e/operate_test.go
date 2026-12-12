//go:build integration && !noduckdb

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/bashful8/cairn/internal/adapters/natsbus"
	"github.com/bashful8/cairn/internal/platform/app"
	"github.com/bashful8/cairn/internal/platform/cli"
	"github.com/bashful8/cairn/internal/platform/testenv"
)

// Verifies: R-OPS-01, R-ARC-04 — an operator sees a Delta table that fell behind and repairs it with the CLI.
func TestOperatorCommandsShowAndRepairTheDeltaTable(t *testing.T) {
	w, _ := seed(t)
	ctx := context.Background()
	root := t.TempDir()
	w.cfg.ArchiveTarget = "file://" + root
	w.cfg.ArchiveAllowLocal = true
	w.cfg.ArchiveDelta = true

	run := func(c cli.Command) string {
		t.Helper()
		var out bytes.Buffer
		if err := app.Run(ctx, w.cfg, c, &out, quiet); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		return out.String()
	}
	status := func() (s struct {
		Delta map[string]struct {
			Version, Files, Parts, Checkpoint int
		}
		IndexesBuilding int `json:"indexes_building"`
		Warning         string
	}) {
		t.Helper()
		if err := json.Unmarshal([]byte(run(cli.Command{Name: "status"})), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	file := filepath.Join(t.TempDir(), "history.ndjson")
	line := `{"code":"sales.order.placed","event_id":%q,"occurred_at":"2020-03-04T05:06:07Z","payload":{"total":1}}` + "\n"
	if err := os.WriteFile(file, []byte(fmt.Sprintf(line, uuid.New())), 0o600); err != nil {
		t.Fatal(err)
	}
	run(cli.Command{Name: "import", Org: "default", App: "shop", Env: "prod", Arg: file})

	s := status()
	if d := s.Delta["default"]; d.Version != 0 || d.Files != 1 || d.Parts != 1 || d.Checkpoint != -1 || s.Warning != "" {
		t.Fatalf("after import: %+v warning=%q", s.Delta, s.Warning)
	}

	// A table that lost its log is reported, with the command that fixes it.
	if err := os.Remove(filepath.Join(root, "archive/org=default/_delta_log/00000000000000000000.json")); err != nil {
		t.Fatal(err)
	}
	s = status()
	if d := s.Delta["default"]; d.Files != 0 || d.Parts != 1 || !strings.Contains(s.Warning, "cairn delta-sync") {
		t.Fatalf("a table behind: %+v warning=%q", s.Delta, s.Warning)
	}
	run(cli.Command{Name: "delta-sync"})
	if s = status(); s.Delta["default"].Files != 1 || s.Warning != "" {
		t.Fatalf("after delta-sync: %+v warning=%q", s.Delta, s.Warning)
	}

	// Maintenance leaves a table that is in step alone, and the index count settles.
	run(cli.Command{Name: "export"})
	if s = status(); s.Delta["default"].Version != 0 || s.IndexesBuilding != 0 {
		t.Fatalf("after export: %+v building=%d", s.Delta, s.IndexesBuilding)
	}
}

// Verifies: R-OPS-01 — dead letters go only when the operator says so.
func TestOperatorDiscardsDeadLetters(t *testing.T) {
	w := newWorld(t, "single")
	_, stop := w.start("all") // creates the streams
	stop()
	ctx := context.Background()
	js := testenv.NATS(t)
	cfg := natsbus.Defaults(0)
	dlq, err := js.Stream(ctx, cfg.DLQ)
	if err != nil {
		t.Fatal(err)
	}
	if err := dlq.Purge(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dlq.Purge(context.Background()) })
	for range 2 {
		if _, err := js.Publish(ctx, cfg.DLQSubject+"."+cfg.Subject+".default.shop",
			[]byte(`[{"code":"sales.order.placed","event_id":"`+uuid.NewString()+`","actor_id":"private-actor"}]`)); err != nil {
			t.Fatal(err)
		}
	}
	run := func(c cli.Command) string {
		t.Helper()
		c.Name, c.Org = "dlq", "default"
		var out bytes.Buffer
		if err := app.Run(ctx, w.cfg, c, &out, quiet); err != nil {
			t.Fatalf("dlq %s: %v", c.Action, err)
		}
		return out.String()
	}
	parked := func() uint64 {
		info, err := dlq.Info(ctx, jetstream.WithSubjectFilter(">"))
		if err != nil {
			t.Fatal(err)
		}
		return info.State.Msgs
	}

	listed := run(cli.Command{Action: "discard"}) // no --yes
	if parked() != 2 || strings.Count(listed, "\n") != 2 || strings.Contains(listed, "private-actor") {
		t.Fatalf("a dry run: %d left, output %q", parked(), listed)
	}
	var first struct{ Seq uint64 }
	if err := json.Unmarshal([]byte(strings.SplitN(listed, "\n", 2)[0]), &first); err != nil {
		t.Fatal(err)
	}
	run(cli.Command{Action: "discard", Seq: first.Seq, Yes: true})
	if parked() != 1 {
		t.Fatalf("one message: %d left", parked())
	}
	run(cli.Command{Action: "discard", Yes: true})
	if parked() != 0 {
		t.Fatalf("all: %d left", parked())
	}
	if err := app.Run(ctx, w.cfg, cli.Command{Name: "dlq", Action: "discard", Org: "default", Seq: 999, Yes: true}, &bytes.Buffer{}, quiet); err == nil {
		t.Fatal("discarding a message that is not there succeeded")
	}
}
