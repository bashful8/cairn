//go:build integration && !noduckdb

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/bashful8/cairn/internal/adapters/natsbus"
	"github.com/bashful8/cairn/internal/domain"
	"github.com/bashful8/cairn/internal/platform/app"
	"github.com/bashful8/cairn/internal/platform/cli"
	"github.com/bashful8/cairn/internal/platform/testenv"
)

// Verifies: R-PRV-01 for events parked in the dead-letter stream
func TestSubjectRequestsCoverDeadLetters(t *testing.T) {
	_, a := seed(t)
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
	park := func(org string, actors ...string) {
		events := []*domain.Event{}
		for _, actor := range actors {
			events = append(events, &domain.Event{Org: org, ActorID: actor, Code: "sales.order.placed"})
		}
		data, err := json.Marshal(events)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.Publish(ctx, cfg.DLQSubject+"."+cfg.Subject+"."+org+".shop", data); err != nil {
			t.Fatal(err)
		}
	}
	park("default", "u9", "u8")
	park("default", "u9")
	park("other", "u9")
	a.Dead = natsbus.DeadLetters{JS: js, Config: cfg}

	var out strings.Builder
	if _, err := a.SubjectExport(ctx, "default", "u9", &out); err != nil || !strings.Contains(out.String(), `"actor_id":"u9"`) {
		t.Fatalf("export: %q %v", out.String(), err)
	}
	if n, err := a.SubjectPurge(ctx, "default", "u9"); err != nil || n != 2 {
		t.Fatalf("purge: %d %v", n, err)
	}
	info, err := dlq.Info(ctx, jetstream.WithSubjectFilter(">"))
	if err != nil {
		t.Fatal(err)
	}
	// The other event of the mixed message and the other organization's message stay.
	if info.State.Msgs != 2 {
		t.Fatalf("messages left: %d", info.State.Msgs)
	}
	out.Reset()
	if n, err := a.SubjectExport(ctx, "default", "u8", &out); err != nil || n != 1 {
		t.Fatalf("neighbour: %d %v", n, err)
	}
}

// Verifies: R-OPS-01, R-ING-01 — an operator can see why events were parked and get them stored.
func TestDeadLettersAreListedAndReplayed(t *testing.T) {
	w := newWorld(t, "single")
	ctx := context.Background()
	base, _ := w.start("all")
	key := w.setup(base, "default")
	// A constraint the data cannot meet stands in for any fault that parks events.
	exec := func(sql string) {
		if _, err := w.pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("ALTER TABLE events.events ADD CONSTRAINT broken CHECK (event_code = '')")
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1},"actor_id":"private-actor"}`)
	run := func(action string) string {
		var out bytes.Buffer
		if err := app.Run(ctx, w.cfg, cli.Command{Name: "dlq", Action: action, Org: "default"}, &out, quiet); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	w.eventually("parked", func() bool { return run("list") != "" })
	if got := run("list"); !strings.Contains(got, "sales.order.placed") || !strings.Contains(got, "broken") ||
		strings.Contains(got, "private-actor") {
		t.Fatalf("list: %s", got)
	}
	exec("ALTER TABLE events.events DROP CONSTRAINT broken")
	run("replay")
	w.eventually("stored", func() bool { return w.count("actor_id='private-actor'") == 1 })
	if got := run("list"); got != "" {
		t.Fatalf("left behind: %s", got)
	}
}

// Verifies: R-OPS-01 — an operator can drop dead letters deliberately, and nothing goes without --yes.
func TestDeadLettersAreDiscardedOnlyOnRequest(t *testing.T) {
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
	for _, org := range []string{"default", "default", "other"} {
		if _, err := js.Publish(ctx, cfg.DLQSubject+"."+cfg.Subject+"."+org+".shop", []byte(`[]`)); err != nil {
			t.Fatal(err)
		}
	}
	dead := natsbus.DeadLetters{JS: js, Config: cfg}
	left := func() uint64 {
		info, err := dlq.Info(ctx, jetstream.WithSubjectFilter(">"))
		if err != nil {
			t.Fatal(err)
		}
		return info.State.Msgs
	}

	if got, err := dead.Discard(ctx, "default", 0, false); err != nil || len(got) != 2 || left() != 3 {
		t.Fatalf("dry run: %d %v, %d left", len(got), err, left())
	}
	first, _ := dead.List(ctx, "default")
	if _, err := dead.Discard(ctx, "default", first[0].Seq+100, true); err == nil {
		t.Fatal("discarding a message that is not parked succeeded")
	}
	if got, err := dead.Discard(ctx, "default", first[1].Seq, true); err != nil || len(got) != 1 || left() != 2 {
		t.Fatalf("one message: %d %v, %d left", len(got), err, left())
	}
	if got, err := dead.Discard(ctx, "default", 0, true); err != nil || len(got) != 1 || left() != 1 {
		t.Fatalf("the rest: %d %v, %d left", len(got), err, left())
	}
	if rest, _ := dead.List(ctx, "other"); len(rest) != 1 { // another organization's are not touched
		t.Fatalf("other organization: %d", len(rest))
	}
}
