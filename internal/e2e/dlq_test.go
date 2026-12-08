//go:build integration && !noduckdb

package e2e

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/leandrolor/cairn/internal/adapters/natsbus"
	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/platform/testenv"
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
