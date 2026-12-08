//go:build integration

package natsbus

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/platform/testenv"
	"github.com/leandrolor/cairn/internal/ports"
)

func testBus(t *testing.T, maxBytes int64) (*Bus, jetstream.Stream) {
	t.Helper()
	js, ctx := testenv.NATS(t), context.Background()
	cfg := Defaults(maxBytes)
	cfg.Stream, cfg.Subject = testenv.Name(t, "EVENTS"), testenv.Name(t, "events")
	cfg.DLQ, cfg.DLQSubject = testenv.Name(t, "DLQ"), testenv.Name(t, "dlq")
	_ = js.DeleteStream(ctx, cfg.Stream)
	bus, err := Open(ctx, js, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = js.DeleteStream(context.Background(), cfg.Stream)
		_ = js.DeleteStream(context.Background(), cfg.DLQ)
	})
	stream, err := js.Stream(ctx, cfg.Stream)
	if err != nil {
		t.Fatal(err)
	}
	return bus, stream
}

func publishConcurrently(bus *Bus, n int, unstable bool) []error {
	app := uuid.New()
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			errs[i] = bus.Publish(context.Background(), []*domain.Event{{
				EventID: uuid.New(), AppID: app, Org: "o", App: "a", RetryUnstable: unstable,
			}})
		})
	}
	wg.Wait()
	return errs
}

// Verifies: R-PRF-01, R-ING-02
func TestConcurrentPublishesShareMessages(t *testing.T) {
	ctx := context.Background()
	const n = 200
	for _, unstable := range []bool{false, true} {
		bus, stream := testBus(t, 8<<20)
		if err := errors.Join(publishConcurrently(bus, n, unstable)...); err != nil {
			t.Fatal(err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		events := 0
		for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
			msg, err := stream.GetMsg(ctx, seq)
			if err != nil {
				t.Fatal(err)
			}
			var in []domain.Event
			if err := json.Unmarshal(msg.Data, &in); err != nil {
				t.Fatal(err)
			}
			events += len(in)
		}
		switch msgs := int(info.State.Msgs); {
		case events != n:
			t.Fatalf("stored %d of %d", events, n)
		case unstable && msgs != n:
			t.Fatalf("an unstable event shared a message: %d messages", msgs)
		case !unstable && msgs >= n:
			t.Fatalf("nothing was grouped: %d messages", msgs)
		}
	}
}

// Verifies: R-ING-06 — every caller sharing a refused message is told.
func TestFullStreamRefusesEveryCaller(t *testing.T) {
	bus, _ := testBus(t, 1)
	for _, err := range publishConcurrently(bus, 20, false) {
		if !errors.Is(err, ports.ErrUnavailable) {
			t.Fatalf("got %v", err)
		}
	}
}
