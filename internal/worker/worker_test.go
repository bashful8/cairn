package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

type msg struct {
	data       string
	deliveries int
	state      string
	parked     []string
	parkFails  bool
}

func (m *msg) Data() []byte    { return []byte(m.data) }
func (m *msg) Deliveries() int { return m.deliveries }
func (m *msg) Ack() error      { m.state = "ack"; return nil }
func (m *msg) Retry() error    { m.state = "retry"; return nil }
func (m *msg) DeadLetter(_ context.Context, data []byte, _ string) error {
	if m.parkFails {
		return errDown
	}
	m.parked = append(m.parked, string(data))
	return nil
}

type consumer []ports.Message

func (c consumer) Fetch(context.Context, int) ([]ports.Message, error) { return c, nil }

var errPoison, errDown = errors.New("poison"), errors.New("down")

type sink struct{ down bool }

func (s sink) Insert(_ context.Context, events []*domain.Event) error {
	if s.down {
		return errDown
	}
	for _, e := range events {
		if e.Code == "bad" {
			return errPoison
		}
	}
	return nil
}
func (sink) Permanent(err error) bool { return errors.Is(err, errPoison) }

func run(down bool, msgs ...*msg) {
	c := consumer{}
	for _, m := range msgs {
		c = append(c, m)
	}
	w := &Worker{Consumer: c, Sink: sink{down}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	_ = w.Step(context.Background()) // outcomes are asserted on the messages
}

// Verifies: R-ING-01
func TestAckOnlyAfterStoreAndPoisonIsolation(t *testing.T) {
	mixed := &msg{data: `[{"code":"ok"},{"code":"bad"},{"code":"ok"}]`}
	good := &msg{data: `[{"code":"ok"}]`}
	junk := &msg{data: `x`}
	stuck := &msg{data: `[{"code":"bad"}]`, parkFails: true}
	run(false, mixed, good, junk, stuck)
	for m, want := range map[*msg]string{mixed: "ack", good: "ack", junk: "ack", stuck: "retry"} {
		if m.state != want {
			t.Errorf("%s: %s, want %s", m.data, m.state, want)
		}
	}
	// Only the poisoned event is parked, not its neighbours.
	if len(mixed.parked) != 1 || !strings.Contains(mixed.parked[0], `"code":"bad"`) || strings.Contains(mixed.parked[0], `"code":"ok"`) {
		t.Errorf("mixed parked: %v", mixed.parked)
	}
	if len(good.parked) != 0 || len(junk.parked) != 1 {
		t.Errorf("parked: %v %v", good.parked, junk.parked)
	}
	fresh, old := &msg{data: `[{}]`, deliveries: 1}, &msg{data: `[{}]`, deliveries: MaxDeliver}
	run(true, fresh, old)
	if fresh.state != "retry" || old.state != "ack" || len(old.parked) != 1 || len(fresh.parked) != 0 {
		t.Errorf("outage: %s %s %v", fresh.state, old.state, old.parked)
	}
}
