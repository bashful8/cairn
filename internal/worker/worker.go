// Package worker moves events from the broker into the hot store.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

const (
	// fetchBytes bounds one round of work (a few thousand events).
	fetchBytes = 4 << 20
	// MaxDeliver is how often a message may fail for an unclassified reason before it is dead-lettered.
	MaxDeliver = 20
)

// Worker is Fetch → Insert → Ack. Ack happens only after every event of a message
// is either committed or safely dead-lettered.
type Worker struct {
	Consumer ports.Consumer
	Sink     ports.EventSink
	Log      *slog.Logger
}

// Run processes batches until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := w.Step(ctx); err != nil && ctx.Err() == nil {
			w.Log.Error("worker", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

type delivery struct {
	msg       ports.Message
	transient error // some event could not be stored for now
	parkErr   error // some event could not be dead-lettered
}

type pending struct {
	from  *delivery
	event *domain.Event
}

// Step handles one fetch.
func (w *Worker) Step(ctx context.Context) error {
	msgs, err := w.Consumer.Fetch(ctx, fetchBytes)
	if err != nil || len(msgs) == 0 {
		return err
	}
	var deliveries []*delivery
	var batch []pending
	var errs []error
	for _, m := range msgs {
		d := &delivery{msg: m}
		deliveries = append(deliveries, d)
		var events []*domain.Event
		if err := json.Unmarshal(m.Data(), &events); err != nil || slices.Contains(events, nil) {
			d.parkErr = m.DeadLetter(ctx, m.Data(), fmt.Sprintf("decode: %v", err))
			continue
		}
		for _, e := range events {
			batch = append(batch, pending{d, e})
		}
	}
	w.store(ctx, batch, &errs)

	for _, d := range deliveries {
		switch {
		case d.transient != nil && d.msg.Deliveries() >= MaxDeliver:
			// Already stored events of this message are harmless in the dead letter: inserts are idempotent.
			if err := d.msg.DeadLetter(ctx, d.msg.Data(), d.transient.Error()); err != nil {
				errs = append(errs, err, d.msg.Retry())
			} else {
				errs = append(errs, d.msg.Ack())
			}
		case d.transient != nil || d.parkErr != nil:
			errs = append(errs, d.parkErr, d.msg.Retry())
		default:
			errs = append(errs, d.msg.Ack())
		}
	}
	return errors.Join(errs...)
}

// store inserts the batch; when the data is at fault it bisects to isolate the poisoned events.
func (w *Worker) store(ctx context.Context, batch []pending, errs *[]error) {
	if len(batch) == 0 {
		return
	}
	events := make([]*domain.Event, len(batch))
	for i, p := range batch {
		events[i] = p.event
	}
	err := w.Sink.Insert(ctx, events)
	switch {
	case err == nil:
	case w.Sink.Permanent(err) && len(batch) > 1:
		mid := len(batch) / 2
		w.store(ctx, batch[:mid], errs)
		w.store(ctx, batch[mid:], errs)
	case w.Sink.Permanent(err):
		*errs = append(*errs, err)
		p := batch[0]
		data, merr := json.Marshal([]*domain.Event{p.event})
		if merr == nil {
			merr = p.from.msg.DeadLetter(ctx, data, err.Error())
		}
		if merr != nil {
			p.from.parkErr = merr
		}
	default:
		// Transient (database down, timeout): keep the messages.
		*errs = append(*errs, err)
		for _, p := range batch {
			p.from.transient = err
		}
	}
}
