// Package natsbus implements the Publisher and Consumer ports on NATS JetStream.
package natsbus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

// Config names the streams. Tests override the names to stay isolated.
type Config struct {
	Stream, Subject, DLQ, DLQSubject string
	MaxBytes                         int64
	AckWait, RetryDelay              time.Duration
}

// Defaults is the production layout.
func Defaults(maxBytes int64) Config {
	return Config{
		Stream: "EVENTS", Subject: "events", DLQ: "EVENTS_DLQ", DLQSubject: "events_dlq",
		MaxBytes: maxBytes, AckWait: 30 * time.Second, RetryDelay: 5 * time.Second,
	}
}

const (
	dedupWindow    = 10 * time.Minute
	publishTimeout = 5 * time.Second
	fetchWait      = time.Second
	consumerName   = "worker"
)

// Bus is a configured pair of streams.
type Bus struct {
	js  jetstream.JetStream
	cfg Config

	mu     sync.Mutex
	queues map[string]*queue // by subject
}

// queue collects the publishes that arrive while one is being written to disk.
type queue struct {
	waiting []pending
}

type pending struct {
	events []*domain.Event
	done   chan error
}

// Open creates or updates the streams.
func Open(ctx context.Context, js jetstream.JetStream, cfg Config) (*Bus, error) {
	// Work-queue retention: acked messages are removed, so MaxBytes measures the backlog only.
	// DiscardNew turns a full stream into publish errors, which the API reports as 503.
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: cfg.Stream, Subjects: []string{cfg.Subject + ".>"},
		Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage,
		MaxBytes: cfg.MaxBytes, Discard: jetstream.DiscardNew, Duplicates: dedupWindow,
	})
	if err != nil {
		return nil, fmt.Errorf("stream %s: %w", cfg.Stream, err)
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: cfg.DLQ, Subjects: []string{cfg.DLQSubject + ".>"}, Storage: jetstream.FileStorage,
	})
	if err != nil {
		return nil, fmt.Errorf("stream %s: %w", cfg.DLQ, err)
	}
	return &Bus{js: js, cfg: cfg, queues: map[string]*queue{}}, nil
}

// maxMessage keeps a message safely under the NATS default max_payload of 1 MB.
const maxMessage = 512 << 10

type chunk struct {
	data []byte
	id   string
}

// chunks packs events into JSON arrays of at most maxMessage bytes. The dedup id covers the
// application and the set of event ids, so an identical retry is recognised by the stream.
func chunks(events []*domain.Event) ([]chunk, error) {
	var out []chunk
	var items []json.RawMessage
	var ids []string
	size := 0
	flush := func() error {
		if len(items) == 0 {
			return nil
		}
		data, err := json.Marshal(items)
		if err != nil {
			return err
		}
		slices.Sort(ids)
		sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
		out = append(out, chunk{data, hex.EncodeToString(sum[:])})
		items, ids, size = nil, nil, 0
		return nil
	}
	for _, e := range events {
		item, err := json.Marshal(e)
		if err != nil {
			return nil, fmt.Errorf("encode %s: %w", e.EventID, err)
		}
		if size+len(item)+1 > maxMessage {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		items = append(items, item)
		ids = append(ids, e.AppID.String()+":"+e.EventID.String())
		size += len(item) + 1
	}
	return out, flush()
}

// Publish implements ports.Publisher: it returns nil only after every PubAck.
// The events of one call belong to one application. Calls that arrive while that application's previous
// message is being synced share the next one, so syncs and acknowledgements do not grow with the request
// rate. An idle application publishes at once.
//
// Sharing a message changes its dedup id, so a call holding an event that only that id can recognise on
// retry is sent alone.
func (b *Bus) Publish(ctx context.Context, events []*domain.Event) error {
	if len(events) == 0 {
		return nil
	}
	subject := b.cfg.Subject + "." + events[0].Org + "." + events[0].App
	if slices.ContainsFunc(events, func(e *domain.Event) bool { return e.RetryUnstable }) {
		return b.send(ctx, subject, events)
	}
	p := pending{events, make(chan error, 1)}
	b.mu.Lock()
	q := b.queues[subject]
	if q == nil {
		q = &queue{}
		b.queues[subject] = q
		go b.drain(context.WithoutCancel(ctx), subject, q)
	}
	q.waiting = append(q.waiting, p)
	b.mu.Unlock()
	select {
	case err := <-p.done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("%w: %v", ports.ErrUnavailable, ctx.Err())
	}
}

// drain sends what has queued up for a subject, group after group, until nothing is waiting.
func (b *Bus) drain(ctx context.Context, subject string, q *queue) {
	for {
		b.mu.Lock()
		group := q.waiting
		q.waiting = nil
		if len(group) == 0 {
			delete(b.queues, subject)
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()

		var events []*domain.Event
		for _, p := range group {
			events = append(events, p.events...)
		}
		err := b.send(ctx, subject, events)
		for _, p := range group {
			p.done <- err
		}
	}
}

// send publishes events and waits for the broker to have them on disk.
func (b *Bus) send(ctx context.Context, subject string, events []*domain.Event) error {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	packed, err := chunks(events)
	if err != nil {
		return err
	}
	futures := make([]jetstream.PubAckFuture, 0, len(packed))
	for _, c := range packed {
		f, err := b.js.PublishAsync(subject, c.data, jetstream.WithMsgID(c.id))
		if err != nil {
			return fmt.Errorf("%w: %v", ports.ErrUnavailable, err)
		}
		futures = append(futures, f)
	}
	for _, f := range futures {
		select {
		case <-f.Ok():
		case err := <-f.Err():
			return fmt.Errorf("%w: %v", ports.ErrUnavailable, err)
		case <-ctx.Done():
			return fmt.Errorf("%w: %v", ports.ErrUnavailable, ctx.Err())
		}
	}
	return nil
}

type consumer struct {
	bus *Bus
	c   jetstream.Consumer
}

// Consumer returns the durable pull consumer shared by all workers.
func (b *Bus) Consumer(ctx context.Context) (ports.Consumer, error) {
	c, err := b.js.CreateOrUpdateConsumer(ctx, b.cfg.Stream, jetstream.ConsumerConfig{
		Durable: consumerName, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: b.cfg.AckWait, MaxDeliver: -1, MaxAckPending: 10_000,
	})
	if err != nil {
		return nil, fmt.Errorf("consumer: %w", err)
	}
	return &consumer{b, c}, nil
}

// Fetch implements ports.Consumer.
func (c *consumer) Fetch(_ context.Context, maxBytes int) ([]ports.Message, error) {
	batch, err := c.c.FetchBytes(maxBytes, jetstream.FetchMaxWait(fetchWait))
	if err != nil {
		return nil, err
	}
	var out []ports.Message
	for m := range batch.Messages() {
		out = append(out, message{c.bus, m})
	}
	if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) && len(out) == 0 {
		return nil, err
	}
	return out, nil
}

type message struct {
	bus *Bus
	m   jetstream.Msg
}

func (m message) Data() []byte { return m.m.Data() }

func (m message) Deliveries() int {
	md, err := m.m.Metadata()
	if err != nil {
		return 1
	}
	return int(md.NumDelivered)
}

func (m message) Ack() error   { return m.m.Ack() }
func (m message) Retry() error { return m.m.NakWithDelay(m.bus.cfg.RetryDelay) }

func (m message) DeadLetter(ctx context.Context, data []byte, reason string) error {
	msg := nats.NewMsg(m.bus.cfg.DLQSubject + "." + m.m.Subject())
	msg.Data = data
	msg.Header.Set("Cairn-Reason", reason)
	if _, err := m.bus.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("dead letter: %w", err)
	}
	// The reason stays in the Cairn-Reason header: it can quote event data.
	slog.Warn("dead-lettered", "subject", m.m.Subject())
	return nil
}
