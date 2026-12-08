// Package ports declares the interfaces at cairn's borders.
package ports

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/leandrolor/cairn/internal/domain"
)

// ErrUnavailable means the broker could not durably accept events (full, down, or timed out).
var ErrUnavailable = errors.New("event broker unavailable")

// Publisher durably stores events. A nil error means every event is persisted by the broker.
type Publisher interface {
	Publish(ctx context.Context, events []*domain.Event) error
}

// Message is one delivery from the broker: a JSON array of events.
type Message interface {
	Data() []byte
	Deliveries() int
	Ack() error
	Retry() error
	// DeadLetter durably parks data (the message, or one event of it) with a reason.
	// It does not acknowledge the message.
	DeadLetter(ctx context.Context, data []byte, reason string) error
}

// Consumer pulls batches of deliveries.
type Consumer interface {
	// Fetch returns messages totalling at most about maxBytes.
	Fetch(ctx context.Context, maxBytes int) ([]Message, error)
}

// EventSink stores events idempotently.
type EventSink interface {
	Insert(ctx context.Context, events []*domain.Event) error
	// Permanent reports whether err is caused by the data itself, so retrying cannot help.
	Permanent(err error) bool
}

// CatalogReader is the ingest path's view of the catalog.
type CatalogReader interface {
	Key(hash string) (domain.Key, bool)
	Definition(orgID, appID uuid.UUID, code string) (domain.Definition, bool)
}

// ArchiveStore holds archive objects under slash-separated paths.
type ArchiveStore interface {
	// Put atomically stores the local file at path, replacing any previous object.
	Put(ctx context.Context, path, local string) error
	// Local returns a filesystem path from which the object can be read.
	Local(ctx context.Context, path string) (string, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, path string) error
}

// Codec reads and writes Parquet parts.
type Codec interface {
	Write(ctx context.Context, local string, events []*domain.Event) error
	Read(ctx context.Context, local string) ([]*domain.Event, error)
}

// DeadLetterStore rewrites the parked messages of one organization.
type DeadLetterStore interface {
	// Rewrite replaces each message for which fn reports a change; nil data drops it.
	Rewrite(ctx context.Context, org string, fn func(data []byte) ([]byte, bool, error)) error
}
