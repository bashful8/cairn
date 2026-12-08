// Package postgres implements the storage ports on Postgres.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/leandrolor/cairn/internal/domain"
)

// Columns of events.events, in COPY order.
var columns = []string{
	"event_id", "org_id", "app_id", "env", "event_code", "schema_version", "occurred_at", "received_at",
	"actor_id", "anonymous_id", "device_id", "session_id", "tenant_id", "trace_id", "causation_id",
	"app_version", "ip", "user_agent", "locale", "origin", "trust", "context", "payload",
}

const partitionLock = 7_384_202

// erased drops events of subjects under an active erasure request (LGPD denylist).
const erased = ` WHERE NOT EXISTS (SELECT 1 FROM ops.erasure_requests r
	WHERE r.org_id = i.org_id AND r.expires_at > now() AND r.subject IN (i.actor_id, i.anonymous_id))`

// Sink writes batches with COPY into a temp table, then inserts ignoring duplicates.
type Sink struct {
	pool       *pgxpool.Pool
	mu         sync.Mutex
	partitions map[string]bool
}

// NewSink returns an EventSink.
func NewSink(pool *pgxpool.Pool) *Sink { return &Sink{pool: pool, partitions: map[string]bool{}} }

// Insert implements ports.EventSink.
func (s *Sink) Insert(ctx context.Context, events []*domain.Event) error {
	for _, e := range events {
		if err := s.ensurePartition(ctx, e.OccurredAt); err != nil {
			return fmt.Errorf("partition: %w", err)
		}
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `CREATE TEMP TABLE incoming (LIKE events.events INCLUDING DEFAULTS) ON COMMIT DROP`)
		if err != nil {
			return err
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"incoming"}, columns,
			pgx.CopyFromSlice(len(events), func(i int) ([]any, error) { return row(events[i]), nil }))
		if err != nil {
			return err
		}
		cols := strings.Join(columns, ",")
		_, err = tx.Exec(ctx, "INSERT INTO events.events ("+cols+") SELECT "+cols+" FROM incoming i"+erased+" ON CONFLICT DO NOTHING")
		return err
	})
}

func row(e *domain.Event) []any {
	opt := func(s string) any {
		if s == "" {
			return nil
		}
		return s
	}
	doc := func(b []byte) []byte {
		if len(b) == 0 {
			return []byte("{}")
		}
		return b
	}
	return []any{
		e.EventID, e.OrgID, e.AppID, e.Env, e.Code, e.SchemaVersion, e.OccurredAt, e.ReceivedAt,
		opt(e.ActorID), opt(e.AnonymousID), opt(e.DeviceID), opt(e.SessionID), opt(e.TenantID),
		opt(e.TraceID), opt(e.CausationID), opt(e.AppVersion), opt(e.IP), opt(e.UserAgent),
		opt(e.Locale), opt(e.Origin), e.Trust, doc(e.Context), doc(e.Payload),
	}
}

func (s *Sink) ensurePartition(ctx context.Context, at time.Time) error {
	at = at.UTC()
	from := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
	name := "events_" + from.Format("2006_01")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.partitions[name] {
		return nil
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", partitionLock); err != nil {
			return err
		}
		// Partitions get no grants: reads go through the parent, where RLS applies.
		_, err := tx.Exec(ctx, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS events.%s PARTITION OF events.events FOR VALUES FROM ('%s') TO ('%s')",
			name, from.Format(time.RFC3339), from.AddDate(0, 1, 0).Format(time.RFC3339)))
		return err
	})
	if err == nil {
		s.partitions[name] = true
	}
	return err
}

// Permanent implements ports.EventSink: data exceptions and constraint violations.
func (s *Sink) Permanent(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	return strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "23")
}
