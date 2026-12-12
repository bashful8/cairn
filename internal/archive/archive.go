// Package archive moves events into the Parquet archive, the complete record, and back.
package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bashful8/cairn/internal/delta"
	"github.com/bashful8/cairn/internal/domain"
	"github.com/bashful8/cairn/internal/ports"
)

const (
	partRows        = 100_000
	maintenanceLock = 7_384_203
	manifestDir     = "_manifest/"
	catalogLatest   = "_catalog/latest.json"
)

// Archive ties the hot store to the archive.
type Archive struct {
	Pool  *pgxpool.Pool
	Store ports.ArchiveStore
	Codec ports.Codec
	Now   func() time.Time
	// Dead holds events that could not be stored; subject requests cover them. Nil when there is no broker.
	Dead ports.DeadLetterStore
	// HotLimit overrides MaxHot (tests).
	HotLimit int
	// Delta keeps a Delta log next to the parts, so that Spark and other engines read the archive as a table.
	Delta bool

	deltaMu       sync.Mutex
	deltaPending  map[string]bool // organizations whose last sync failed
	deltaCaughtUp bool
	deltaStates   map[string]delta.State // last log state read or written, by organization
}

func (a *Archive) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

// Manifest describes one part; it is written after the part, so a listed part is complete.
type Manifest struct {
	Path   string `json:"path"`
	Org    string `json:"org"`
	App    string `json:"app"`
	Day    string `json:"day"` // received date, or occurred month for imports
	Rows   int    `json:"rows"`
	SHA256 string `json:"sha256"`
	// Bytes and Stats feed the Delta log; parts written before it was added have neither.
	Bytes int64        `json:"bytes,omitempty"`
	Stats *delta.Stats `json:"stats,omitempty"`
}

// locked serialises export, prune, erasure and restore across processes.
func (a *Archive) locked(ctx context.Context, fn func() error) error {
	conn, err := a.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	raw := conn.Hijack() // closing the session releases the lock whatever happens
	defer raw.Close(context.WithoutCancel(ctx))
	if _, err := raw.Exec(ctx, "SELECT pg_advisory_lock($1)", maintenanceLock); err != nil {
		return err
	}
	return fn()
}

const selectEvents = `SELECT e.event_id, e.org_id, e.app_id, o.slug, a.slug, e.env, e.event_code, e.schema_version,
	e.occurred_at, e.received_at, coalesce(e.actor_id,''), coalesce(e.anonymous_id,''), coalesce(e.device_id,''),
	coalesce(e.session_id,''), coalesce(e.tenant_id,''), coalesce(e.trace_id,''), coalesce(e.causation_id,''),
	coalesce(e.app_version,''), coalesce(e.ip,''), coalesce(e.user_agent,''), coalesce(e.locale,''),
	coalesce(e.origin,''), e.trust, e.context::text, e.payload::text
	FROM events.events e
	JOIN catalog.organizations o ON o.id = e.org_id
	JOIN catalog.applications a ON a.id = e.app_id `

// Hot reads events from Postgres; where refers to the table as e.
func Hot(ctx context.Context, pool *pgxpool.Pool, where string, args ...any) ([]*domain.Event, error) {
	rows, err := pool.Query(ctx, selectEvents+where, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*domain.Event, error) {
		e := &domain.Event{}
		var c, p string
		err := r.Scan(&e.EventID, &e.OrgID, &e.AppID, &e.Org, &e.App, &e.Env, &e.Code, &e.SchemaVersion,
			&e.OccurredAt, &e.ReceivedAt, &e.ActorID, &e.AnonymousID, &e.DeviceID, &e.SessionID, &e.TenantID,
			&e.TraceID, &e.CausationID, &e.AppVersion, &e.IP, &e.UserAgent, &e.Locale, &e.Origin, &e.Trust, &c, &p)
		e.Context, e.Payload = json.RawMessage(c), json.RawMessage(p)
		e.OccurredAt, e.ReceivedAt = e.OccurredAt.UTC(), e.ReceivedAt.UTC()
		return e, err
	})
}

// Export writes every not-yet-archived event received before today (UTC). It is safe to repeat:
// rows are marked only after their manifest exists, and a part's name derives from its content.
// Late arrivals simply form another part.
func (a *Archive) Export(ctx context.Context) (exported int, err error) {
	touched := map[string]bool{}
	err = a.locked(ctx, func() (err error) {
		// Even a failed export leaves parts behind that the Delta log should list.
		defer func() { err = errors.Join(err, a.syncOrgs(ctx, touched, nil)) }()
		if err := a.snapshotCatalog(ctx); err != nil {
			return fmt.Errorf("catalog snapshot: %w", err)
		}
		today := a.now().Truncate(24 * time.Hour)
		for {
			var org, app string
			var day time.Time
			err := a.Pool.QueryRow(ctx, `SELECT o.slug, p.slug, (e.received_at AT TIME ZONE 'UTC')::date
				FROM events.events e
				JOIN catalog.organizations o ON o.id=e.org_id JOIN catalog.applications p ON p.id=e.app_id
				WHERE e.archived_at IS NULL AND e.received_at < $1 LIMIT 1`, today).Scan(&org, &app, &day)
			if errors.Is(err, pgx.ErrNoRows) {
				_, err := a.Pool.Exec(ctx, `INSERT INTO ops.export_state (last_export) VALUES (now())
					ON CONFLICT (only_row) DO UPDATE SET last_export = now()`)
				return err
			}
			if err != nil {
				return err
			}
			events, err := Hot(ctx, a.Pool, `WHERE e.archived_at IS NULL AND o.slug=$1 AND a.slug=$2
				AND e.received_at >= $3 AND e.received_at < $4 ORDER BY e.event_code, e.occurred_at, e.event_id LIMIT $5`,
				org, app, day, day.AddDate(0, 0, 1), partRows)
			if err != nil {
				return err
			}
			d := day.Format(time.DateOnly)
			dir := "archive/org=" + org + "/received_date=" + d + "/app=" + app
			if _, err := a.writePart(ctx, dir, Manifest{Org: org, App: app, Day: d}, events); err != nil {
				return err
			}
			touched[org] = true
			if err := a.mark(ctx, events); err != nil {
				return err
			}
			exported += len(events)
		}
	})
	return exported, err
}

func (a *Archive) mark(ctx context.Context, events []*domain.Event) error {
	ids := make([]string, len(events))
	times := make([]time.Time, len(events))
	orgs := make([]string, len(events))
	for i, e := range events {
		ids[i], times[i], orgs[i] = e.EventID.String(), e.OccurredAt, e.OrgID.String()
	}
	tag, err := a.Pool.Exec(ctx, `UPDATE events.events SET archived_at = now()
		WHERE (event_id, occurred_at, org_id) IN (SELECT * FROM unnest($1::uuid[], $2::timestamptz[], $3::uuid[]))`,
		ids, times, orgs)
	if err == nil && int(tag.RowsAffected()) != len(events) {
		return fmt.Errorf("marked %d of %d archived rows", tag.RowsAffected(), len(events))
	}
	return err
}

func partName(events []*domain.Event) string {
	keys := make([]string, len(events))
	for i, e := range events {
		keys[i] = e.EventID.String() + e.OccurredAt.Format(time.RFC3339Nano)
	}
	slices.Sort(keys)
	sum := sha256.Sum256([]byte(strings.Join(keys, "\n")))
	return "part-" + hex.EncodeToString(sum[:12]) + ".parquet"
}

func manifestPath(part string) string {
	return manifestDir + strings.TrimSuffix(part, ".parquet") + ".json"
}

func fileSum(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (a *Archive) putBytes(ctx context.Context, path string, data []byte) error {
	dir, err := os.MkdirTemp("", "cairn-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	local := filepath.Join(dir, "object")
	if err := os.WriteFile(local, data, 0o600); err != nil {
		return err
	}
	return a.Store.Put(ctx, path, local)
}

func (a *Archive) readBytes(ctx context.Context, path string) ([]byte, error) {
	local, err := a.Store.Local(ctx, path)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(local)
}

// writePart stores events as dir/part-<hash>.parquet, then its manifest, then the index row.
func (a *Archive) writePart(ctx context.Context, dir string, m Manifest, events []*domain.Event) (Manifest, error) {
	tmp, err := os.MkdirTemp("", "cairn-")
	if err != nil {
		return m, err
	}
	defer os.RemoveAll(tmp)
	local := filepath.Join(tmp, "part.parquet")
	if err := a.Codec.Write(ctx, local, events); err != nil {
		return m, fmt.Errorf("encode: %w", err)
	}
	m.Path, m.Rows = dir+"/"+partName(events), len(events)
	if m.SHA256, err = fileSum(local); err != nil {
		return m, err
	}
	fi, err := os.Stat(local)
	if err != nil {
		return m, err
	}
	m.Bytes, m.Stats = fi.Size(), statsOf(events)
	if err := a.Store.Put(ctx, m.Path, local); err != nil {
		return m, err
	}
	data, err := json.Marshal(m)
	if err != nil {
		return m, err
	}
	if err := a.putBytes(ctx, manifestPath(m.Path), data); err != nil {
		return m, err
	}
	return m, a.index(ctx, m)
}

// statsOf summarises events for the Delta log, at the precision the archive stores them.
func statsOf(events []*domain.Event) *delta.Stats {
	if len(events) == 0 {
		return nil
	}
	st := &delta.Stats{MinCode: events[0].Code, MaxCode: events[0].Code,
		MinOccurred: events[0].OccurredAt, MaxOccurred: events[0].OccurredAt,
		MinReceived: events[0].ReceivedAt, MaxReceived: events[0].ReceivedAt}
	for _, e := range events[1:] {
		st.MinCode, st.MaxCode = min(st.MinCode, e.Code), max(st.MaxCode, e.Code)
		if e.OccurredAt.Before(st.MinOccurred) {
			st.MinOccurred = e.OccurredAt
		}
		if e.OccurredAt.After(st.MaxOccurred) {
			st.MaxOccurred = e.OccurredAt
		}
		if e.ReceivedAt.Before(st.MinReceived) {
			st.MinReceived = e.ReceivedAt
		}
		if e.ReceivedAt.After(st.MaxReceived) {
			st.MaxReceived = e.ReceivedAt
		}
	}
	for _, t := range []*time.Time{&st.MinOccurred, &st.MaxOccurred, &st.MinReceived, &st.MaxReceived} {
		*t = t.UTC().Truncate(time.Microsecond)
	}
	return st
}

func (a *Archive) index(ctx context.Context, m Manifest) error {
	day := m.Day
	if len(day) == len("2006-01") {
		day += "-01"
	}
	_, err := a.Pool.Exec(ctx, `INSERT INTO ops.archive_manifest (path, org, app, day, rows, sha256)
		VALUES ($1,$2,$3,$4::text::date,$5,$6) ON CONFLICT (path) DO UPDATE SET rows=$5, sha256=$6`,
		m.Path, m.Org, m.App, day, m.Rows, m.SHA256)
	return err
}

func (a *Archive) removePart(ctx context.Context, path string) error {
	// Manifest first: a part without a manifest is ignored.
	if err := a.Store.Delete(ctx, manifestPath(path)); err != nil {
		return err
	}
	if err := a.Store.Delete(ctx, path); err != nil {
		return err
	}
	_, err := a.Pool.Exec(ctx, "DELETE FROM ops.archive_manifest WHERE path=$1", path)
	return err
}

// Manifests lists the complete parts, read from the archive itself. org "" means all.
func (a *Archive) Manifests(ctx context.Context, org string) ([]Manifest, error) {
	prefix := manifestDir + "archive/"
	if org != "" {
		prefix += "org=" + org + "/"
	}
	paths, err := a.Store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	out := make([]Manifest, 0, len(paths))
	for _, p := range paths {
		data, err := a.readBytes(ctx, p)
		if err != nil {
			return nil, err
		}
		var m Manifest
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		out = append(out, m)
	}
	return out, nil
}

// readPart verifies the checksum before decoding.
func (a *Archive) readPart(ctx context.Context, m Manifest) ([]*domain.Event, error) {
	local, err := a.Store.Local(ctx, m.Path)
	if err != nil {
		return nil, err
	}
	sum, err := fileSum(local)
	if err != nil {
		return nil, err
	}
	if sum != m.SHA256 {
		return nil, fmt.Errorf("%s: checksum mismatch", m.Path)
	}
	return a.Codec.Read(ctx, local)
}

// Prune removes archived rows older than hot from Postgres and, if retention > 0,
// parts older than retention from the archive. Unarchived rows are never removed.
func (a *Archive) Prune(ctx context.Context, hot, retention time.Duration) (rows int64, parts int, err error) {
	err = a.locked(ctx, func() error {
		tag, err := a.Pool.Exec(ctx, "DELETE FROM events.events WHERE archived_at IS NOT NULL AND received_at < $1",
			a.now().Add(-hot))
		if err != nil {
			return err
		}
		rows = tag.RowsAffected()
		if _, err := a.Pool.Exec(ctx, "DELETE FROM ops.erasure_requests WHERE expires_at < $1", a.now()); err != nil {
			return err
		}
		if retention <= 0 {
			return nil
		}
		found, err := a.Pool.Query(ctx, `SELECT path FROM ops.archive_manifest WHERE
			CASE WHEN path LIKE '%/imports/%' THEN day + interval '1 month' ELSE day + interval '1 day' END <= $1`,
			a.now().Add(-retention))
		if err != nil {
			return err
		}
		old, err := pgx.CollectRows(found, pgx.RowTo[string])
		if err != nil {
			return err
		}
		// Readers stop seeing the parts before they are deleted. A failed sync must not keep expired
		// data, so deletion goes on and the sync is retried (CatchUpDelta).
		gone, orgs := map[string]bool{}, map[string]bool{}
		for _, p := range old {
			gone[p], orgs[orgOf(p)] = true, true
		}
		syncErr := a.syncOrgs(ctx, orgs, gone)
		for _, p := range old {
			if err := a.removePart(ctx, p); err != nil {
				return errors.Join(err, syncErr)
			}
			parts++
		}
		return syncErr
	})
	return rows, parts, err
}
