package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/bashful8/cairn/internal/adapters/duck"
	"github.com/bashful8/cairn/internal/adapters/filestore"
	"github.com/bashful8/cairn/internal/adapters/s3store"
	"github.com/bashful8/cairn/internal/archive"
	"github.com/bashful8/cairn/internal/catalog"
	"github.com/bashful8/cairn/internal/platform/config"
)

const maintenanceEvery = time.Hour

// Past these ages something is wrong: the worker is not storing, or the daily export is not happening.
const (
	staleBacklog = 5 * time.Minute
	staleExport  = 48 * time.Hour
)

// closeArchive releases the store's local files, if it keeps any.
func closeArchive(a *archive.Archive, log *slog.Logger) {
	if c, ok := a.Store.(io.Closer); ok {
		if err := c.Close(); err != nil {
			log.Warn("close archive", "error", err)
		}
	}
}

// newArchive builds the archive service; Store is nil when ARCHIVE_TARGET is empty.
func newArchive(cfg config.Config, pool *pgxpool.Pool) (*archive.Archive, error) {
	a := &archive.Archive{Pool: pool, Codec: duck.Codec{}, Delta: cfg.ArchiveDelta}
	switch {
	case cfg.ArchiveTarget == "":
	case strings.HasPrefix(cfg.ArchiveTarget, "file://"):
		if !cfg.ArchiveAllowLocal {
			return nil, errors.New("ARCHIVE_TARGET is local disk: set CAIRN_ARCHIVE_ALLOW_LOCAL=true to accept that")
		}
		if !duck.Available {
			return nil, errors.New("this build cannot write Parquet (noduckdb)")
		}
		a.Store = filestore.Store{Root: strings.TrimPrefix(cfg.ArchiveTarget, "file://")}
	default:
		if !duck.Available {
			return nil, errors.New("this build cannot write Parquet (noduckdb)")
		}
		bucket, prefix, _ := strings.Cut(strings.TrimPrefix(cfg.ArchiveTarget, "s3://"), "/")
		store, err := s3store.New(s3store.Config{
			Bucket: bucket, Prefix: strings.Trim(prefix, "/"),
			Endpoint: os.Getenv("CAIRN_S3_ENDPOINT"), Region: os.Getenv("AWS_REGION"),
			AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		})
		if err != nil {
			return nil, err
		}
		a.Store = store
	}
	return a, nil
}

// Maintain exports complete days, then prunes.
func Maintain(ctx context.Context, a *archive.Archive, cfg config.Config, log *slog.Logger) error {
	if a.Store == nil {
		return errors.New("ARCHIVE_TARGET is not set")
	}
	exported, err := a.Export(ctx)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	rows, parts, err := a.Prune(ctx, cfg.HotWindow, cfg.ArchiveRetention)
	if err != nil {
		return fmt.Errorf("prune: %w", err)
	}
	log.Info("maintenance", "exported", exported, "pruned_rows", rows, "pruned_parts", parts)
	if err := a.CatchUpDelta(ctx); err != nil {
		return fmt.Errorf("delta: %w", err)
	}
	return nil
}

// Status is the operational state visible without external tools.
type Status struct {
	Backlog        uint64     `json:"backlog_batches"`        // accepted messages (each holds 1+ events) not yet stored
	BacklogAge     int64      `json:"backlog_oldest_seconds"` // keeps growing when the worker is stuck
	DeadLetters    uint64     `json:"dead_letters"`           // parked events needing attention
	HotRows        int64      `json:"hot_rows_estimate"`
	Unexported     *int64     `json:"unexported_rows"` // complete days still missing from the archive
	ArchivedParts  int64      `json:"archived_parts"`
	OldestPending  *time.Time `json:"oldest_unexported"` // receive time; includes today
	LastExport     *time.Time `json:"last_export"`
	DatabaseBytes  int64      `json:"database_bytes"`
	ArchiveEnabled bool       `json:"archive_enabled"`
	// Delta log per organization; absent unless CAIRN_ARCHIVE_DELTA is on.
	Delta map[string]archive.DeltaOrg `json:"delta,omitempty"`
	// Attribute indexes declared but not built yet (a build never blocks writes; this should fall to 0).
	IndexesBuilding int    `json:"indexes_building,omitempty"`
	Warning         string `json:"warning,omitempty"`
	// Events refused since yesterday (UTC), by "<org>/<app> <reason>".
	Rejected map[string]int64 `json:"rejected_since_yesterday"`
}

// A stalled database is what status has to report, so it never waits long on it.
const (
	statusTimeout  = 10 * time.Second
	statusLockWait = "2s"
)

func status(ctx context.Context, pool *pgxpool.Pool, js jetstream.JetStream, a *archive.Archive) (Status, error) {
	s := Status{ArchiveEnabled: a.Store != nil}
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	for name, into := range map[string]*uint64{"EVENTS": &s.Backlog, "EVENTS_DLQ": &s.DeadLetters} {
		stream, err := js.Stream(ctx, name)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			continue
		}
		if err != nil {
			return s, err
		}
		info, err := stream.Info(ctx)
		if err != nil {
			return s, err
		}
		*into = info.State.Msgs
		if name == "EVENTS" && info.State.Msgs > 0 {
			s.BacklogAge = int64(time.Since(info.State.FirstTime).Seconds())
		}
	}
	err := pool.QueryRow(ctx, `SELECT
		(SELECT coalesce(sum(greatest(c.reltuples,0)),0)::bigint FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
			WHERE i.inhparent='events.events'::regclass),
		(SELECT count(*) FROM ops.archive_manifest),
		(SELECT last_export FROM ops.export_state),
		pg_database_size(current_database())`).
		Scan(&s.HotRows, &s.ArchivedParts, &s.LastExport, &s.DatabaseBytes)
	if err != nil {
		return s, err
	}
	// The object store may be slow: it gets its own share of the time, so the database reads below still run.
	dctx, stop := context.WithTimeout(ctx, statusTimeout/3)
	s.Delta, err = a.DeltaStatus(dctx)
	stop()
	if err != nil {
		s.Warning = "the Delta log cannot be read: " + err.Error()
	} else {
		for _, org := range slices.Sorted(maps.Keys(s.Delta)) {
			if d := s.Delta[org]; !d.InSync() {
				s.Warning = joinWarning(s.Warning, fmt.Sprintf("the Delta table of %s lists %d of %d parts: run `cairn delta-sync`", org, d.Files, d.Parts))
			}
		}
	}
	if s.IndexesBuilding, err = catalog.PendingIndexes(ctx, pool); err != nil {
		return s, err
	}
	s.Rejected = map[string]int64{}
	rows, err := pool.Query(ctx, `SELECT org || '/' || app || ' ' || reason, sum(events)::bigint FROM ops.rejections
		WHERE day >= (now() AT TIME ZONE 'UTC')::date - 1 GROUP BY 1`)
	if err != nil {
		return s, err
	}
	var key string
	var n int64
	if _, err := pgx.ForEachRow(rows, []any{&key, &n}, func() error { s.Rejected[key] = n; return nil }); err != nil {
		return s, err
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '"+statusLockWait+"'"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM events.events WHERE archived_at IS NULL AND received_at < date_trunc('day', now(), 'UTC')),
			(SELECT min(received_at) FROM events.events WHERE archived_at IS NULL)`).Scan(&s.Unexported, &s.OldestPending)
	})
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "55P03" { // lock_not_available
		s.Warning = joinWarning(s.Warning, "the events table is locked; unexported_rows and oldest_unexported are unknown")
		return s, nil
	}
	// Queries load every unexported event into memory: say so before they start failing.
	if err == nil && s.Unexported != nil {
		s.Warning = joinWarning(s.Warning, exportBacklogWarning(*s.Unexported))
	}
	return s, err
}

// exportBacklogWarning is empty until the unexported events near the most a query can load.
func exportBacklogWarning(n int64) string {
	if n <= archive.MaxHot*8/10 {
		return ""
	}
	return fmt.Sprintf("%d events are not exported yet; queries fail above %d: run `cairn export`", n, archive.MaxHot)
}

func joinWarning(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "; " + b
}

func alert(ctx context.Context, url, message string) error {
	body, err := json.Marshal(map[string]string{"source": "cairn", "message": message})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		return fmt.Errorf("alert webhook: %s", res.Status)
	}
	return nil
}

// maintainLoop runs maintenance and raises alerts every hour.
func maintainLoop(ctx context.Context, a *archive.Archive, cfg config.Config, js jetstream.JetStream, self *telemetry, log *slog.Logger) {
	tick := time.NewTicker(maintenanceEvery)
	defer tick.Stop()
	store := &catalog.Store{Pool: a.Pool}
	for {
		var problems []string
		// Finishes indexes a crash or a failed build left unbuilt.
		if err := store.BuildIndexes(ctx); err != nil && ctx.Err() == nil {
			log.Error("attribute indexes", "error", err)
			problems = append(problems, "attribute indexes: "+err.Error())
		}
		if a.Store != nil {
			if err := Maintain(ctx, a, cfg, log); err != nil && ctx.Err() == nil {
				log.Error("maintenance failed", "error", err)
				problems = append(problems, "maintenance failed: "+err.Error())
			}
		}
		s, err := status(ctx, a.Pool, js, a)
		switch {
		case err != nil && ctx.Err() == nil:
			log.Warn("status", "error", err)
		case err == nil:
			if age := time.Duration(s.BacklogAge) * time.Second; age > staleBacklog {
				problems = append(problems, fmt.Sprintf("events waiting %s to be stored", age))
			}
			if a.Store != nil && s.OldestPending != nil && time.Since(*s.OldestPending) > staleExport {
				problems = append(problems, "archive is stale: unexported events since "+s.OldestPending.UTC().Format(time.RFC3339))
			}
			if s.Warning != "" {
				problems = append(problems, s.Warning)
			}
			for _, p := range problems {
				log.Warn("unhealthy", "problem", p)
			}
			if s.DeadLetters > 0 {
				problems = append(problems, fmt.Sprintf("%d dead-lettered events", s.DeadLetters))
			}
			if self != nil {
				if err := self.report(ctx, s); err != nil && ctx.Err() == nil {
					log.Warn("self-telemetry", "error", err)
				}
			}
		}
		if cfg.AlertWebhook != "" && len(problems) > 0 {
			if err := alert(ctx, cfg.AlertWebhook, strings.Join(problems, "; ")); err != nil && ctx.Err() == nil {
				log.Warn("alert not delivered", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
