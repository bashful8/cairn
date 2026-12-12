package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Attribute indexes are declared on the partitioned events table as invalid indexes (CREATE INDEX ... ON
// ONLY reads nothing and blocks no writes). Postgres cannot build an index on a partitioned table
// concurrently, so BuildIndexes builds each partition's index with CREATE INDEX CONCURRENTLY and attaches
// it; the parent turns valid when its last partition is attached. Partitions the sink creates later get
// their index with the partition. Anything left half done (a crash, a cancelled build) is found by its
// state in the catalog, so running BuildIndexes again always finishes the job.

// indexLock serialises builders across processes (api, worker and admin may all run one).
const indexLock = 7_384_203

var (
	buildMu  sync.Mutex
	building bool // a builder runs in this process
	again    bool // a change arrived while it ran
)

// kickIndexes builds pending indexes in the background, once at a time per process. Failures are not
// lost: the hourly maintenance runs BuildIndexes again and status counts what is still unbuilt.
func (s *Store) kickIndexes(ctx context.Context) {
	buildMu.Lock()
	if building {
		again = true
		buildMu.Unlock()
		return
	}
	building = true
	buildMu.Unlock()
	ctx = context.WithoutCancel(ctx)
	go func() {
		for {
			_ = s.BuildIndexes(ctx)
			buildMu.Lock()
			if !again {
				building = false
				buildMu.Unlock()
				return
			}
			again = false
			buildMu.Unlock()
		}
	}()
}

type pendingIndex struct{ Name, Def string }

// PendingIndexes counts the attribute indexes that are declared but not fully built.
func PendingIndexes(ctx context.Context, pool *pgxpool.Pool) (n int, err error) {
	err = pool.QueryRow(ctx, `SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
		WHERE i.indrelid='events.events'::regclass AND NOT i.indisvalid AND starts_with(c.relname,'attr_')`).Scan(&n)
	return n, err
}

// BuildIndexes builds every declared attribute index, partition by partition, without blocking writes.
// It returns at once if another process is building.
func (s *Store) BuildIndexes(ctx context.Context) error {
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var got bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", indexLock).Scan(&got); err != nil || !got {
		return err
	}
	defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", indexLock) }()

	rows, err := conn.Query(ctx, `SELECT c.relname, pg_get_indexdef(i.indexrelid) FROM pg_index i
		JOIN pg_class c ON c.oid=i.indexrelid
		WHERE i.indrelid='events.events'::regclass AND NOT i.indisvalid AND starts_with(c.relname,'attr_')
		ORDER BY c.relname`)
	if err != nil {
		return err
	}
	pending, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pendingIndex])
	if err != nil {
		return err
	}
	var errs []error
	for _, p := range pending {
		if err := buildIndex(ctx, conn.Conn(), p); err != nil {
			errs = append(errs, fmt.Errorf("index %s: %w", p.Name, err))
		}
	}
	return errors.Join(errs...)
}

// buildIndex builds the parent index p on every partition that has none attached.
func buildIndex(ctx context.Context, conn *pgx.Conn, p pendingIndex) error {
	rows, err := conn.Query(ctx, `SELECT c.relname FROM pg_inherits h JOIN pg_class c ON c.oid=h.inhrelid
		WHERE h.inhparent='events.events'::regclass
		AND NOT EXISTS (SELECT 1 FROM pg_inherits ih JOIN pg_index ix ON ix.indexrelid=ih.inhrelid
			WHERE ih.inhparent=('events.'||quote_ident($1))::regclass AND ix.indrelid=c.oid)
		ORDER BY c.relname`, p.Name)
	if err != nil {
		return err
	}
	parts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	parent := "events." + pgx.Identifier{p.Name}.Sanitize()
	for _, part := range parts {
		sum := sha256.Sum256([]byte(p.Name + "/" + part))
		child := "attrp_" + hex.EncodeToString(sum[:10])
		qualified := "events." + pgx.Identifier{child}.Sanitize()

		// A previous attempt may have left the child: keep it if it is whole, otherwise start over.
		var valid *bool
		err := conn.QueryRow(ctx, `SELECT ix.indisvalid FROM pg_class c JOIN pg_index ix ON ix.indexrelid=c.oid
			WHERE c.oid=to_regclass($1)`, qualified).Scan(&valid)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if valid != nil && !*valid {
			if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+qualified); err != nil {
				return err
			}
			valid = nil
		}
		if valid == nil {
			def, ok := strings.CutPrefix(p.Def, "CREATE INDEX "+pgx.Identifier{p.Name}.Sanitize()+" ON ONLY events.events ")
			if !ok {
				def, ok = strings.CutPrefix(p.Def, "CREATE INDEX "+p.Name+" ON ONLY events.events ")
			}
			if !ok {
				return fmt.Errorf("unexpected definition %q", p.Def)
			}
			create := "CREATE INDEX CONCURRENTLY " + pgx.Identifier{child}.Sanitize() +
				" ON events." + pgx.Identifier{part}.Sanitize() + " " + def
			if _, err := conn.Exec(ctx, create); err != nil {
				return fmt.Errorf("partition %s: %w", part, err)
			}
		}
		if _, err := conn.Exec(ctx, "ALTER INDEX "+parent+" ATTACH PARTITION "+qualified); err != nil {
			return fmt.Errorf("partition %s: %w", part, err)
		}
	}
	return nil
}
