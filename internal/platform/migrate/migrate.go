// Package migrate is cairn's minimal forward-only migration runner.
package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrChecksumMismatch means an already applied migration file was edited.
var ErrChecksumMismatch = errors.New("migration checksum mismatch")

const lockKey = 7_384_201

var fileName = regexp.MustCompile(`^\d{4}_\w+\.sql$`)

type migration struct{ version, sql, checksum string }

// Run applies pending migrations from fsys in lexical order (NNNN_name.sql), each in its own transaction,
// under pg_advisory_lock(7_384_201). Applied migrations are recorded in ops.schema_migrations.
// It returns the versions applied (the file name without ".sql"), including those applied before an error.
// A recorded migration whose checksum differs → ErrChecksumMismatch (wrapped, names the version).
func Run(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]string, error) {
	files, err := load(fsys)
	if err != nil {
		return nil, err
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	if err := ensureTable(ctx, conn); err != nil {
		return nil, fmt.Errorf("create ops.schema_migrations: %w", err)
	}

	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		return nil, fmt.Errorf("lock: %w", err)
	}
	defer func() {
		// A connection that cannot unlock must not return to the pool still holding the lock.
		uctx := context.WithoutCancel(ctx)
		if _, err := conn.Exec(uctx, "SELECT pg_advisory_unlock($1)", lockKey); err != nil {
			_ = conn.Conn().Close(uctx)
		}
	}()

	done, err := recorded(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("read ops.schema_migrations: %w", err)
	}
	// Verify every checksum before applying anything.
	for _, m := range files {
		if sum, ok := done[m.version]; ok && sum != m.checksum {
			return nil, fmt.Errorf("%w: %s", ErrChecksumMismatch, m.version)
		}
	}

	var applied []string
	for _, m := range files {
		if _, ok := done[m.version]; ok {
			continue
		}
		if err := apply(ctx, conn, m); err != nil {
			return applied, fmt.Errorf("migration %s: %w", m.version, err)
		}
		applied = append(applied, m.version)
	}
	return applied, nil
}

// load returns the migrations sorted by file name (fs.Glob sorts).
func load(fsys fs.FS) ([]migration, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	out := make([]migration, 0, len(names))
	for _, n := range names {
		if !fileName.MatchString(n) {
			return nil, fmt.Errorf("migration %q: name must be NNNN_name.sql", n)
		}
		b, err := fs.ReadFile(fsys, n)
		if err != nil {
			return nil, fmt.Errorf("migration %q: %w", n, err)
		}
		sum := sha256.Sum256(b)
		out = append(out, migration{strings.TrimSuffix(n, ".sql"), string(b), hex.EncodeToString(sum[:])})
	}
	return out, nil
}

// ensureTable runs before the lock, so concurrent runners on a fresh database can collide:
// IF NOT EXISTS is not atomic in Postgres. The loser retries.
func ensureTable(ctx context.Context, conn *pgxpool.Conn) error {
	const ddl = `CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.schema_migrations (
	version    text PRIMARY KEY,
	checksum   text NOT NULL,
	applied_at timestamptz NOT NULL DEFAULT now()
)`
	var err error
	for range 5 {
		if _, err = conn.Exec(ctx, ddl); !isDuplicate(err) {
			return err
		}
	}
	return err
}

func isDuplicate(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	switch pg.Code {
	case "23505", "42P06", "42P07", "42710": // unique_violation, duplicate schema/table/object
		return true
	}
	return false
}

func recorded(ctx context.Context, conn *pgxpool.Conn) (map[string]string, error) {
	rows, err := conn.Query(ctx, "SELECT version, checksum FROM ops.schema_migrations")
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	var version, checksum string
	_, err = pgx.ForEachRow(rows, []any{&version, &checksum}, func() error {
		out[version] = checksum
		return nil
	})
	return out, err
}

func apply(ctx context.Context, conn *pgxpool.Conn, m migration) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO ops.schema_migrations (version, checksum) VALUES ($1, $2)",
			m.version, m.checksum)
		return err
	})
}
