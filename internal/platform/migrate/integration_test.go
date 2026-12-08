//go:build integration

package migrate

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/leandrolor/cairn/internal/platform/testenv"
	"github.com/leandrolor/cairn/migrations"
)

func fresh(t *testing.T) *pgxpool.Pool {
	pool := testenv.Postgres(t)
	_, err := pool.Exec(context.Background(),
		"DROP SCHEMA IF EXISTS catalog, events, views, ops CASCADE; DROP TABLE IF EXISTS public.t")
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestRunEmbeddedIsIdempotent(t *testing.T) {
	pool, ctx := fresh(t), context.Background()
	got, err := Run(ctx, pool, migrations.FS)
	if err != nil || len(got) == 0 || got[0] != "0001_init" {
		t.Fatalf("first run: %v, %v", got, err)
	}
	if got, err = Run(ctx, pool, migrations.FS); err != nil || len(got) != 0 {
		t.Fatalf("second run: %v, %v", got, err)
	}
	var n int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM pg_namespace
		WHERE nspname IN ('catalog','events','views','ops')`).Scan(&n)
	if err != nil || n != 4 {
		t.Fatalf("schemas: %d, %v", n, err)
	}
}

func TestRunChecksumMismatch(t *testing.T) {
	pool, ctx := fresh(t), context.Background()
	fsys := fstest.MapFS{"0001_a.sql": {Data: []byte("CREATE TABLE public.t (a int)")}}
	if _, err := Run(ctx, pool, fsys); err != nil {
		t.Fatal(err)
	}
	fsys["0001_a.sql"] = &fstest.MapFile{Data: []byte("SELECT 1")}
	_, err := Run(ctx, pool, fsys)
	if !errors.Is(err, ErrChecksumMismatch) || !strings.Contains(err.Error(), "0001_a") {
		t.Fatalf("got %v", err)
	}
}

func TestRunRollsBackFailedMigration(t *testing.T) {
	pool, ctx := fresh(t), context.Background()
	got, err := Run(ctx, pool, fstest.MapFS{
		"0001_ok.sql":  {Data: []byte("SELECT 1")},
		"0002_bad.sql": {Data: []byte("CREATE TABLE public.t (a int); SELECT nope")},
	})
	if err == nil || !strings.Contains(err.Error(), "0002_bad") || len(got) != 1 {
		t.Fatalf("got %v, %v", got, err)
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('public.t') IS NOT NULL").Scan(&exists); err != nil || exists {
		t.Fatalf("table survived rollback: %v %v", exists, err)
	}
}

func TestRunConcurrent(t *testing.T) {
	pool, ctx := fresh(t), context.Background()
	fsys := fstest.MapFS{"0001_a.sql": {Data: []byte("CREATE TABLE public.t (a int)")}}
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for range 4 {
		wg.Go(func() {
			got, err := Run(ctx, pool, fsys)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			total += len(got)
			mu.Unlock()
		})
	}
	wg.Wait()
	if total != 1 {
		t.Fatalf("applied %d times", total)
	}
}
