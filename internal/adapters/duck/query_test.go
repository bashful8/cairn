//go:build !noduckdb

package duck

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/leandrolor/cairn/internal/domain"
)

// Verifies: R-QRY-01, R-ARC-01 — a query can read, and nothing it says can change the archive.
func TestQueryCannotWrite(t *testing.T) {
	dir := t.TempDir() + string(filepath.Separator)
	part := dir + "part.parquet"
	if err := os.WriteFile(part, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"COPY (SELECT 1) TO '" + part + "' (FORMAT CSV)",
		"SELECT 1; COPY (SELECT 1) TO '" + part + "' (FORMAT CSV)",
		"COPY (SELECT 1) TO '" + part + "' (FORMAT CSV); SELECT 1",
		"ATTACH '" + dir + "new.db'",
		"EXPORT DATABASE '" + dir + "out'",
		"CREATE TABLE t (x INT)",
		"SELECT 1; SELECT 2",
		"SELEC 1",
		"",
	} {
		if _, err := Query(ctx, Source{Dir: dir}, q, 10); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("%q: %v", q, err)
		}
	}
	if b, err := os.ReadFile(part); err != nil || string(b) != "precious" {
		t.Fatalf("archive changed: %q %v", b, err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 1 {
		t.Fatalf("files: %v %v", left, err)
	}
	for _, q := range []string{
		"SELECT 'it''s; fine' AS x;",
		"WITH a AS (SELECT event_code, payload->>'total' AS t FROM all_events) SELECT event_code, count(*) FROM a GROUP BY ALL",
		"SELECT * FROM all_events QUALIFY row_number() OVER (ORDER BY occurred_at) <= 5 -- newest",
	} {
		if _, err := Query(ctx, Source{Dir: dir}, q, 10); err != nil {
			t.Errorf("%q: %v", q, err)
		}
	}
}
