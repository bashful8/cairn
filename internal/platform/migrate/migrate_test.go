package migrate

import (
	"errors"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestLoadOrdersAndChecksums(t *testing.T) {
	got, err := load(fstest.MapFS{
		"0002_b.sql": {Data: []byte("b")},
		"0001_a.sql": {Data: []byte("a")},
		"embed.go":   {Data: []byte("x")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].version != "0001_a" || got[1].version != "0002_b" {
		t.Fatalf("got %+v", got)
	}
	// sha256("a")
	if got[0].checksum != "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb" {
		t.Fatalf("checksum %s", got[0].checksum)
	}
}

func TestLoadRejectsBadName(t *testing.T) {
	if _, err := load(fstest.MapFS{"init.sql": {}}); err == nil {
		t.Fatal("want error")
	}
}

func TestIsDuplicate(t *testing.T) {
	if !isDuplicate(&pgconn.PgError{Code: "23505"}) {
		t.Error("unique violation is a duplicate")
	}
	if isDuplicate(nil) || isDuplicate(errors.New("x")) || isDuplicate(&pgconn.PgError{Code: "42601"}) {
		t.Error("false positive")
	}
}
