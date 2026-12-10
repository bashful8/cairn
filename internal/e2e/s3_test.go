//go:build integration && !noduckdb

package e2e

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/bashful8/cairn/internal/adapters/s3store"
)

// Verifies: R-ARC-02, R-QRY-01, R-PRV-01 on an s3:// archive
func TestArchiveOnS3(t *testing.T) {
	endpoint := os.Getenv("CAIRN_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("CAIRN_TEST_S3_ENDPOINT unset")
	}
	_, a := seed(t)
	ctx := context.Background()
	store, err := s3store.New(s3store.Config{
		Endpoint: endpoint, Bucket: "cairn-test", Prefix: uuid.NewString(), AccessKey: "cairn", SecretKey: "cairn-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	createBucket(t, endpoint)
	a.Store = store

	before := snapshot(t, a, false)
	a.Now = tomorrow
	if n, err := a.Export(ctx); err != nil || n != 3 {
		t.Fatalf("export: %d %v", n, err)
	}
	if _, _, err := a.Prune(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a, false); got != before {
		t.Fatalf("from s3:\n%s\n%s", before, got)
	}
	var out strings.Builder
	if n, err := a.SubjectExport(ctx, "default", "u1", io.Writer(&out)); err != nil || n != 2 {
		t.Fatalf("subject export: %d %v", n, err)
	}
	if _, err := a.SubjectPurge(ctx, "default", "u1"); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a, false); strings.Contains(got, "u1") || !strings.Contains(got, "u2") {
		t.Fatalf("after purge: %s", got)
	}
}

// createBucket creates the test bucket through the store's own signing; an existing one is fine.
func createBucket(t *testing.T, endpoint string) {
	t.Helper()
	s, err := s3store.New(s3store.Config{Endpoint: endpoint, Bucket: "cairn-test", AccessKey: "cairn", SecretKey: "cairn-secret"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CreateBucket(context.Background()); err != nil && !strings.Contains(err.Error(), http.StatusText(http.StatusConflict)) {
		t.Fatal(err)
	}
}

// Verifies: R-ARC-04 on an s3:// archive
func TestDeltaTableOnS3(t *testing.T) {
	endpoint := os.Getenv("CAIRN_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("CAIRN_TEST_S3_ENDPOINT unset")
	}
	_, a := seed(t)
	ctx := context.Background()
	store, err := s3store.New(s3store.Config{
		Endpoint: endpoint, Bucket: "cairn-test", Prefix: uuid.NewString(), AccessKey: "cairn", SecretKey: "cairn-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	createBucket(t, endpoint)
	a.Store, a.Delta = store, true

	a.Now = tomorrow
	if n, err := a.Export(ctx); err != nil || n != 3 {
		t.Fatalf("export: %d %v", n, err)
	}
	if st := sameAsManifests(t, a); st.Version != 0 || len(st.Files) != 1 {
		t.Fatalf("after export: %+v", st)
	}
	if changed, err := a.SyncDelta(ctx, ""); err != nil || changed != 0 {
		t.Fatalf("delta-sync of a table that is up to date: %d %v", changed, err)
	}
	if _, err := a.SubjectPurge(ctx, "default", "u1"); err != nil {
		t.Fatal(err)
	}
	if st := sameAsManifests(t, a); st.Version != 1 || len(st.Files) != 1 {
		t.Fatalf("after purge: %+v", st)
	}
	if got := snapshot(t, a, false); strings.Contains(got, "u1") || !strings.Contains(got, "u2") {
		t.Fatalf("after purge: %s", got)
	}
}
