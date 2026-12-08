//go:build integration

package s3store

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Verifies: R-ARC-01, R-PRV-01 (against MinIO, with bucket versioning on)
func TestRoundTripAndVersionedDelete(t *testing.T) {
	endpoint := os.Getenv("CAIRN_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("CAIRN_TEST_S3_ENDPOINT unset")
	}
	s, err := New(Config{Endpoint: endpoint, Bucket: "cairn-test", Prefix: "pre", AccessKey: "cairn", SecretKey: "cairn-secret"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	// Create the bucket (it may exist) and turn versioning on.
	if res, err := s.do(ctx, http.MethodPut, "", nil, nil, 0, emptyHash); err == nil {
		res.Body.Close()
	} else if !strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") {
		t.Fatal(err)
	}
	body := `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
	res, err := s.do(ctx, http.MethodPut, "", url.Values{"versioning": {""}}, strings.NewReader(body), int64(len(body)), "UNSIGNED-PAYLOAD")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	const object = "archive/org=a b/part-1.json"
	local := filepath.Join(t.TempDir(), "f")
	for _, content := range []string{"one", "two"} {
		if err := os.WriteFile(local, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := s.Put(ctx, object, local); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Local(ctx, object)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(got); err != nil || string(b) != "two" {
		t.Fatal(string(b), err)
	}
	if list, err := s.List(ctx, "archive/org=a b/"); err != nil || !slices.Equal(list, []string{object}) {
		t.Fatal(list, err)
	}
	if err := s.Delete(ctx, object); err != nil {
		t.Fatal(err)
	}
	var left struct {
		Versions []version `xml:"Version"`
		Markers  []version `xml:"DeleteMarker"`
	}
	if err := s.list(ctx, url.Values{"versions": {""}, "prefix": {"pre/"}}, &left); err != nil {
		t.Fatal(err)
	}
	if len(left.Versions)+len(left.Markers) != 0 {
		t.Fatalf("versions remain: %+v", left)
	}
}
