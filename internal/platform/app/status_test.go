package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bashful8/cairn/internal/adapters/duck"
	"github.com/bashful8/cairn/internal/archive"
	"github.com/bashful8/cairn/internal/platform/config"
)

func TestExportBacklogWarning(t *testing.T) {
	if got := exportBacklogWarning(archive.MaxHot * 8 / 10); got != "" {
		t.Errorf("at the threshold: %q", got)
	}
	if got := exportBacklogWarning(archive.MaxHot*8/10 + 1); !strings.Contains(got, "cairn export") || !strings.Contains(got, "1000000") {
		t.Errorf("above it: %q", got)
	}
}

func TestJoinWarning(t *testing.T) {
	for _, c := range []struct{ a, b, want string }{{"", "", ""}, {"a", "", "a"}, {"", "b", "b"}, {"a", "b", "a; b"}} {
		if got := joinWarning(c.a, c.b); got != c.want {
			t.Errorf("joinWarning(%q, %q) = %q, want %q", c.a, c.b, got, c.want)
		}
	}
}

func TestNewArchiveTargets(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	cases := []struct {
		name, target string
		allowLocal   bool
		wantStore    bool
		wantErr      string
	}{
		{"none", "", false, false, ""},
		{"local without consent", "file:///var/lib/cairn", false, false, "CAIRN_ARCHIVE_ALLOW_LOCAL"},
		{"local with consent", "file://" + t.TempDir(), true, true, ""},
		{"s3", "s3://bucket/prefix", false, true, ""},
		{"s3 without a bucket", "s3://", false, false, "bucket"},
	}
	t.Run("s3 without credentials", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		if _, err := newArchive(config.Config{ArchiveTarget: "s3://bucket"}, nil); err == nil {
			t.Fatal("an s3 archive without credentials was accepted")
		}
	})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a, err := newArchive(config.Config{ArchiveTarget: c.target, ArchiveAllowLocal: c.allowLocal, ArchiveDelta: true}, nil)
			if !duck.Available && c.target != "" { // a build without DuckDB cannot write an archive at all
				if err == nil || !strings.Contains(err.Error(), "noduckdb") && c.wantErr == "" {
					t.Fatalf("got %v", err)
				}
				return
			}
			switch {
			case c.wantErr != "":
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("got %v, want an error about %q", err, c.wantErr)
				}
			case err != nil:
				t.Fatal(err)
			case (a.Store != nil) != c.wantStore || !a.Delta:
				t.Fatalf("store=%v delta=%v", a.Store != nil, a.Delta)
			}
			if err == nil {
				closeArchive(a, quiet)
			}
		})
	}
}

func TestAlertPostsTheMessage(t *testing.T) {
	var got map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
	}))
	defer srv.Close()
	if err := alert(context.Background(), srv.URL, "archive is stale"); err != nil {
		t.Fatal(err)
	}
	if got["source"] != "cairn" || got["message"] != "archive is stale" {
		t.Fatalf("got %v", got)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	defer failing.Close()
	if err := alert(context.Background(), failing.URL, "x"); err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("a webhook that refuses: %v", err)
	}
	if err := alert(context.Background(), "http://127.0.0.1:1/", "x"); err == nil {
		t.Fatal("an unreachable webhook was reported delivered")
	}
}
