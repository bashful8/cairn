package config

import (
	"strings"
	"testing"
	"time"
)

func env(kv map[string]string) func(string) string {
	return func(k string) string { return kv[k] }
}

func TestLoadDefaults(t *testing.T) {
	got, err := Load(env(map[string]string{"CAIRN_PG_URL": "pg", "CAIRN_NATS_URL": "nats"}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		HTTPAddr: ":8080", PostgresURL: "pg", NATSURL: "nats", Tenancy: "single",
		LogLevel: "info", HotWindow: 90 * day, DefaultMinTrust: "public",
		StreamMaxBytes: 1 << 30, RateLimitKey: 5000, RateLimitIP: 100,
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestLoadOverrides(t *testing.T) {
	got, err := Load(env(map[string]string{
		"CAIRN_HTTP_ADDR": ":9", "CAIRN_PG_URL": "pg", "CAIRN_NATS_URL": "nats",
		"CAIRN_TENANCY": "multi", "CAIRN_LOG_LEVEL": "debug", "HOT_WINDOW": "7d",
		"ARCHIVE_TARGET": "s3://bucket", "ARCHIVE_RETENTION": "5y",
		"CAIRN_ARCHIVE_ALLOW_LOCAL": "true", "CAIRN_DEFAULT_MIN_TRUST": "signed", "CAIRN_ARCHIVE_DELTA": "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		HTTPAddr: ":9", PostgresURL: "pg", NATSURL: "nats", Tenancy: "multi", LogLevel: "debug",
		HotWindow: 7 * day, ArchiveTarget: "s3://bucket", ArchiveRetention: 5 * year,
		ArchiveAllowLocal: true, ArchiveDelta: true, DefaultMinTrust: "signed",
		StreamMaxBytes: 1 << 30, RateLimitKey: 5000, RateLimitIP: 100,
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestLoadReportsAllProblems(t *testing.T) {
	_, err := Load(env(map[string]string{
		"CAIRN_TENANCY": "x", "CAIRN_LOG_LEVEL": "x", "HOT_WINDOW": "6d",
		"ARCHIVE_TARGET": "http://x", "ARCHIVE_RETENTION": "-1d",
		"CAIRN_ARCHIVE_ALLOW_LOCAL": "x", "CAIRN_DEFAULT_MIN_TRUST": "x", "CAIRN_ARCHIVE_DELTA": "x",
	}))
	if err == nil {
		t.Fatal("want error")
	}
	names := []string{
		"CAIRN_PG_URL", "CAIRN_NATS_URL", "CAIRN_TENANCY", "CAIRN_LOG_LEVEL",
		"CAIRN_DEFAULT_MIN_TRUST", "HOT_WINDOW", "ARCHIVE_RETENTION", "ARCHIVE_TARGET",
		"CAIRN_ARCHIVE_ALLOW_LOCAL", "CAIRN_ARCHIVE_DELTA",
	}
	lines := strings.Split(err.Error(), "\n")
	if len(lines) != len(names) {
		t.Fatalf("got %d lines, want %d:\n%v", len(lines), len(names), err)
	}
	for i, n := range names {
		if !strings.HasPrefix(lines[i], n+":") {
			t.Errorf("line %d = %q, want %s", i, lines[i], n)
		}
	}
}

func TestRetentionShorterThanHotWindow(t *testing.T) {
	_, err := Load(env(map[string]string{
		"CAIRN_PG_URL": "pg", "CAIRN_NATS_URL": "nats", "ARCHIVE_RETENTION": "30d",
	}))
	if err == nil || !strings.Contains(err.Error(), "ARCHIVE_RETENTION") {
		t.Fatalf("got %v", err)
	}
}

func TestParseDuration(t *testing.T) {
	ok := map[string]time.Duration{"90d": 90 * day, "5y": 5 * year, "36h": 36 * time.Hour, "0": 0}
	for in, want := range ok {
		if got, err := ParseDuration(in); err != nil || got != want {
			t.Errorf("ParseDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "d", "1.5d", "5w", "999999999y"} {
		if _, err := ParseDuration(in); err == nil {
			t.Errorf("ParseDuration(%q): want error", in)
		}
	}
}
