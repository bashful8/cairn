// Package config loads and validates cairn's environment configuration.
package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Config is the validated runtime configuration.
type Config struct {
	HTTPAddr          string        // CAIRN_HTTP_ADDR, default ":8080"
	PostgresURL       string        // CAIRN_PG_URL, required
	NATSURL           string        // CAIRN_NATS_URL, required
	Tenancy           string        // CAIRN_TENANCY: "single" (default) | "multi"
	LogLevel          string        // CAIRN_LOG_LEVEL: debug|info (default)|warn|error
	HotWindow         time.Duration // HOT_WINDOW, default 90d; minimum 7d
	ArchiveTarget     string        // ARCHIVE_TARGET: "" | file://... | s3://...
	ArchiveRetention  time.Duration // ARCHIVE_RETENTION, default 0 = keep forever; if set, ≥ HotWindow
	ArchiveAllowLocal bool          // CAIRN_ARCHIVE_ALLOW_LOCAL, default false
	ArchiveDelta      bool          // CAIRN_ARCHIVE_DELTA, default false: keep a Delta log so Spark reads the archive as a table
	DefaultMinTrust   string        // CAIRN_DEFAULT_MIN_TRUST: public (default)|delegated|signed
	AdminTokenHash    string        // CAIRN_ADMIN_TOKEN_HASH: sha256 hex of the admin token; empty disables it
	StreamMaxBytes    int64         // CAIRN_STREAM_MAX_BYTES, default 1 GiB; a full stream returns 503
	RateLimitKey      int           // CAIRN_RATE_KEY: events/s per ingest key, default 5000; 0 disables
	RateLimitIP       int           // CAIRN_RATE_IP: events/s per IP on public keys, default 100; 0 disables
	NoSelfTelemetry   bool          // CAIRN_SELF_TELEMETRY=false turns off events about cairn itself
	AlertWebhook      string        // CAIRN_ALERT_WEBHOOK: URL that receives a JSON alert; empty disables
}

const (
	day              = 24 * time.Hour
	year             = 365 * day
	defaultHotWindow = 90 * day
	minHotWindow     = 7 * day
)

// Load reads configuration through getenv (os.Getenv in production) and validates it.
// All validation problems are reported together in one error, one per line, naming the variable.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	fail := func(name, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+format, append([]any{name}, args...)...))
	}
	str := func(name, def string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return def
	}
	required := func(name string) string {
		v := getenv(name)
		if v == "" {
			fail(name, "is required")
		}
		return v
	}
	oneOf := func(name, def string, allowed ...string) string {
		v := str(name, def)
		if !slices.Contains(allowed, v) {
			fail(name, "invalid value %q (want %s)", v, strings.Join(allowed, "|"))
		}
		return v
	}
	duration := func(name string, def time.Duration) (time.Duration, bool) {
		v := getenv(name)
		if v == "" {
			return def, true
		}
		d, err := ParseDuration(v)
		if err != nil {
			fail(name, "%v", err)
			return def, false
		}
		return d, true
	}

	c := Config{
		HTTPAddr:        str("CAIRN_HTTP_ADDR", ":8080"),
		PostgresURL:     required("CAIRN_PG_URL"),
		NATSURL:         required("CAIRN_NATS_URL"),
		Tenancy:         oneOf("CAIRN_TENANCY", "single", "single", "multi"),
		LogLevel:        oneOf("CAIRN_LOG_LEVEL", "info", "debug", "info", "warn", "error"),
		ArchiveTarget:   getenv("ARCHIVE_TARGET"),
		DefaultMinTrust: oneOf("CAIRN_DEFAULT_MIN_TRUST", "public", "public", "delegated", "signed"),
	}

	hot, hotOK := duration("HOT_WINDOW", defaultHotWindow)
	c.HotWindow = hot
	if hotOK && hot < minHotWindow {
		fail("HOT_WINDOW", "must be at least 7d")
	}

	ret, retOK := duration("ARCHIVE_RETENTION", 0)
	c.ArchiveRetention = ret
	switch {
	case !retOK:
	case ret < 0:
		fail("ARCHIVE_RETENTION", "must not be negative")
	case ret > 0 && hotOK && ret < hot:
		fail("ARCHIVE_RETENTION", "must be at least HOT_WINDOW")
	}

	if t := c.ArchiveTarget; t != "" {
		rest, found := strings.CutPrefix(t, "file://")
		if !found {
			rest, found = strings.CutPrefix(t, "s3://")
		}
		// The value is not echoed: a target URL may carry credentials.
		if !found || rest == "" {
			fail("ARCHIVE_TARGET", "must be file://... or s3://...")
		}
	}

	if v := getenv("CAIRN_ARCHIVE_ALLOW_LOCAL"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			fail("CAIRN_ARCHIVE_ALLOW_LOCAL", "invalid boolean %q", v)
		}
		c.ArchiveAllowLocal = b
	}

	if v := getenv("CAIRN_ARCHIVE_DELTA"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			fail("CAIRN_ARCHIVE_DELTA", "invalid boolean %q", v)
		}
		c.ArchiveDelta = b
	}

	number := func(name string, def, min int64) int64 {
		v := getenv(name)
		if v == "" {
			return def
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < min {
			fail(name, "must be an integer of at least %d", min)
		}
		return n
	}
	c.AlertWebhook = getenv("CAIRN_ALERT_WEBHOOK")
	if v := getenv("CAIRN_SELF_TELEMETRY"); v != "" {
		on, err := strconv.ParseBool(v)
		if err != nil {
			fail("CAIRN_SELF_TELEMETRY", "invalid boolean %q", v)
		}
		c.NoSelfTelemetry = !on
	}
	c.StreamMaxBytes = number("CAIRN_STREAM_MAX_BYTES", 1<<30, 1<<20)
	c.RateLimitKey = int(number("CAIRN_RATE_KEY", 5000, 0))
	c.RateLimitIP = int(number("CAIRN_RATE_IP", 100, 0))
	if c.AdminTokenHash = getenv("CAIRN_ADMIN_TOKEN_HASH"); c.AdminTokenHash != "" {
		if b, err := hex.DecodeString(c.AdminTokenHash); err != nil || len(b) != 32 {
			fail("CAIRN_ADMIN_TOKEN_HASH", "must be a sha256 hex digest")
		}
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return c, nil
}

// ParseDuration accepts Go durations plus day ("90d") and year ("5y" = 5*365d) suffixes.
func ParseDuration(s string) (time.Duration, error) {
	var unit time.Duration
	switch {
	case strings.HasSuffix(s, "d"):
		unit = day
	case strings.HasSuffix(s, "y"):
		unit = year
	default:
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q", s)
		}
		return d, nil
	}
	n, err := strconv.ParseInt(s[:len(s)-1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	limit := math.MaxInt64 / int64(unit)
	if n > limit || n < -limit {
		return 0, fmt.Errorf("duration %q out of range", s)
	}
	return time.Duration(n) * unit, nil
}
