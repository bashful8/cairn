# Contracts — platform (M0)

Frozen signatures. Implementations live at the given paths; tasks code against these, not against each other.

## CLI — `internal/platform/cli`
```go
// Command is the parsed command line.
type Command struct {
    Name string   // "serve" | "migrate" | "version"
    Mode string   // serve only: "api" | "worker" | "admin" | "all" (default "all")
}
// Parse parses os.Args[1:]. Unknown command, unknown flag or invalid mode → error. No args → error with usage.
func Parse(args []string) (Command, error)
// Usage returns the help text (lists commands and modes).
func Usage() string
```
`cmd/cairn/main.go`: `cairn version` prints `cairn <version> (<commit>)` using `-ldflags` vars `main.version`, `main.commit` (defaults `dev`, `none`).

## Config — `internal/platform/config`
```go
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
}
// Load reads configuration through getenv (os.Getenv in production) and validates it.
// All validation problems are reported together in one error, one per line, naming the variable.
func Load(getenv func(string) string) (Config, error)
// ParseDuration accepts Go durations plus day ("90d") and year ("5y" = 5*365d) suffixes.
func ParseDuration(s string) (time.Duration, error)
```

## Test environment — `internal/platform/testenv` (build tag `integration`)
```go
// Postgres returns a pool to the database named by CAIRN_TEST_DB on CAIRN_TEST_PG_URL.
// The database is created on first use in the process (drop + create), then reused. Skips the test if
// CAIRN_TEST_PG_URL is unset. Pool closed via t.Cleanup.
func Postgres(t testing.TB) *pgxpool.Pool
// NATS returns a JetStream handle on CAIRN_TEST_NATS_URL. Skips if unset. Connection closed via t.Cleanup.
func NATS(t testing.TB) jetstream.JetStream
// Name prefixes a stream/consumer name with CAIRN_TEST_STREAM_PREFIX and the test name, sanitised to [A-Za-z0-9_].
func Name(t testing.TB, base string) string
```

## Migrations — `internal/platform/migrate`, files in `migrations/`
```go
// package migrations (migrations/embed.go):  //go:embed *.sql  var FS embed.FS

// Run applies pending migrations from fsys in lexical order (NNNN_name.sql), each in its own transaction,
// under pg_advisory_lock(7_384_201). Applied migrations are recorded in ops.schema_migrations
// (version text PK, checksum text = sha256 hex, applied_at timestamptz). Returns versions applied.
// A recorded migration whose checksum differs → ErrChecksumMismatch (wrapped, names the version).
func Run(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]string, error)
var ErrChecksumMismatch = errors.New("migration checksum mismatch")
```
`migrations/0001_init.sql`: `CREATE SCHEMA IF NOT EXISTS catalog, events, views, ops;` (ops.schema_migrations is created by `Run` itself before taking the lock).

## Health — `internal/adapters/httpapi`
```go
type Checker interface {
    Name() string
    Check(ctx context.Context) error
}
// NewHealthHandler serves GET /healthz → 200 {"status":"ok"} and GET /readyz → runs all checkers in parallel,
// each with timeout; 200 {"status":"ok","checks":{"postgres":"ok"}} or 503 {"status":"failing","checks":{"nats":"<error>"}}.
func NewHealthHandler(checkers []Checker, timeout time.Duration) http.Handler
```
`cairn serve`: loads config, connects Postgres + NATS, serves health on `HTTPAddr`, graceful shutdown on SIGINT/SIGTERM (10 s).
