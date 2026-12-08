//go:build integration

// Package testenv connects integration tests to the shared test stack.
package testenv

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const setupTimeout = 5 * time.Minute

var (
	dbOnce sync.Once
	dbURL  string
	dbErr  error
	// dbOwner stays open until the process exits: its advisory lock stops parallel
	// package test binaries (go test -p) from dropping the database under each other.
	dbOwner *pgx.Conn
)

// Postgres returns a pool to the database named by CAIRN_TEST_DB on CAIRN_TEST_PG_URL.
// The database is created on first use in the process (drop + create), then reused. Skips the test if
// CAIRN_TEST_PG_URL is unset. Pool closed via t.Cleanup.
func Postgres(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := PostgresURL(t)
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("testenv: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// PostgresURL is like Postgres but returns the connection string of the test database.
func PostgresURL(t testing.TB) string {
	t.Helper()
	base := os.Getenv("CAIRN_TEST_PG_URL")
	if base == "" {
		t.Skip("CAIRN_TEST_PG_URL unset")
	}
	dbOnce.Do(func() { dbURL, dbErr = createDatabase(base, os.Getenv("CAIRN_TEST_DB")) })
	if dbErr != nil {
		t.Fatalf("testenv: %v", dbErr)
	}
	return dbURL
}

func createDatabase(base, name string) (string, error) {
	cfg, err := pgx.ParseConfig(base)
	if err != nil {
		return "", err
	}
	if name == "" || name == cfg.Database {
		return "", fmt.Errorf("CAIRN_TEST_DB must be set and differ from %q", cfg.Database)
	}
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	if dbOwner, err = pgx.ConnectConfig(ctx, cfg); err != nil {
		return "", err
	}
	if _, err := dbOwner.Exec(ctx, "SELECT pg_advisory_lock(hashtext($1))", name); err != nil {
		return "", fmt.Errorf("lock %s: %w", name, err)
	}
	id := pgx.Identifier{name}.Sanitize()
	for _, q := range []string{"DROP DATABASE IF EXISTS " + id + " WITH (FORCE)", "CREATE DATABASE " + id} {
		if _, err := dbOwner.Exec(ctx, q); err != nil {
			return "", err
		}
	}
	return withDatabase(base, name)
}

func withDatabase(base, name string) (string, error) {
	u, err := url.Parse(base)
	if err != nil || u.Scheme == "" {
		return "", fmt.Errorf("CAIRN_TEST_PG_URL must be a postgres:// URL")
	}
	u.Path, u.RawPath = "/"+name, ""
	return u.String(), nil
}

// NATS returns a JetStream handle on CAIRN_TEST_NATS_URL. Skips if unset. Connection closed via t.Cleanup.
func NATS(t testing.TB) jetstream.JetStream {
	t.Helper()
	url := os.Getenv("CAIRN_TEST_NATS_URL")
	if url == "" {
		t.Skip("CAIRN_TEST_NATS_URL unset")
	}
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("testenv: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("testenv: %v", err)
	}
	return js
}

var unsafeChars = regexp.MustCompile(`[^A-Za-z0-9_]`)

// Name prefixes a stream/consumer name with CAIRN_TEST_STREAM_PREFIX and the test name, sanitised to [A-Za-z0-9_].
func Name(t testing.TB, base string) string {
	return unsafeChars.ReplaceAllString(os.Getenv("CAIRN_TEST_STREAM_PREFIX")+"_"+t.Name()+"_"+base, "_")
}
