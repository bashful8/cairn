// Package app wires configuration, adapters and the HTTP server for each command.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/leandrolor/cairn/internal/adapters/httpapi"
	"github.com/leandrolor/cairn/internal/adapters/natsbus"
	"github.com/leandrolor/cairn/internal/adapters/postgres"
	"github.com/leandrolor/cairn/internal/catalog"
	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ingest"
	"github.com/leandrolor/cairn/internal/platform/config"
	"github.com/leandrolor/cairn/internal/platform/migrate"
	"github.com/leandrolor/cairn/internal/worker"
	"github.com/leandrolor/cairn/migrations"
)

const (
	connectTimeout  = 10 * time.Second
	checkTimeout    = 2 * time.Second
	shutdownTimeout = 10 * time.Second
)

// Migrate applies the embedded migrations.
func Migrate(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	pool, err := openPostgres(ctx, cfg.PostgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := migrate.Run(ctx, pool, migrations.FS)
	if err != nil {
		return err
	}
	log.Info("migrations applied", "versions", applied)
	return nil
}

// Serve connects Postgres and NATS and runs the parts selected by mode until ctx is cancelled.
func Serve(ctx context.Context, cfg config.Config, mode string, log *slog.Logger) error {
	pool, err := openPostgres(ctx, cfg.PostgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	nc, err := nats.Connect(cfg.NATSURL, nats.Name("cairn"), nats.MaxReconnects(-1),
		nats.Timeout(connectTimeout))
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(ctx)
	var background sync.WaitGroup
	defer background.Wait()
	defer cancel()

	mux := http.NewServeMux()
	health := httpapi.NewHealthHandler([]httpapi.Checker{
		checker{"postgres", pool.Ping},
		checker{"nats", func(ctx context.Context) error {
			_, err := js.AccountInfo(ctx)
			return err
		}},
	}, checkTimeout)
	mux.Handle("/healthz", health)
	mux.Handle("/readyz", health)

	arch, err := newArchive(cfg, pool)
	if err != nil {
		return err
	}
	defer closeArchive(arch, log)

	runs := func(part string) bool { return mode == part || mode == "all" }
	if runs("admin") {
		store := &catalog.Store{Pool: pool}
		if cfg.Tenancy == "single" {
			if _, err := store.CreateOrg(ctx, "system", "default"); err != nil && !errors.Is(err, domain.ErrConflict) {
				return fmt.Errorf("default organization: %w", err)
			}
		}
		admin := &httpapi.Admin{Store: store, TokenHash: cfg.AdminTokenHash, SingleOrg: cfg.Tenancy == "single", Log: log}
		mux.Handle("/admin/", admin.Handler())
		mux.Handle("GET /status", admin.OnlyAdmin(func(ctx context.Context) (any, error) {
			return status(ctx, pool, js, arch.Store != nil)
		}))
	}
	if runs("api") || runs("worker") {
		bus, err := natsbus.Open(ctx, js, natsbus.Defaults(cfg.StreamMaxBytes))
		if err != nil {
			return err
		}
		if runs("api") {
			cache, err := catalog.NewCache(ctx, pool)
			if err != nil {
				return err
			}
			background.Go(func() { cache.Watch(ctx, log) })
			limits := ingest.Limits{Key: float64(cfg.RateLimitKey), IP: float64(cfg.RateLimitIP)}
			pipeline := ingest.New(cache, bus, cfg.DefaultMinTrust)
			refused := &rejections{}
			pipeline.OnReject = refused.add
			background.Go(func() { refused.run(ctx, pool, log) })
			mux.Handle("/v1/events", ingest.Handler(pipeline, limits, log))
		}
		if runs("worker") {
			consumer, err := bus.Consumer(ctx)
			if err != nil {
				return err
			}
			w := &worker.Worker{Consumer: consumer, Sink: postgres.NewSink(pool), Log: log}
			background.Go(func() { w.Run(ctx) })
			// Self-telemetry lives in the default organization, which only single tenancy has.
			var self *telemetry
			if cfg.Tenancy != "multi" && !cfg.NoSelfTelemetry {
				if self, err = newTelemetry(ctx, pool, bus); err != nil {
					return fmt.Errorf("self-telemetry: %w", err)
				}
			}
			background.Go(func() { maintainLoop(ctx, arch, cfg, js, self, log) })
		}
	}

	log.Info("serving", "mode", mode, "addr", ln.Addr().String())
	return serveHTTP(ctx, ln, mux, log)
}

type checker struct {
	name  string
	check func(context.Context) error
}

func (c checker) Name() string                    { return c.name }
func (c checker) Check(ctx context.Context) error { return c.check(ctx) }

func openPostgres(ctx context.Context, url string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: %w", err)
	}
	return pool, nil
}

// serveHTTP serves on ln until ctx is cancelled, then drains in-flight requests.
func serveHTTP(ctx context.Context, ln net.Listener, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(ln) }()

	select {
	case err := <-failed:
		return fmt.Errorf("http: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-failed; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http: %w", err)
	}
	return nil
}
