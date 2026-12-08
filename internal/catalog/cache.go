package catalog

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/leandrolor/cairn/internal/domain"
)

type defKey struct {
	org, app uuid.UUID // app is zero for org-scoped events
	code     string
}

type snapshot struct {
	keys map[string]domain.Key
	defs map[defKey]domain.Definition
}

// Cache is the API's in-memory catalog (ports.CatalogReader).
type Cache struct {
	pool *pgxpool.Pool
	snap atomic.Pointer[snapshot]
}

// refreshEvery bounds staleness if a notification is missed.
const refreshEvery = 30 * time.Second

// NewCache loads the catalog once.
func NewCache(ctx context.Context, pool *pgxpool.Pool) (*Cache, error) {
	c := &Cache{pool: pool}
	return c, c.Load(ctx)
}

// Load replaces the snapshot.
func (c *Cache) Load(ctx context.Context) error {
	s := &snapshot{keys: map[string]domain.Key{}, defs: map[defKey]domain.Definition{}}
	rows, err := c.pool.Query(ctx, `SELECT k.hash, k.id, k.org_id, k.app_id, o.slug, a.slug, k.env, k.kind='public',
			k.signing_secret, k.origins, coalesce(a.min_trust,'')
		FROM catalog.ingest_keys k
		JOIN catalog.organizations o ON o.id=k.org_id
		JOIN catalog.applications a ON a.id=k.app_id
		WHERE k.revoked_at IS NULL`)
	if err != nil {
		return fmt.Errorf("load keys: %w", err)
	}
	var hash string
	var k domain.Key
	if _, err := pgx.ForEachRow(rows, []any{&hash, &k.ID, &k.OrgID, &k.AppID, &k.Org, &k.App, &k.Env, &k.Public,
		&k.SigningSecret, &k.Origins, &k.AppMinTrust}, func() error {
		s.keys[hash] = k
		k.Origins = nil
		return nil
	}); err != nil {
		return fmt.Errorf("load keys: %w", err)
	}

	rows, err = c.pool.Query(ctx, `SELECT d.org_id, coalesce(d.app_id, '00000000-0000-0000-0000-000000000000'),
			d.code, d.status, d.public, coalesce(d.min_trust,''), s.version, s.schema
		FROM catalog.event_definitions d JOIN catalog.event_schemas s ON s.definition_id=d.id`)
	if err != nil {
		return fmt.Errorf("load definitions: %w", err)
	}
	var key defKey
	var d domain.Definition
	var version int
	var schema []byte
	if _, err := pgx.ForEachRow(rows, []any{&key.org, &key.app, &key.code, &d.Status, &d.Public, &d.MinTrust,
		&version, &schema}, func() error {
		v, err := Compile(schema)
		if err != nil {
			return fmt.Errorf("%s v%d: %w", key.code, version, err)
		}
		def, ok := s.defs[key]
		if !ok {
			def = d
			def.Code, def.Schemas = key.code, map[int]domain.Validator{}
		}
		def.Schemas[version] = v
		def.Latest = max(def.Latest, version)
		s.defs[key] = def
		return nil
	}); err != nil {
		return fmt.Errorf("load definitions: %w", err)
	}
	c.snap.Store(s)
	return nil
}

// Watch reloads on NOTIFY and periodically until ctx ends.
func (c *Cache) Watch(ctx context.Context, log *slog.Logger) {
	for ctx.Err() == nil {
		if err := c.listen(ctx); err != nil && ctx.Err() == nil {
			log.Warn("catalog watch", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (c *Cache) listen(ctx context.Context) error {
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// Hijack: a LISTENing connection must not go back to the pool.
	raw := conn.Hijack()
	defer raw.Close(context.WithoutCancel(ctx))
	if _, err := raw.Exec(ctx, "LISTEN "+Channel); err != nil {
		return err
	}
	for {
		// Load after LISTEN so no change falls between them.
		if err := c.Load(ctx); err != nil {
			return err
		}
		wctx, cancel := context.WithTimeout(ctx, refreshEvery)
		_, err := raw.WaitForNotification(wctx)
		timedOut := wctx.Err() != nil
		cancel()
		if err != nil && (!timedOut || ctx.Err() != nil || raw.IsClosed()) {
			return err
		}
	}
}

// Key implements ports.CatalogReader.
func (c *Cache) Key(hash string) (domain.Key, bool) {
	k, ok := c.snap.Load().keys[hash]
	return k, ok
}

// Definition implements ports.CatalogReader: an app's own event shadows an org-scoped one.
func (c *Cache) Definition(org, app uuid.UUID, code string) (domain.Definition, bool) {
	s := c.snap.Load()
	if d, ok := s.defs[defKey{org, app, code}]; ok {
		return d, true
	}
	d, ok := s.defs[defKey{org, uuid.Nil, code}]
	return d, ok
}
