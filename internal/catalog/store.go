package catalog

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bashful8/cairn/internal/domain"
	"github.com/bashful8/cairn/internal/ingest"
)

// Channel is the NOTIFY channel that invalidates API caches.
const Channel = "cairn_catalog"

// Store writes the catalog. Postgres is the source of truth.
type Store struct{ Pool *pgxpool.Pool }

// Org is an organization.
type Org struct {
	ID   uuid.UUID `json:"id"`
	Slug string    `json:"slug"`
}

// Attribute flags a payload field.
type Attribute struct {
	PII     bool `json:"pii"`
	Indexed bool `json:"indexed"`
}

// Event is a definition with its schema versions.
type Event struct {
	App         string               `json:"app,omitempty"` // empty: shared by the whole org
	Code        string               `json:"code"`
	Description string               `json:"description"`
	Status      string               `json:"status"`
	Public      bool                 `json:"public"`
	MinTrust    string               `json:"min_trust,omitempty"`
	Versions    []Version            `json:"versions"`
	Attributes  map[string]Attribute `json:"attributes,omitempty"`
}

// Version is one schema revision.
type Version struct {
	Version       int             `json:"version"`
	Compatibility string          `json:"compatibility"`
	Schema        json.RawMessage `json:"schema"`
}

// Draft is a request to define an event or add a schema version.
type Draft struct {
	App         string               `json:"app,omitempty"`
	Code        string               `json:"code"`
	Description string               `json:"description"`
	Public      bool                 `json:"public"`
	MinTrust    string               `json:"min_trust,omitempty"`
	Schema      json.RawMessage      `json:"schema"`
	Attributes  map[string]Attribute `json:"attributes,omitempty"`
	// DraftOnly refuses to touch an event that has left draft: its new versions would go live at once.
	DraftOnly bool `json:"-"`
}

func dbErr(err error) error {
	var pg *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return domain.ErrNotFound
	case errors.As(err, &pg) && pg.Code == "23505":
		return fmt.Errorf("%w: already exists", domain.ErrConflict)
	case errors.As(err, &pg) && pg.Code == "23514":
		return fmt.Errorf("%w: %s", domain.ErrInvalid, pg.ConstraintName)
	}
	return err
}

func newID() uuid.UUID { return uuid.Must(uuid.NewV7()) }

// NewSecret returns prefix followed by 256 random bits.
func NewSecret(prefix string) string {
	b := make([]byte, 32)
	_, _ = rand.Read(b) // never fails (crypto/rand)
	return prefix + base64.RawURLEncoding.EncodeToString(b)
}

// change runs fn in a transaction that is audited and announced to caches on commit.
func (s *Store) change(ctx context.Context, org uuid.UUID, actor, action, target string, fn func(pgx.Tx) error) error {
	err := dbErr(pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO ops.catalog_audit (org_id, actor, action, target) VALUES ($1,$2,$3,$4)`,
			org, actor, action, target)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "SELECT pg_notify($1, '')", Channel)
		return err
	}))
	if err == nil {
		s.kickIndexes(ctx) // a change may have declared indexes; building them must not delay the answer
	}
	return err
}

// read runs fn as the restricted role, so row-level security isolates the organization.
func (s *Store) read(ctx context.Context, org uuid.UUID, fn func(pgx.Tx) error) error {
	return dbErr(AsOrg(ctx, s.Pool, org, fn))
}

// AsOrg runs fn in a transaction restricted to one organization by RLS.
func AsOrg(ctx context.Context, pool *pgxpool.Pool, org uuid.UUID, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL ROLE cairn_app"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SELECT set_config('app.org_id', $1, true)", org.String()); err != nil {
			return err
		}
		return fn(tx)
	})
}

// CreateOrg adds an organization.
func (s *Store) CreateOrg(ctx context.Context, actor, slug string) (Org, error) {
	o := Org{newID(), slug}
	// View names are <org>__...: they stay distinct only if the org part cannot run into the rest.
	flat := strings.ReplaceAll(slug, "-", "_")
	if strings.Contains(flat, "__") || strings.HasSuffix(flat, "_") {
		return o, fmt.Errorf("%w: organization slug cannot end in - or _ or repeat them", domain.ErrInvalid)
	}
	err := s.change(ctx, o.ID, actor, "org.create", slug, func(tx pgx.Tx) error {
		var taken string
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('organizations'))"); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, "SELECT slug FROM catalog.organizations WHERE replace(slug,'-','_')=$1 AND slug<>$2",
			flat, slug).Scan(&taken)
		if err == nil {
			return fmt.Errorf("%w: organization %q already uses these view names", domain.ErrConflict, taken)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO catalog.organizations (id, slug) VALUES ($1,$2)", o.ID, slug)
		return err
	})
	return o, err
}

// Org looks an organization up by slug.
func (s *Store) Org(ctx context.Context, slug string) (Org, error) {
	o := Org{Slug: slug}
	err := s.Pool.QueryRow(ctx, "SELECT id FROM catalog.organizations WHERE slug=$1", slug).Scan(&o.ID)
	return o, dbErr(err)
}

// TokenOrg resolves a developer token to its organization.
func (s *Store) TokenOrg(ctx context.Context, token string) (Org, error) {
	var o Org
	err := s.Pool.QueryRow(ctx, `SELECT o.id, o.slug FROM catalog.org_tokens t
		JOIN catalog.organizations o ON o.id = t.org_id WHERE t.hash=$1 AND t.revoked_at IS NULL`,
		ingest.HashToken(token)).Scan(&o.ID, &o.Slug)
	return o, dbErr(err)
}

// CreateToken issues the developer token of an organization, shown once.
func (s *Store) CreateToken(ctx context.Context, actor string, org Org) (string, error) {
	token := NewSecret("cairn_dt_")
	err := s.change(ctx, org.ID, actor, "token.create", org.Slug, func(tx pgx.Tx) error {
		// One token per org: issuing a new one revokes the previous.
		_, err := tx.Exec(ctx, "UPDATE catalog.org_tokens SET revoked_at=now() WHERE org_id=$1 AND revoked_at IS NULL", org.ID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO catalog.org_tokens (id, org_id, hash) VALUES ($1,$2,$3)",
			newID(), org.ID, ingest.HashToken(token))
		return err
	})
	return token, err
}

// CreateApp adds an application.
func (s *Store) CreateApp(ctx context.Context, actor string, org Org, slug, minTrust string) (uuid.UUID, error) {
	id := newID()
	err := s.change(ctx, org.ID, actor, "app.create", slug, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO catalog.applications (id, org_id, slug, min_trust) VALUES ($1,$2,$3,nullif($4,''))",
			id, org.ID, slug, minTrust)
		return err
	})
	return id, err
}

// IssuedKey is a new ingest key; Key and SigningSecret are shown once.
type IssuedKey struct {
	ID            uuid.UUID `json:"id"`
	Key           string    `json:"key"`
	SigningSecret string    `json:"signing_secret"`
}

// CreateKey issues an ingest key for an app and environment.
func (s *Store) CreateKey(ctx context.Context, actor string, org Org, app, env, kind string, origins []string) (IssuedKey, error) {
	prefix, ok := map[string]string{"secret": "cairn_sk_", "public": "cairn_pk_"}[kind]
	if !ok {
		return IssuedKey{}, fmt.Errorf("%w: kind must be secret or public", domain.ErrInvalid)
	}
	if origins == nil {
		origins = []string{}
	}
	k := IssuedKey{newID(), NewSecret(prefix), NewSecret("cairn_ss_")}
	err := s.change(ctx, org.ID, actor, "key.create", app+"/"+env, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO catalog.ingest_keys (id, org_id, app_id, env, kind, hash, signing_secret, origins)
			SELECT $1, org_id, id, $4, $5, $6, $7, $8 FROM catalog.applications WHERE org_id=$2 AND slug=$3`,
			k.ID, org.ID, app, env, kind, ingest.HashToken(k.Key), k.SigningSecret, origins)
		if err == nil && tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
		return err
	})
	return k, err
}

// RevokeKey disables an ingest key.
func (s *Store) RevokeKey(ctx context.Context, actor string, org Org, id uuid.UUID) error {
	return s.change(ctx, org.ID, actor, "key.revoke", id.String(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE catalog.ingest_keys SET revoked_at=now() WHERE org_id=$1 AND id=$2", org.ID, id)
		if err == nil && tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
		return err
	})
}

// find returns the definition id for (org, app, code); app "" means org scope.
func find(ctx context.Context, tx pgx.Tx, org uuid.UUID, app, code string) (id uuid.UUID, status string, err error) {
	err = tx.QueryRow(ctx, `SELECT d.id, d.status FROM catalog.event_definitions d
		LEFT JOIN catalog.applications a ON a.id = d.app_id
		WHERE d.org_id=$1 AND d.code=$2 AND coalesce(a.slug,'')=$3 FOR UPDATE OF d`, org, code, app).Scan(&id, &status)
	return id, status, err
}

// Propose defines a draft event, or adds a schema version to an existing one.
func (s *Store) Propose(ctx context.Context, actor string, org Org, d Draft) (Version, error) {
	if _, err := Compile(d.Schema); err != nil {
		return Version{}, err
	}
	if !domain.CodePattern.MatchString(d.Code) {
		return Version{}, fmt.Errorf("%w: code must be %s", domain.ErrInvalid, domain.CodeFormat)
	}
	v := Version{Schema: d.Schema}
	err := s.change(ctx, org.ID, actor, "event.propose", d.App+"/"+d.Code, func(tx pgx.Tx) error {
		id, status, err := find(ctx, tx, org.ID, d.App, d.Code)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			var appID *uuid.UUID
			if d.App != "" {
				if err := tx.QueryRow(ctx, "SELECT id FROM catalog.applications WHERE org_id=$1 AND slug=$2",
					org.ID, d.App).Scan(&appID); errors.Is(err, pgx.ErrNoRows) {
					return fmt.Errorf("%w: no application %q", domain.ErrNotFound, d.App)
				} else if err != nil {
					return err
				}
			}
			id, v.Version, v.Compatibility = newID(), 1, "initial"
			_, err = tx.Exec(ctx, `INSERT INTO catalog.event_definitions (id, org_id, app_id, code, description, public, min_trust)
				VALUES ($1,$2,$3,$4,$5,$6,nullif($7,''))`, id, org.ID, appID, d.Code, d.Description, d.Public, d.MinTrust)
			if err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			if d.DraftOnly && status != "draft" {
				return fmt.Errorf("%w: %s is already %s; a person must change it through the admin API", domain.ErrConflict, d.Code, status)
			}
			var prev []byte
			err := tx.QueryRow(ctx, `SELECT version, schema FROM catalog.event_schemas WHERE definition_id=$1
				ORDER BY version DESC LIMIT 1`, id).Scan(&v.Version, &prev)
			if err != nil {
				return err
			}
			v.Version++
			if v.Compatibility, err = Classify(prev, d.Schema); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO catalog.event_schemas (org_id, definition_id, version, schema, compatibility)
			VALUES ($1,$2,$3,$4,$5)`, org.ID, id, v.Version, []byte(d.Schema), v.Compatibility)
		if err != nil {
			return err
		}
		for name, a := range d.Attributes {
			_, err = tx.Exec(ctx, `INSERT INTO catalog.schema_attributes (org_id, definition_id, name, pii, indexed)
				VALUES ($1,$2,$3,$4,$5) ON CONFLICT (definition_id, name) DO UPDATE SET pii=$4, indexed=$5`,
				org.ID, id, name, a.PII, a.Indexed)
			if err != nil {
				return err
			}
		}
		// In the same transaction: a version whose view cannot follow is not saved.
		return refreshView(ctx, tx, org, id)
	})
	return v, err
}

var transitions = map[string][]string{
	"draft": {"active", "retired"}, "active": {"deprecated"},
	"deprecated": {"active", "retired"}, "retired": {},
}

// SetStatus moves an event along draft → active → deprecated → retired and refreshes its view.
func (s *Store) SetStatus(ctx context.Context, actor string, org Org, app, code, status string) error {
	return s.change(ctx, org.ID, actor, "event."+status, app+"/"+code, func(tx pgx.Tx) error {
		id, from, err := find(ctx, tx, org.ID, app, code)
		if err != nil {
			return err
		}
		if !slices.Contains(transitions[from], status) {
			return fmt.Errorf("%w: cannot go from %s to %s", domain.ErrConflict, from, status)
		}
		if _, err := tx.Exec(ctx, "UPDATE catalog.event_definitions SET status=$2 WHERE id=$1", id, status); err != nil {
			return err
		}
		return refreshView(ctx, tx, org, id)
	})
}

// Events lists an organization's definitions, read through RLS.
func (s *Store) Events(ctx context.Context, org Org) ([]Event, error) {
	out := []Event{}
	err := s.read(ctx, org.ID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT coalesce(a.slug,''), d.code, d.description, d.status, d.public,
				coalesce(d.min_trust,''), s.version, s.compatibility, s.schema,
				coalesce((SELECT jsonb_object_agg(name, jsonb_build_object('pii',pii,'indexed',indexed))
					FROM catalog.schema_attributes x WHERE x.definition_id=d.id), '{}')
			FROM catalog.event_definitions d
			JOIN catalog.event_schemas s ON s.definition_id=d.id
			LEFT JOIN catalog.applications a ON a.id=d.app_id
			ORDER BY d.code, coalesce(a.slug,''), s.version`)
		if err != nil {
			return err
		}
		var e Event
		var v Version
		var attrs []byte
		_, err = pgx.ForEachRow(rows, []any{&e.App, &e.Code, &e.Description, &e.Status, &e.Public, &e.MinTrust,
			&v.Version, &v.Compatibility, &v.Schema, &attrs}, func() error {
			if n := len(out); n == 0 || out[n-1].Code != e.Code || out[n-1].App != e.App {
				cur := e
				cur.Versions, cur.Attributes = nil, nil
				if err := json.Unmarshal(attrs, &cur.Attributes); err != nil {
					return err
				}
				out = append(out, cur)
			}
			last := &out[len(out)-1]
			last.Versions = append(last.Versions, Version{v.Version, v.Compatibility, slices.Clone(v.Schema)})
			return nil
		})
		return err
	})
	return out, err
}

// RefreshAll rebuilds every typed view.
func (s *Store) RefreshAll(ctx context.Context) error {
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT d.id, o.id, o.slug FROM catalog.event_definitions d
			JOIN catalog.organizations o ON o.id=d.org_id`)
		if err != nil {
			return err
		}
		type ref struct {
			ID, OrgID uuid.UUID
			Slug      string
		}
		refs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ref])
		if err != nil {
			return err
		}
		for _, r := range refs {
			if err := refreshView(ctx, tx, Org{r.OrgID, r.Slug}, r.ID); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		s.kickIndexes(ctx)
	}
	return err
}
