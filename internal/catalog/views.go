package catalog

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/bashful8/cairn/internal/domain"
)

// Postgres truncates identifiers beyond this length.
const maxIdent = 63

func ident(s string) string {
	if len(s) <= maxIdent {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	return s[:maxIdent-9] + "_" + hex.EncodeToString(sum[:4])
}

// ViewName is the typed view of one event.
func ViewName(org, app, code string) string {
	if app == "" {
		app = "shared"
	}
	return ident(strings.NewReplacer(".", "_", "-", "_").Replace(org + "__" + app + "__" + code))
}

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// column extracts one payload field. A value of another type yields NULL instead of failing the view.
func column(name, typ string) string {
	key := literal(name)
	text := "payload->>" + key
	guard := func(jsonType, expr string) string {
		return "CASE WHEN jsonb_typeof(payload->" + key + ") = '" + jsonType + "' THEN " + expr + " END"
	}
	var expr string
	switch typ {
	case "integer", "number":
		expr = guard("number", "("+text+")::numeric")
	case "boolean":
		expr = guard("boolean", "("+text+")::boolean")
	case "object", "array":
		expr = "payload->" + key
	default:
		expr = text
	}
	return expr
}

var envelope = []string{
	"event_id", "app_id", "env", "schema_version", "occurred_at", "received_at", "actor_id",
	"anonymous_id", "device_id", "session_id", "tenant_id", "trust",
}

// viewOwner returns another event of the org, not retired, whose view would have this name. Different codes
// can: "." and "-" become "_". The lock keeps two such events from being defined at once.
func viewOwner(ctx context.Context, tx pgx.Tx, org Org, id uuid.UUID, view string) (string, error) {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('views'), hashtext($1))", org.Slug); err != nil {
		return "", err
	}
	rows, err := tx.Query(ctx, `SELECT coalesce(a.slug,''), d.code FROM catalog.event_definitions d
		LEFT JOIN catalog.applications a ON a.id=d.app_id
		WHERE d.org_id=$1 AND d.id<>$2 AND d.status<>'retired'`, org.ID, id)
	if err != nil {
		return "", err
	}
	var app, code, owner string
	_, err = pgx.ForEachRow(rows, []any{&app, &code}, func() error {
		if ViewName(org.Slug, app, code) == view {
			owner = code
			if app != "" {
				owner = app + "/" + code
			}
		}
		return nil
	})
	return owner, err
}

// refreshView recreates views.<org>__<app>__<code> with a column per attribute of every schema version.
// Drafts and retired events have no view.
func refreshView(ctx context.Context, tx pgx.Tx, org Org, id uuid.UUID) error {
	var app, code, status string
	var appID *uuid.UUID
	err := tx.QueryRow(ctx, `SELECT coalesce(a.slug,''), d.code, d.status, d.app_id FROM catalog.event_definitions d
		LEFT JOIN catalog.applications a ON a.id=d.app_id WHERE d.id=$1`, id).Scan(&app, &code, &status, &appID)
	if err != nil {
		return err
	}
	view := ViewName(org.Slug, app, code)
	name := pgx.Identifier{"views", view}.Sanitize()
	owner, err := viewOwner(ctx, tx, org, id, view)
	if err != nil {
		return err
	}
	if owner != "" && status != "retired" {
		return fmt.Errorf("%w: %s would share the view name %s with %s; use another code",
			domain.ErrConflict, code, view, owner)
	}
	if status != "active" && status != "deprecated" {
		if owner == "" { // otherwise the view is the other event's
			if err := dropView(ctx, tx, name); err != nil {
				return err
			}
		}
		return refreshIndexes(ctx, tx, id, "", nil)
	}

	rows, err := tx.Query(ctx, "SELECT schema FROM catalog.event_schemas WHERE definition_id=$1 ORDER BY version", id)
	if err != nil {
		return err
	}
	types := map[string]string{} // later versions win
	first := map[string]int{}    // the version that introduced the field
	version := 0
	var raw []byte
	if _, err := pgx.ForEachRow(rows, []any{&raw}, func() error {
		var s struct {
			Properties map[string]struct {
				Type any `json:"type"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		version++
		for n, p := range s.Properties {
			if _, ok := first[n]; !ok {
				first[n] = version
			}
			types[n] = typeName(p.Type)
		}
		return nil
	}); err != nil {
		return err
	}

	cols := slices.Clone(envelope)
	payload := map[string]string{} // alias → column definition
	// The whole payload too: schemas need not list every field. Not part of the envelope, so that it is
	// appended to existing views.
	payload["payload"] = "payload"
	added := []string{"payload"}
	used := map[string]bool{"payload": true}
	for _, c := range cols {
		used[c] = true
	}
	names := make([]string, 0, len(types))
	for n := range types {
		names = append(names, n)
	}
	// The order a view gains them as versions arrive, so that a rebuilt one (restore) has the same columns.
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(first[a], first[b]), cmp.Compare(a, b))
	})
	for _, n := range names {
		alias := ident(n)
		if used[alias] {
			alias = ident("payload_" + n)
		}
		if used[alias] || strings.ContainsRune(n, 0) {
			continue
		}
		used[alias] = true
		payload[alias] = column(n, types[n]) + " AS " + pgx.Identifier{alias}.Sanitize()
		added = append(added, alias)
	}
	// Existing columns keep their position and new ones go last, so the view can be replaced in place
	// while other views depend on it.
	rows, err = tx.Query(ctx, `SELECT attname FROM pg_attribute WHERE attrelid=to_regclass($1) AND attnum>0
		ORDER BY attnum`, name)
	if err != nil {
		return err
	}
	current, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, alias := range append(current, added...) {
		if def, ok := payload[alias]; ok {
			cols = append(cols, def)
			delete(payload, alias)
		}
	}

	where := "org_id = " + literal(org.ID.String()) + " AND event_code = " + literal(code)
	if appID != nil {
		where += " AND app_id = " + literal(appID.String())
	}
	// security_invoker: the caller's row-level security applies through the view.
	create := " VIEW " + name + " WITH (security_invoker = true) AS SELECT " +
		strings.Join(cols, ", ") + " FROM events.events WHERE " + where
	// A savepoint: a refused replacement must not abort the surrounding transaction.
	err = pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
		_, err := sp.Exec(ctx, "CREATE OR REPLACE"+create)
		return err
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P16" { // a column changed type
		if err = dropView(ctx, tx, name); err == nil {
			_, err = tx.Exec(ctx, "CREATE"+create)
		}
	}
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "GRANT SELECT ON "+name+" TO cairn_app"); err != nil {
		return err
	}
	return refreshIndexes(ctx, tx, id, where, types)
}

// typeName reads a JSON Schema "type", treating ["number","null"] as number.
func typeName(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		rest := slices.DeleteFunc(slices.Clone(t), func(x any) bool { return x == "null" })
		if len(rest) == 1 {
			s, _ := rest[0].(string)
			return s
		}
	}
	return ""
}

// dropView refuses, naming them, to drop a view that other objects are built on.
func dropView(ctx context.Context, tx pgx.Tx, name string) error {
	_, err := tx.Exec(ctx, "DROP VIEW IF EXISTS "+name)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "2BP01" {
		return fmt.Errorf("%w: other objects depend on the typed view; drop them, retry, then recreate them (%s)",
			domain.ErrConflict, strings.ReplaceAll(pgErr.Detail, "\n", "; "))
	}
	return err
}

// refreshIndexes keeps one partial index per attribute flagged indexed. Hash indexes take values of any
// length, so a long string can never make an insert fail. A new index is only declared here, on the
// partitioned table and invalid (no rows are read, so writes are not blocked); BuildIndexes builds it
// on each partition without locking them.
func refreshIndexes(ctx context.Context, tx pgx.Tx, id uuid.UUID, where string, types map[string]string) error {
	prefix := "attr_" + strings.ReplaceAll(id.String(), "-", "") + "_"
	wanted := map[string]string{} // index name → expression
	if where != "" {
		rows, err := tx.Query(ctx, "SELECT name FROM catalog.schema_attributes WHERE definition_id=$1 AND indexed", id)
		if err != nil {
			return err
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, n := range names {
			typ, known := types[n]
			if !known || typ == "object" || typ == "array" {
				continue
			}
			expr := column(n, typ)
			sum := sha256.Sum256([]byte(expr))
			wanted[prefix+hex.EncodeToString(sum[:6])] = expr
		}
	}
	rows, err := tx.Query(ctx, `SELECT indexname FROM pg_indexes
		WHERE schemaname='events' AND tablename='events' AND starts_with(indexname, $1)`, prefix)
	if err != nil {
		return err
	}
	existing, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, name := range existing {
		if _, ok := wanted[name]; ok {
			delete(wanted, name)
			continue
		}
		if _, err := tx.Exec(ctx, "DROP INDEX events."+pgx.Identifier{name}.Sanitize()); err != nil {
			return err
		}
	}
	for name, expr := range wanted {
		_, err := tx.Exec(ctx, "CREATE INDEX "+pgx.Identifier{name}.Sanitize()+
			" ON ONLY events.events USING hash ((("+expr+"))) WHERE "+where)
		if err != nil {
			return fmt.Errorf("index: %w", err)
		}
	}
	return nil
}
