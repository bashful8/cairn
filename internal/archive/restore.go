package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/leandrolor/cairn/internal/adapters/postgres"
	"github.com/leandrolor/cairn/internal/catalog"
)

const auditTable = "ops.catalog_audit"

// catalogTables in dependency order.
var catalogTables = []string{
	"catalog.organizations", "catalog.applications", "catalog.ingest_keys", "catalog.org_tokens",
	"catalog.event_definitions", "catalog.event_schemas", "catalog.schema_attributes",
	auditTable,
}

// snapshotCatalog saves the whole catalog (hashes of keys and tokens, and signing secrets) with the data.
func (a *Archive) snapshotCatalog(ctx context.Context) error {
	snap := map[string]json.RawMessage{}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		for _, t := range catalogTables {
			var rows string
			if err := tx.QueryRow(ctx, "SELECT coalesce(jsonb_agg(x), '[]')::text FROM "+t+" x").Scan(&rows); err != nil {
				return err
			}
			snap[t] = json.RawMessage(rows)
		}
		return nil
	})
	if err != nil {
		return err
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if err := a.putBytes(ctx, "_catalog/"+a.now().Format("20060102T150405Z")+".json", data); err != nil {
		return err
	}
	return a.putBytes(ctx, catalogLatest, data)
}

// Restore rebuilds a freshly migrated, empty database from the archive.
func (a *Archive) Restore(ctx context.Context) (restored int, err error) {
	err = a.locked(ctx, func() error {
		var orgs int
		if err := a.Pool.QueryRow(ctx, "SELECT count(*) FROM catalog.organizations").Scan(&orgs); err != nil {
			return err
		}
		if orgs > 0 {
			return errors.New("restore needs an empty database: run `cairn migrate` on a new one")
		}
		data, err := a.readBytes(ctx, catalogLatest)
		if err != nil {
			return fmt.Errorf("catalog snapshot: %w", err)
		}
		var snap map[string]json.RawMessage
		if err := json.Unmarshal(data, &snap); err != nil {
			return fmt.Errorf("catalog snapshot: %w", err)
		}
		manifests, err := a.Manifests(ctx, "")
		if err != nil {
			return err
		}

		// Events first, catalog last: a failed restore leaves the catalog empty, so it can be re-run.
		sink := postgres.NewSink(a.Pool)
		for _, m := range manifests {
			events, err := a.readPart(ctx, m)
			if err != nil {
				return err
			}
			if err := sink.Insert(ctx, events); err != nil {
				return fmt.Errorf("%s: %w", m.Path, err)
			}
			if err := a.mark(ctx, events); err != nil {
				return fmt.Errorf("%s: %w", m.Path, err)
			}
			if err := a.index(ctx, m); err != nil {
				return err
			}
			restored += len(events)
		}

		err = pgx.BeginFunc(ctx, a.Pool, func(tx pgx.Tx) error {
			for _, t := range catalogTables {
				if snap[t] == nil { // a snapshot older than the table's inclusion
					continue
				}
				into := t
				if t == auditTable {
					into += " OVERRIDING SYSTEM VALUE"
				}
				q := "INSERT INTO " + into + " SELECT * FROM jsonb_populate_recordset(NULL::" + t + ", $1::text::jsonb)"
				if _, err := tx.Exec(ctx, q, string(snap[t])); err != nil {
					return fmt.Errorf("%s: %w", t, err)
				}
			}
			_, err := tx.Exec(ctx, `SELECT setval(pg_get_serial_sequence('ops.catalog_audit','id'), max(id))
				FROM ops.catalog_audit HAVING max(id) IS NOT NULL`)
			return err
		})
		if err != nil {
			return err
		}
		return (&catalog.Store{Pool: a.Pool}).RefreshAll(ctx)
	})
	return restored, err
}
