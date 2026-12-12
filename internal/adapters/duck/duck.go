//go:build !noduckdb

// Package duck reads and writes Parquet and runs analytical queries with embedded DuckDB.
package duck

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	duckdb "github.com/marcboeker/go-duckdb/v2"

	"github.com/bashful8/cairn/internal/domain"
)

// Available reports whether this build embeds DuckDB.
const Available = true

// The archive's fixed schema: envelope columns plus context and payload as JSON strings.
const schema = `event_id VARCHAR, org_id VARCHAR, app_id VARCHAR, org VARCHAR, app VARCHAR, env VARCHAR,
	event_code VARCHAR, schema_version INTEGER, occurred_at TIMESTAMP, received_at TIMESTAMP, actor_id VARCHAR,
	anonymous_id VARCHAR, device_id VARCHAR, session_id VARCHAR, tenant_id VARCHAR, trace_id VARCHAR,
	causation_id VARCHAR, app_version VARCHAR, ip VARCHAR, user_agent VARCHAR, locale VARCHAR, origin VARCHAR,
	trust VARCHAR, context VARCHAR, payload VARCHAR`

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

type db struct {
	*sql.DB
	connector *duckdb.Connector
}

func open() (*db, error) {
	c, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, err
	}
	d := sql.OpenDB(c)
	d.SetMaxOpenConns(1)
	return &db{d, c}, nil
}

func (d *db) Close() error { return errors.Join(d.DB.Close(), d.connector.Close()) }

// load creates table name and appends events to it.
func (d *db) load(ctx context.Context, name string, events []*domain.Event) (err error) {
	if _, err := d.ExecContext(ctx, "CREATE TABLE "+name+" ("+schema+")"); err != nil {
		return err
	}
	conn, err := d.connector.Connect(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	app, err := duckdb.NewAppenderFromConn(conn, "", name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, app.Close()) }()
	for _, e := range events {
		row := []driver.Value{
			e.EventID.String(), e.OrgID.String(), e.AppID.String(), e.Org, e.App, e.Env, e.Code, int32(e.SchemaVersion),
			e.OccurredAt.UTC(), e.ReceivedAt.UTC(), e.ActorID, e.AnonymousID, e.DeviceID, e.SessionID, e.TenantID,
			e.TraceID, e.CausationID, e.AppVersion, e.IP, e.UserAgent, e.Locale, e.Origin, e.Trust,
			string(e.Context), string(e.Payload),
		}
		if err := app.AppendRow(row...); err != nil {
			return err
		}
	}
	return nil
}

// Codec implements ports.Codec.
type Codec struct{}

// Write creates a ZSTD Parquet file sorted by (event_code, occurred_at).
func (Codec) Write(ctx context.Context, local string, events []*domain.Event) (err error) {
	d, err := open()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	if err := d.load(ctx, "part", events); err != nil {
		return err
	}
	_, err = d.ExecContext(ctx, "COPY (SELECT * FROM part ORDER BY event_code, occurred_at, event_id) TO "+
		literal(local)+" (FORMAT PARQUET, COMPRESSION ZSTD)")
	return err
}

// Read loads a part.
func (Codec) Read(ctx context.Context, local string) (out []*domain.Event, err error) {
	d, err := open()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	rows, err := d.QueryContext(ctx, "SELECT * FROM read_parquet("+literal(local)+", hive_partitioning=false)")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		e := &domain.Event{}
		var id, org, app, c, p string
		var occurred, received time.Time
		if err := rows.Scan(&id, &org, &app, &e.Org, &e.App, &e.Env, &e.Code, &e.SchemaVersion, &occurred, &received,
			&e.ActorID, &e.AnonymousID, &e.DeviceID, &e.SessionID, &e.TenantID, &e.TraceID, &e.CausationID,
			&e.AppVersion, &e.IP, &e.UserAgent, &e.Locale, &e.Origin, &e.Trust, &c, &p); err != nil {
			return nil, err
		}
		if e.EventID, err = uuid.Parse(id); err != nil {
			return nil, err
		}
		if e.OrgID, err = uuid.Parse(org); err != nil {
			return nil, err
		}
		if e.AppID, err = uuid.Parse(app); err != nil {
			return nil, err
		}
		e.OccurredAt, e.ReceivedAt = occurred.UTC(), received.UTC()
		e.Context, e.Payload = json.RawMessage(c), json.RawMessage(p)
		out = append(out, e)
	}
	return out, rows.Err()
}

// onlySelect refuses anything but one SELECT: the allowed directory is writable too, so COPY or ATTACH
// could overwrite the archive. DuckDB's own parser decides; it serialises SELECT statements only.
func (d *db) onlySelect(ctx context.Context, query string) error {
	var tree string
	if err := d.QueryRowContext(ctx, "SELECT json_serialize_sql("+literal(query)+")::VARCHAR").Scan(&tree); err != nil {
		return fmt.Errorf("%w query: %v", domain.ErrInvalid, err)
	}
	var parsed struct {
		Error      bool              `json:"error"`
		Message    string            `json:"error_message"`
		Statements []json.RawMessage `json:"statements"`
	}
	if err := json.Unmarshal([]byte(tree), &parsed); err != nil {
		return fmt.Errorf("parse query: %w", err)
	}
	if parsed.Error || len(parsed.Statements) != 1 || strings.ContainsRune(query, 0) {
		return fmt.Errorf("%w query: send exactly one SELECT statement %s", domain.ErrInvalid, parsed.Message)
	}
	return nil
}

// Query runs sql over the view all_events = Parquet parts ∪ hot rows, deduplicated by event_id.
// The database is a throwaway: file and network access are limited to src.Dir and then locked.
func Query(ctx context.Context, src Source, query string, maxRows int) (res Result, err error) {
	d, err := open()
	if err != nil {
		return res, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	if err := d.onlySelect(ctx, query); err != nil {
		return res, err
	}
	if err := d.load(ctx, "hot", src.Hot); err != nil {
		return res, err
	}
	union := "SELECT * FROM hot"
	if len(src.Files) > 0 {
		files := make([]string, len(src.Files))
		for i, f := range src.Files {
			files[i] = literal(f)
		}
		union += " UNION ALL BY NAME SELECT * FROM read_parquet([" + strings.Join(files, ",") + "], hive_partitioning=false)"
	}
	payload := "payload"
	if len(src.Mask) > 0 {
		payload = "CASE"
		for _, m := range src.Mask {
			patch := map[string]any{}
			for _, f := range m.Fields {
				patch[f] = nil // a null in a merge patch removes the key
			}
			b, err := json.Marshal(patch)
			if err != nil {
				return res, err
			}
			payload += " WHEN event_code = " + literal(m.Code) + " THEN json_merge_patch(payload, " + literal(string(b)) + ")::VARCHAR"
		}
		payload += " ELSE payload END"
	}
	setup := []string{
		"CREATE VIEW all_events AS SELECT * REPLACE (" + payload + " AS payload) FROM (" + union + ")" +
			" QUALIFY row_number() OVER (PARTITION BY app_id, event_id ORDER BY received_at) = 1",
	}
	if len(src.Mask) > 0 {
		// Masked callers must not reach the unmasked sources.
		setup = []string{setup[0], "CREATE TABLE masked AS SELECT * FROM all_events", "DROP VIEW all_events",
			"DROP TABLE hot", "ALTER TABLE masked RENAME TO all_events"}
	}
	if src.Dir != "" && len(src.Mask) == 0 {
		setup = append(setup, "SET allowed_directories = ["+literal(src.Dir)+"]")
	}
	setup = append(setup, "SET enable_external_access = false", "SET lock_configuration = true")
	for _, s := range setup {
		if _, err := d.ExecContext(ctx, s); err != nil {
			return res, fmt.Errorf("prepare query: %w", err)
		}
	}
	rows, err := d.QueryContext(ctx, query)
	if err != nil {
		return res, fmt.Errorf("%w query: %v", domain.ErrInvalid, err)
	}
	defer rows.Close()
	if res.Columns, err = rows.Columns(); err != nil {
		return res, err
	}
	res.Rows = [][]any{}
	for rows.Next() {
		if len(res.Rows) == maxRows {
			res.Truncated = true
			break
		}
		vals := make([]any, len(res.Columns))
		ptrs := make([]any, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return res, err
		}
		res.Rows = append(res.Rows, vals)
	}
	return res, rows.Err()
}

// checkpointColumns is the Delta checkpoint layout: one nullable struct per kind of action.
const checkpointColumns = `{
	txn: 'STRUCT(appId VARCHAR, version BIGINT, lastUpdated BIGINT)',
	add: 'STRUCT(path VARCHAR, partitionValues MAP(VARCHAR, VARCHAR), size BIGINT, modificationTime BIGINT, dataChange BOOLEAN, stats VARCHAR, tags MAP(VARCHAR, VARCHAR))',
	remove: 'STRUCT(path VARCHAR, deletionTimestamp BIGINT, dataChange BOOLEAN)',
	metaData: 'STRUCT(id VARCHAR, name VARCHAR, description VARCHAR, format STRUCT(provider VARCHAR, options MAP(VARCHAR, VARCHAR)), schemaString VARCHAR, partitionColumns VARCHAR[], createdTime BIGINT, configuration MAP(VARCHAR, VARCHAR))',
	protocol: 'STRUCT(minReaderVersion INTEGER, minWriterVersion INTEGER, readerFeatures VARCHAR[], writerFeatures VARCHAR[])'
}`

// Checkpoint writes the Parquet checkpoint that holds actions (one Delta action per line) to local.
func (Codec) Checkpoint(ctx context.Context, local string, actions []byte) (err error) {
	tmp, err := os.MkdirTemp("", "cairn-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	src := filepath.Join(tmp, "actions.json")
	if err := os.WriteFile(src, actions, 0o600); err != nil {
		return err
	}
	d, err := open()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	_, err = d.ExecContext(ctx, "COPY (SELECT txn, add, remove, metaData, protocol FROM read_json("+literal(src)+
		", format='newline_delimited', columns="+checkpointColumns+")) TO "+literal(local)+" (FORMAT PARQUET)")
	return err
}
