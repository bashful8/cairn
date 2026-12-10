package archive

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/bashful8/cairn/internal/catalog"
	"github.com/bashful8/cairn/internal/domain"
)

// Import loads historical NDJSON straight into the archive, bypassing the broker and Postgres.
// Each line needs code, event_id and occurred_at, which make a re-import idempotent. Nothing is
// written unless every line is valid.
func (a *Archive) Import(ctx context.Context, org, app, env string, r io.Reader) (int, error) {
	var orgID, appID uuid.UUID
	err := a.Pool.QueryRow(ctx, `SELECT o.id, p.id FROM catalog.organizations o
		JOIN catalog.applications p ON p.org_id=o.id WHERE o.slug=$1 AND p.slug=$2`, org, app).Scan(&orgID, &appID)
	if err != nil {
		return 0, fmt.Errorf("application %s/%s: %w", org, app, err)
	}
	cache, err := catalog.NewCache(ctx, a.Pool)
	if err != nil {
		return 0, err
	}
	months := map[string]map[uuid.UUID]*domain.Event{}
	scan := bufio.NewScanner(r)
	scan.Buffer(nil, 1<<20)
	total := 0
	for line := 1; scan.Scan(); line++ {
		if len(scan.Bytes()) == 0 {
			continue
		}
		// What the API refuses is refused here too: restore loads imports into Postgres.
		var raw any
		if err := json.Unmarshal(scan.Bytes(), &raw); err != nil {
			return 0, fmt.Errorf("line %d: %w", line, err)
		}
		if domain.HasNUL(raw) {
			return 0, fmt.Errorf("line %d: strings must not contain U+0000", line)
		}
		e := &domain.Event{}
		if err := json.Unmarshal(scan.Bytes(), e); err != nil {
			return 0, fmt.Errorf("line %d: %w", line, err)
		}
		if e.EventID == uuid.Nil || e.OccurredAt.IsZero() {
			return 0, fmt.Errorf("line %d: event_id and occurred_at are required", line)
		}
		def, ok := cache.Definition(orgID, appID, e.Code)
		if !ok {
			return 0, fmt.Errorf("line %d: unknown code %q", line, e.Code)
		}
		if e.SchemaVersion == 0 {
			e.SchemaVersion = def.Latest
		}
		if len(e.Payload) == 0 {
			e.Payload = json.RawMessage("{}")
		}
		if len(e.Context) == 0 {
			e.Context = json.RawMessage("{}")
		}
		schema, ok := def.Schemas[e.SchemaVersion]
		if !ok {
			return 0, fmt.Errorf("line %d: unknown schema_version", line)
		}
		if err := schema.Validate(e.Payload); err != nil {
			return 0, fmt.Errorf("line %d: %w", line, err)
		}
		e.OrgID, e.AppID, e.Org, e.App, e.Env, e.Trust = orgID, appID, org, app, env, domain.TrustImported
		e.OccurredAt = e.OccurredAt.UTC().Truncate(time.Microsecond)
		e.IP = domain.TruncateIP(e.IP)
		e.ReceivedAt = e.OccurredAt // deterministic across re-imports
		month := e.OccurredAt.Format("2006-01")
		if months[month] == nil {
			months[month] = map[uuid.UUID]*domain.Event{}
		}
		if months[month][e.EventID] == nil {
			total++
		}
		months[month][e.EventID] = e
	}
	if err := scan.Err(); err != nil {
		return 0, err
	}
	err = a.locked(ctx, func() error {
		for _, month := range slices.Sorted(maps.Keys(months)) {
			dir := "archive/org=" + org + "/imports/occurred_month=" + month
			// Anti-join against what earlier imports of this month already hold.
			existing, err := a.Manifests(ctx, org)
			if err != nil {
				return err
			}
			for _, m := range existing {
				if m.Day != month || m.App != app {
					continue
				}
				events, err := a.readPart(ctx, m)
				if err != nil {
					return err
				}
				for _, e := range events {
					if months[month][e.EventID] != nil {
						delete(months[month], e.EventID)
						total--
					}
				}
			}
			if len(months[month]) == 0 {
				continue
			}
			events := slices.SortedFunc(maps.Values(months[month]), func(x, y *domain.Event) int {
				return x.OccurredAt.Compare(y.OccurredAt)
			})
			if _, err := a.writePart(ctx, dir, Manifest{Org: org, App: app, Day: month}, events); err != nil {
				return err
			}
		}
		if err := a.syncOrgs(ctx, map[string]bool{org: true}, nil); err != nil {
			return err
		}
		return a.snapshotCatalog(ctx)
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}
