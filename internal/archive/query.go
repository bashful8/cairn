package archive

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/bashful8/cairn/internal/adapters/duck"
	"github.com/bashful8/cairn/internal/domain"
)

const (
	// QueryTimeout bounds one query.
	QueryTimeout = 30 * time.Second
	// MaxRows bounds one result.
	MaxRows = 10_000
	// MaxHot bounds the not-yet-exported rows loaded into memory for one query.
	MaxHot = 1_000_000
)

func (a *Archive) maxHot() int {
	if a.HotLimit > 0 {
		return a.HotLimit
	}
	return MaxHot
}

// Query runs read-only SQL over all_events of one organization: archive plus not-yet-exported rows.
// maskPII removes attributes flagged pii (for non-admin callers).
func (a *Archive) Query(ctx context.Context, org, query string, maskPII bool) (duck.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, QueryTimeout)
	defer cancel()
	var src duck.Source
	var none duck.Result

	// Hot first, then the manifests: an export in between yields a duplicate (removed), never a gap.
	// Counting first refuses a huge hot set before it is read into memory.
	var n int
	if err := a.Pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM events.events e
		JOIN catalog.organizations o ON o.id=e.org_id WHERE o.slug=$1 AND e.archived_at IS NULL LIMIT $2) x`,
		org, a.maxHot()+1).Scan(&n); err != nil {
		return none, err
	}
	if n > a.maxHot() {
		return none, tooMuchHot(a.maxHot(), a.Store != nil)
	}
	hot, err := Hot(ctx, a.Pool, "WHERE o.slug=$1 AND e.archived_at IS NULL LIMIT $2", org, a.maxHot()+1)
	if err != nil {
		return none, err
	}
	if len(hot) > a.maxHot() {
		return none, tooMuchHot(a.maxHot(), a.Store != nil)
	}
	src.Hot = hot
	if a.Store != nil {
		manifests, err := a.Manifests(ctx, org)
		if err != nil {
			return none, err
		}
		for _, m := range manifests {
			local, err := a.Store.Local(ctx, m.Path)
			if err != nil {
				return none, err
			}
			src.Files = append(src.Files, local)
		}
		if src.Dir, err = a.Store.Local(ctx, "archive/org="+org); err != nil {
			return none, err
		}
		src.Dir += string(filepath.Separator)
	}
	if maskPII {
		rows, err := a.Pool.Query(ctx, `SELECT d.code, string_agg(DISTINCT x.name, chr(31))
			FROM catalog.schema_attributes x
			JOIN catalog.event_definitions d ON d.id=x.definition_id
			JOIN catalog.organizations o ON o.id=d.org_id
			WHERE o.slug=$1 AND x.pii GROUP BY d.code`, org)
		if err != nil {
			return none, err
		}
		defer rows.Close()
		for rows.Next() {
			var code, fields string
			if err := rows.Scan(&code, &fields); err != nil {
				return none, err
			}
			src.Mask = append(src.Mask, duck.Mask{Code: code, Fields: strings.Split(fields, "\x1f")})
		}
		if err := rows.Err(); err != nil {
			return none, err
		}
	}
	return duck.Query(ctx, src, query, MaxRows)
}

// tooMuchHot says what to do: only complete UTC days are exported, so today's events cannot be moved out.
func tooMuchHot(limit int, archived bool) error {
	how := "set ARCHIVE_TARGET and run `cairn export`"
	if archived {
		how = "run `cairn export` (the hourly job may be failing: see `cairn status`)"
	}
	return errorf(fmt.Sprintf("more than %d events are not exported yet, which is more than one query can load: %s. "+
		"Only complete UTC days are exported, so events received today become queryable again after midnight UTC", limit, how))
}

type constError string

func errorf(s string) error        { return constError(s) }
func (e constError) Error() string { return string(e) }
func (e constError) Unwrap() error { return domain.ErrInvalid }
