package archive

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/bashful8/cairn/internal/delta"
	"github.com/bashful8/cairn/internal/domain"
)

// DenylistFor is how long the worker keeps dropping events of an erased subject.
const DenylistFor = 7 * 24 * time.Hour

func about(e *domain.Event, subject string) bool {
	return e.ActorID == subject || e.AnonymousID == subject
}

// SubjectExport writes every event of a subject (actor_id or anonymous_id) as NDJSON.
// Archive may be nil when none is configured.
func (a *Archive) SubjectExport(ctx context.Context, org, subject string, w io.Writer) (int, error) {
	if subject == "" {
		return 0, errors.New("subject must not be empty")
	}
	found, err := Hot(ctx, a.Pool, "WHERE o.slug=$1 AND $2 IN (e.actor_id, e.anonymous_id)", org, subject)
	if err != nil {
		return 0, err
	}
	if a.Store != nil {
		manifests, err := a.Manifests(ctx, org)
		if err != nil {
			return 0, err
		}
		for _, m := range manifests {
			events, err := a.readPart(ctx, m)
			if err != nil {
				return 0, err
			}
			for _, e := range events {
				if about(e, subject) {
					found = append(found, e)
				}
			}
		}
	}
	if a.Dead != nil {
		err := a.Dead.Rewrite(ctx, org, func(data []byte) ([]byte, bool, error) {
			var events []*domain.Event
			if json.Unmarshal(data, &events) == nil {
				for _, e := range events {
					if about(e, subject) {
						found = append(found, e)
					}
				}
			}
			return nil, false, nil
		})
		if err != nil {
			return 0, err
		}
	}
	slices.SortStableFunc(found, func(x, y *domain.Event) int {
		return cmp.Or(x.OccurredAt.Compare(y.OccurredAt), cmp.Compare(x.EventID.String(), y.EventID.String()))
	})
	seen := map[uuid.UUID]bool{}
	enc := json.NewEncoder(w)
	for _, e := range found {
		if seen[e.EventID] {
			continue
		}
		seen[e.EventID] = true
		if err := enc.Encode(e); err != nil {
			return 0, err
		}
	}
	return len(seen), nil
}

// forget removes a subject's events from a parked message and reports how many; nil means nothing is left.
// A message that is not a list of events is dropped whole if it mentions the subject.
func forget(data []byte, subject string) ([]byte, int, error) {
	var events []*domain.Event
	if json.Unmarshal(data, &events) != nil {
		quoted, err := json.Marshal(subject)
		if err != nil || !bytes.Contains(data, quoted) {
			return data, 0, err
		}
		return nil, 1, nil
	}
	total := len(events)
	kept := slices.DeleteFunc(events, func(e *domain.Event) bool { return about(e, subject) })
	switch len(kept) {
	case total:
		return data, 0, nil
	case 0:
		return nil, total, nil
	}
	out, err := json.Marshal(kept)
	return out, total - len(kept), err
}

// SubjectPurge erases a subject from Postgres, the dead letters and the archive and denylists them in the worker.
func (a *Archive) SubjectPurge(ctx context.Context, org, subject string) (removed int, err error) {
	if subject == "" {
		return 0, errors.New("subject must not be empty")
	}
	err = a.locked(ctx, func() error {
		tag, err := a.Pool.Exec(ctx, `INSERT INTO ops.erasure_requests (org_id, subject, expires_at)
			SELECT id, $2, $3 FROM catalog.organizations WHERE slug=$1
			ON CONFLICT (org_id, subject) DO UPDATE SET expires_at = $3`, org, subject, a.now().Add(DenylistFor))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("organization %q: %w", org, domain.ErrNotFound)
		}
		tag, err = a.Pool.Exec(ctx, `DELETE FROM events.events e USING catalog.organizations o
			WHERE o.id=e.org_id AND o.slug=$1 AND $2 IN (e.actor_id, e.anonymous_id)`, org, subject)
		if err != nil {
			return err
		}
		removed = int(tag.RowsAffected())
		if a.Dead != nil {
			err := a.Dead.Rewrite(ctx, org, func(data []byte) ([]byte, bool, error) {
				kept, n, err := forget(data, subject)
				removed += n
				return kept, n > 0, err
			})
			if err != nil {
				return err
			}
		}
		if a.Store == nil {
			return nil
		}
		manifests, err := a.Manifests(ctx, org)
		if err != nil {
			return err
		}
		// Rewritten parts are written first; the Delta log swaps old for new in one entry; only then
		// are the old parts deleted.
		stale := map[string]bool{}
		for _, m := range manifests {
			events, err := a.readPart(ctx, m)
			if err != nil {
				return err
			}
			total := len(events)
			kept := slices.DeleteFunc(events, func(e *domain.Event) bool { return about(e, subject) })
			if len(kept) == total {
				continue
			}
			if len(kept) > 0 {
				dir := path.Dir(m.Path)
				if _, err := a.writePart(ctx, dir, Manifest{Org: m.Org, App: m.App, Day: m.Day}, kept); err != nil {
					return err
				}
			}
			stale[m.Path] = true
			removed += total - len(kept)
		}
		// Erasure comes first: if the log cannot be updated the data is deleted anyway, and the
		// sync is retried (CatchUpDelta).
		syncErr := a.syncOrgs(ctx, map[string]bool{org: true}, stale)
		for _, p := range slices.Sorted(maps.Keys(stale)) {
			if err := a.removePart(ctx, p); err != nil {
				return errors.Join(err, syncErr)
			}
		}
		// Drop any unlisted leftovers of this org (a crash between part and manifest).
		return errors.Join(a.removeOrphans(ctx, org), syncErr)
	})
	return removed, err
}

func (a *Archive) removeOrphans(ctx context.Context, org string) error {
	parts, err := a.Store.List(ctx, "archive/org="+org+"/")
	if err != nil {
		return err
	}
	manifests, err := a.Store.List(ctx, manifestDir+"archive/org="+org+"/")
	if err != nil {
		return err
	}
	for _, p := range parts {
		if strings.HasSuffix(p, ".parquet") && !strings.Contains(p, "/"+delta.LogDir) && !slices.Contains(manifests, manifestPath(p)) {
			if err := a.Store.Delete(ctx, p); err != nil {
				return err
			}
		}
	}
	return nil
}
