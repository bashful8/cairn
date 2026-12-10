package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/bashful8/cairn/internal/delta"
)

// The archive of each organization is also a Delta table: archive/org=<org>/ is the table root and
// _delta_log/ lists the parts in place. The manifests stay the truth; the log is reconciled to them,
// so a sync after a crash, or on an archive that predates the log, converges to the same table.
// Callers hold the maintenance lock, which makes this the only writer.

func tableRoot(org string) string { return "archive/org=" + org + "/" }

// partOf maps a manifest's path to its part's.
func partOf(manifest string) string {
	return strings.TrimSuffix(strings.TrimPrefix(manifest, manifestDir), ".json") + ".parquet"
}

// orgOf returns the organization a part or manifest path belongs to.
func orgOf(p string) string {
	_, rest, ok := strings.Cut(p, "archive/org=")
	if !ok {
		return ""
	}
	org, _, _ := strings.Cut(rest, "/")
	return org
}

// archiveOrgs lists the organizations that have parts.
func (a *Archive) archiveOrgs(ctx context.Context) ([]string, error) {
	paths, err := a.Store.List(ctx, manifestDir+"archive/org=")
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	for _, p := range paths {
		if org := orgOf(p); org != "" {
			set[org] = true
		}
	}
	return slices.Sorted(maps.Keys(set)), nil
}

// loadDelta replays the organization's log.
func (a *Archive) loadDelta(ctx context.Context, org string) (delta.State, error) {
	root := tableRoot(org)
	paths, err := a.Store.List(ctx, root+delta.LogDir)
	if err != nil {
		return delta.State{}, err
	}
	var versions []int64
	for _, p := range paths {
		if v, ok := delta.ParseVersion(p); ok {
			versions = append(versions, v)
		}
	}
	slices.Sort(versions)
	commits := make([][]byte, len(versions))
	for i, v := range versions {
		if v != int64(i) {
			return delta.State{}, fmt.Errorf("delta log of %s: version %d is missing or the log was compacted", org, i)
		}
		if commits[i], err = a.readBytes(ctx, root+delta.CommitPath(v)); err != nil {
			return delta.State{}, err
		}
	}
	return delta.Replay(commits)
}

// syncDelta makes the organization's log list the parts of its manifests, except those in skip
// (parts about to be deleted, which readers must stop seeing first). It reports whether it committed.
func (a *Archive) syncDelta(ctx context.Context, org string, skip map[string]bool) (bool, error) {
	st, err := a.loadDelta(ctx, org)
	if err != nil {
		return false, err
	}
	manifests, err := a.Store.List(ctx, manifestDir+"archive/org="+org+"/")
	if err != nil {
		return false, err
	}
	root := tableRoot(org)
	var want []delta.File
	for _, mp := range manifests {
		part := partOf(mp)
		if skip[part] || !strings.HasPrefix(part, root) {
			continue
		}
		rel := strings.TrimPrefix(part, root)
		if f, ok := st.Files[rel]; ok { // already listed: parts never change
			want = append(want, f)
			continue
		}
		f, err := a.deltaFile(ctx, mp, rel)
		if err != nil {
			return false, err
		}
		want = append(want, f)
	}
	data, changed, err := delta.Commit(st, uuid.NewSHA1(uuid.NameSpaceURL, []byte("cairn/archive/"+org)).String(), want, a.now())
	if err != nil || !changed {
		return false, err
	}
	return true, a.putBytes(ctx, root+delta.CommitPath(st.Version+1), data)
}

// deltaFile describes a part from its manifest. Parts written before the manifests carried sizes are measured.
func (a *Archive) deltaFile(ctx context.Context, manifest, rel string) (delta.File, error) {
	data, err := a.readBytes(ctx, manifest)
	if err != nil {
		return delta.File{}, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return delta.File{}, fmt.Errorf("%s: %w", manifest, err)
	}
	if m.Bytes == 0 {
		local, err := a.Store.Local(ctx, m.Path)
		if err != nil {
			return delta.File{}, err
		}
		fi, err := os.Stat(local)
		if err != nil {
			return delta.File{}, err
		}
		m.Bytes = fi.Size()
	}
	return delta.File{Path: rel, Size: m.Bytes, Rows: m.Rows, Stats: m.Stats}, nil
}

// syncOrgs brings the logs of orgs up to date after an operation changed the archive. A failure is
// remembered so that CatchUpDelta retries it. Without CAIRN_ARCHIVE_DELTA it does nothing.
func (a *Archive) syncOrgs(ctx context.Context, orgs map[string]bool, skip map[string]bool) error {
	if !a.Delta || a.Store == nil {
		return nil
	}
	var errs []error
	for _, org := range slices.Sorted(maps.Keys(orgs)) {
		if _, err := a.syncDelta(ctx, org, skip); err != nil {
			a.deltaMu.Lock()
			if a.deltaPending == nil {
				a.deltaPending = map[string]bool{}
			}
			a.deltaPending[org] = true
			a.deltaMu.Unlock()
			errs = append(errs, fmt.Errorf("delta log of %s: %w", org, err))
		}
	}
	return errors.Join(errs...)
}

// SyncDelta reconciles the Delta log of one organization, or of all with org "". It returns how many
// logs it changed.
func (a *Archive) SyncDelta(ctx context.Context, org string) (changed int, err error) {
	if a.Store == nil {
		return 0, errors.New("ARCHIVE_TARGET is not set")
	}
	if !a.Delta {
		return 0, errors.New("Delta tables are off: set CAIRN_ARCHIVE_DELTA=true")
	}
	err = a.locked(ctx, func() error {
		orgs := []string{org}
		if org == "" {
			var err error
			if orgs, err = a.archiveOrgs(ctx); err != nil {
				return err
			}
		}
		for _, o := range orgs {
			did, err := a.syncDelta(ctx, o, nil)
			if err != nil {
				return fmt.Errorf("delta log of %s: %w", o, err)
			}
			if did {
				changed++
			}
		}
		return nil
	})
	return changed, err
}

// CatchUpDelta repairs what a crash or a failed sync left behind: once per process every organization,
// afterwards the ones whose last sync failed. It is cheap when nothing is due.
func (a *Archive) CatchUpDelta(ctx context.Context) error {
	if !a.Delta || a.Store == nil {
		return nil
	}
	a.deltaMu.Lock()
	all := !a.deltaCaughtUp
	pending := slices.Sorted(maps.Keys(a.deltaPending))
	a.deltaMu.Unlock()
	if !all && len(pending) == 0 {
		return nil
	}
	err := a.locked(ctx, func() error {
		orgs := pending
		if all {
			var err error
			if orgs, err = a.archiveOrgs(ctx); err != nil {
				return err
			}
		}
		var errs []error
		for _, o := range orgs {
			if _, err := a.syncDelta(ctx, o, nil); err != nil {
				errs = append(errs, fmt.Errorf("delta log of %s: %w", o, err))
				continue
			}
			a.deltaMu.Lock()
			delete(a.deltaPending, o)
			a.deltaMu.Unlock()
		}
		return errors.Join(errs...)
	})
	if err == nil && all {
		a.deltaMu.Lock()
		a.deltaCaughtUp = true
		a.deltaMu.Unlock()
	}
	return err
}
