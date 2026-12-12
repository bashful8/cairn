package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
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

// loadDelta replays the organization's log. Commits never change, so a state kept from an earlier call is
// extended with the commits written since instead of reading the whole log again.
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
	for i, v := range versions {
		if v != int64(i) {
			return delta.State{}, fmt.Errorf("delta log of %s: version %d is missing or the log was compacted", org, i)
		}
	}
	a.deltaMu.Lock()
	st, ok := a.deltaStates[org]
	a.deltaMu.Unlock()
	if !ok || st.Version >= int64(len(versions)) { // nothing kept, or the log is shorter than what was kept
		st = delta.State{Version: -1}
	}
	var commits [][]byte
	for v := st.Version + 1; v < int64(len(versions)); v++ {
		data, err := a.readBytes(ctx, root+delta.CommitPath(v))
		if err != nil {
			return delta.State{}, err
		}
		commits = append(commits, data)
	}
	if st, err = delta.Extend(st, commits...); err != nil {
		return delta.State{}, err
	}
	a.keepDelta(org, st)
	return st, nil
}

func (a *Archive) keepDelta(org string, st delta.State) {
	a.deltaMu.Lock()
	defer a.deltaMu.Unlock()
	if a.deltaStates == nil {
		a.deltaStates = map[string]delta.State{}
	}
	a.deltaStates[org] = st
}

// syncDelta makes the organization's log list the parts of its manifests, except those in skip
// (parts about to be deleted, which readers must stop seeing first). It returns the table as it is now
// and whether it committed.
func (a *Archive) syncDelta(ctx context.Context, org string, skip map[string]bool) (delta.State, bool, error) {
	st, err := a.loadDelta(ctx, org)
	if err != nil {
		return st, false, err
	}
	manifests, err := a.Store.List(ctx, manifestDir+"archive/org="+org+"/")
	if err != nil {
		return st, false, err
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
			return st, false, err
		}
		want = append(want, f)
	}
	data, changed, err := delta.Commit(st, uuid.NewSHA1(uuid.NameSpaceURL, []byte("cairn/archive/"+org)).String(), want, a.now())
	if err != nil || !changed {
		return st, false, err
	}
	if err := a.putBytes(ctx, root+delta.CommitPath(st.Version+1), data); err != nil {
		return st, false, err
	}
	next, err := delta.Extend(st, data)
	if err != nil {
		return st, true, err
	}
	a.keepDelta(org, next)
	return next, true, nil
}

// checkpointer writes the Parquet file of a checkpoint; DuckDB does, and a build without it has no archive.
type checkpointer interface {
	Checkpoint(ctx context.Context, local string, actions []byte) error
}

// lastCheckpoint is the version of the organization's latest checkpoint, or -1.
func (a *Archive) lastCheckpoint(ctx context.Context, org string) (int64, error) {
	p := tableRoot(org) + delta.LastCheckpointPath
	found, err := a.Store.List(ctx, p)
	if err != nil || !slices.Contains(found, p) {
		return -1, err
	}
	data, err := a.readBytes(ctx, p)
	if err != nil {
		return -1, err
	}
	return delta.ParseLastCheckpoint(data)
}

// checkpointIfDue writes a checkpoint of st when CheckpointEvery commits have passed since the last one.
// The log is complete without it, so a failure costs readers speed only; a later sync tries again.
func (a *Archive) checkpointIfDue(ctx context.Context, org string, st delta.State) error {
	cp, ok := a.Codec.(checkpointer)
	if !ok || st.Version < delta.CheckpointEvery-1 {
		return nil
	}
	last, err := a.lastCheckpoint(ctx, org)
	if err != nil || st.Version-last < delta.CheckpointEvery {
		return err
	}
	actions, n, err := delta.CheckpointActions(st)
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "cairn-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	local := filepath.Join(tmp, "checkpoint.parquet")
	if err := cp.Checkpoint(ctx, local, actions); err != nil {
		return err
	}
	root := tableRoot(org)
	if err := a.Store.Put(ctx, root+delta.CheckpointPath(st.Version), local); err != nil {
		return err
	}
	// The pointer comes last: until it moves, readers use the previous checkpoint.
	return a.putBytes(ctx, root+delta.LastCheckpointPath, delta.LastCheckpoint(st.Version, n))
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

var errCheckpoint = errors.New("checkpoint failed")

// syncOrgs brings the logs of orgs up to date after an operation changed the archive. A failure is
// remembered so that CatchUpDelta retries it. Without CAIRN_ARCHIVE_DELTA it does nothing.
func (a *Archive) syncOrgs(ctx context.Context, orgs map[string]bool, skip map[string]bool) error {
	if !a.Delta || a.Store == nil {
		return nil
	}
	var errs []error
	for _, org := range slices.Sorted(maps.Keys(orgs)) {
		st, _, err := a.syncDelta(ctx, org, skip)
		if err != nil {
			errs = append(errs, fmt.Errorf("delta log of %s: %w", org, err))
		} else if skip == nil && a.checkpointIfDue(ctx, org, st) != nil {
			err = errCheckpoint // retried by CatchUpDelta; not an error of the operation that got us here
		}
		if err != nil {
			a.deltaMu.Lock()
			if a.deltaPending == nil {
				a.deltaPending = map[string]bool{}
			}
			a.deltaPending[org] = true
			a.deltaMu.Unlock()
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
			st, did, err := a.syncDelta(ctx, o, nil)
			if err != nil {
				return fmt.Errorf("delta log of %s: %w", o, err)
			}
			if did {
				changed++
			}
			if err := a.checkpointIfDue(ctx, o, st); err != nil {
				return fmt.Errorf("checkpoint of %s: %w", o, err)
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
			st, _, err := a.syncDelta(ctx, o, nil)
			if err == nil {
				if err = a.checkpointIfDue(ctx, o, st); err != nil {
					err = fmt.Errorf("checkpoint: %w", err)
				}
			}
			if err != nil {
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

// DeltaOrg is how far one organization's Delta log is from its manifests.
type DeltaOrg struct {
	Version int64 `json:"version"` // latest commit, -1 when there is no log
	Files   int   `json:"files"`   // parts the log lists
	Parts   int   `json:"parts"`   // parts the manifests describe
	// Checkpoint is the version of the latest checkpoint, -1 if none yet (readers replay from the start).
	Checkpoint int64 `json:"checkpoint"`
}

// InSync reports whether readers of the table see every part.
func (d DeltaOrg) InSync() bool { return d.Files == d.Parts }

// DeltaStatus reads each organization's log and manifests without changing them. It returns nil when
// Delta tables are off. Parts are counted, not compared by name: a log that lists the right number of
// parts is what an operator needs to know, and `delta-sync` repairs the rest.
func (a *Archive) DeltaStatus(ctx context.Context) (map[string]DeltaOrg, error) {
	if !a.Delta || a.Store == nil {
		return nil, nil
	}
	orgs, err := a.archiveOrgs(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]DeltaOrg, len(orgs))
	for _, org := range orgs {
		st, err := a.loadDelta(ctx, org)
		if err != nil {
			return nil, fmt.Errorf("delta log of %s: %w", org, err)
		}
		manifests, err := a.Store.List(ctx, manifestDir+"archive/org="+org+"/")
		if err != nil {
			return nil, err
		}
		cp, err := a.lastCheckpoint(ctx, org)
		if err != nil {
			return nil, fmt.Errorf("delta log of %s: %w", org, err)
		}
		out[org] = DeltaOrg{Version: st.Version, Files: len(st.Files), Parts: len(manifests), Checkpoint: cp}
	}
	return out, nil
}
