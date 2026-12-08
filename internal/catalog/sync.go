package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"

	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"

	"github.com/leandrolor/cairn/internal/domain"
)

// File is the events.yaml document that `cairn push` and `cairn pull` exchange.
type File struct {
	Events []FileEvent `yaml:"events"`
}

// FileEvent declares one event: its flags and the latest schema.
type FileEvent struct {
	Code        string                   `yaml:"code"`
	App         string                   `yaml:"app,omitempty"` // empty: shared by the whole org
	Description string                   `yaml:"description,omitempty"`
	Status      string                   `yaml:"status,omitempty"` // empty: leave as it is (new events: draft)
	Public      bool                     `yaml:"public,omitempty"`
	MinTrust    string                   `yaml:"min_trust,omitempty"`
	Attributes  map[string]FileAttribute `yaml:"attributes,omitempty"`
	Schema      map[string]any           `yaml:"schema"`
}

// FileAttribute flags a payload field.
type FileAttribute struct {
	PII     bool `yaml:"pii,omitempty"`
	Indexed bool `yaml:"indexed,omitempty"`
}

// Pull renders an organization's catalog as events.yaml.
func (s *Store) Pull(ctx context.Context, org Org) ([]byte, error) {
	events, err := s.Events(ctx, org)
	if err != nil {
		return nil, err
	}
	f := File{Events: []FileEvent{}}
	for _, e := range events {
		fe := FileEvent{Code: e.Code, App: e.App, Description: e.Description, Status: e.Status,
			Public: e.Public, MinTrust: e.MinTrust}
		if err := json.Unmarshal(e.Versions[len(e.Versions)-1].Schema, &fe.Schema); err != nil {
			return nil, fmt.Errorf("%s: %w", e.Code, err)
		}
		for name, a := range e.Attributes {
			if fe.Attributes == nil {
				fe.Attributes = map[string]FileAttribute{}
			}
			fe.Attributes[name] = FileAttribute(a)
		}
		f.Events = append(f.Events, fe)
	}
	return yaml.Marshal(f)
}

// parseFile reads events.yaml and rejects it as a whole when any entry is malformed.
func parseFile(data []byte) (File, []json.RawMessage, error) {
	var f File
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return f, nil, fmt.Errorf("%w: %v", domain.ErrInvalid, err)
	}
	schemas := make([]json.RawMessage, len(f.Events))
	seen := map[string]bool{}
	for i, e := range f.Events {
		key := e.App + "/" + e.Code
		if seen[key] {
			return f, nil, fmt.Errorf("%w: %s is declared twice", domain.ErrInvalid, e.Code)
		}
		seen[key] = true
		if _, ok := transitions[e.Status]; e.Status != "" && !ok {
			return f, nil, fmt.Errorf("%w: %s: unknown status %q", domain.ErrInvalid, e.Code, e.Status)
		}
		raw, err := json.Marshal(e.Schema)
		if err == nil {
			_, err = Compile(raw)
		}
		if err != nil {
			return f, nil, fmt.Errorf("%s: %w", e.Code, err)
		}
		schemas[i] = raw
	}
	return f, schemas, nil
}

func sameJSON(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// Push makes the catalog match events.yaml and reports what changed. Events absent from the file are
// left alone. Each change is committed on its own, so a failed push can be fixed and run again.
func (s *Store) Push(ctx context.Context, actor string, org Org, data []byte) ([]string, error) {
	f, schemas, err := parseFile(data)
	if err != nil {
		return nil, err
	}
	current, err := s.Events(ctx, org)
	if err != nil {
		return nil, err
	}
	have := map[string]Event{}
	for _, e := range current {
		have[e.App+"/"+e.Code] = e
	}
	changes := []string{}
	for i, e := range f.Events {
		attrs := map[string]Attribute{}
		for name, a := range e.Attributes {
			attrs[name] = Attribute(a)
		}
		old, exists := have[e.App+"/"+e.Code]
		status := old.Status
		draft := Draft{App: e.App, Code: e.Code, Description: e.Description, Public: e.Public,
			MinTrust: e.MinTrust, Schema: schemas[i], Attributes: attrs}

		if exists && (old.Description != e.Description || old.Public != e.Public ||
			old.MinTrust != e.MinTrust || !maps.Equal(old.Attributes, attrs)) {
			if err := s.update(ctx, actor, org, draft); err != nil {
				return changes, fmt.Errorf("%s: %w", e.Code, err)
			}
			changes = append(changes, e.Code+": updated")
		}
		if !exists || !sameJSON(old.Versions[len(old.Versions)-1].Schema, schemas[i]) {
			v, err := s.Propose(ctx, actor, org, draft)
			if err != nil {
				return changes, fmt.Errorf("%s: %w", e.Code, err)
			}
			changes = append(changes, fmt.Sprintf("%s: version %d (%s)", e.Code, v.Version, v.Compatibility))
			if !exists {
				status = "draft"
			}
		}
		if e.Status != "" && e.Status != status {
			steps := []string{e.Status}
			// An event is only deprecated after being active.
			if status == "draft" && e.Status == "deprecated" {
				steps = []string{"active", "deprecated"}
			}
			for _, to := range steps {
				if err := s.SetStatus(ctx, actor, org, e.App, e.Code, to); err != nil {
					return changes, fmt.Errorf("%s: %w", e.Code, err)
				}
				changes = append(changes, e.Code+": "+to)
			}
		}
	}
	return changes, nil
}

// update replaces the flags of an existing event; attributes absent from d lose theirs.
func (s *Store) update(ctx context.Context, actor string, org Org, d Draft) error {
	return s.change(ctx, org.ID, actor, "event.update", d.App+"/"+d.Code, func(tx pgx.Tx) error {
		id, _, err := find(ctx, tx, org.ID, d.App, d.Code)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE catalog.event_definitions SET description=$2, public=$3, min_trust=nullif($4,'')
			WHERE id=$1`, id, d.Description, d.Public, d.MinTrust)
		if err != nil {
			return err
		}
		keep := slices.AppendSeq([]string{}, maps.Keys(d.Attributes))
		_, err = tx.Exec(ctx, "DELETE FROM catalog.schema_attributes WHERE definition_id=$1 AND NOT (name = ANY($2))", id, keep)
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
		return refreshView(ctx, tx, org, id)
	})
}
