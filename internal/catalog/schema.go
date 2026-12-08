// Package catalog manages event definitions, keys and tokens.
package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/leandrolor/cairn/internal/domain"
)

type noLoader struct{}

// Load refuses external references: schemas must be self-contained (no file or network reads).
func (noLoader) Load(url string) (any, error) {
	return nil, errors.New("external $ref is not allowed: " + url)
}

type validator struct{ s *jsonschema.Schema }

// Compile parses a JSON Schema document.
func Compile(schema []byte) (domain.Validator, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		return nil, fmt.Errorf("%w schema: %v", domain.ErrInvalid, err)
	}
	if _, ok := doc.(map[string]any); !ok {
		return nil, fmt.Errorf("%w schema: must be an object", domain.ErrInvalid)
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(noLoader{})
	if err := c.AddResource("urn:cairn:schema", doc); err != nil {
		return nil, fmt.Errorf("%w schema: %v", domain.ErrInvalid, err)
	}
	s, err := c.Compile("urn:cairn:schema")
	if err != nil {
		return nil, fmt.Errorf("%w schema: %v", domain.ErrInvalid, err)
	}
	return validator{s}, nil
}

func (v validator) Validate(payload []byte) error {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	if err := v.s.Validate(doc); err != nil {
		// Drop the first line, which only names the internal schema URL.
		_, detail, found := strings.Cut(err.Error(), "\n")
		if !found {
			return err
		}
		return errors.New("payload does not match schema: " + strings.TrimSpace(detail))
	}
	return nil
}

type shape struct {
	Properties map[string]map[string]any `json:"properties"`
	Required   []string                  `json:"required"`
	rest       map[string]any
}

func parseShape(b []byte) (shape, error) {
	var s shape
	if err := json.Unmarshal(b, &s); err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s.rest); err != nil {
		return s, err
	}
	for _, k := range []string{"properties", "required", "title", "description", "$schema"} {
		delete(s.rest, k)
	}
	for _, p := range s.Properties {
		delete(p, "title")
		delete(p, "description")
	}
	return s, nil
}

// Classify reports whether next is "compatible" with prev: every payload valid before stays valid
// and no field disappears. It is conservative: any change it cannot prove safe is "breaking".
func Classify(prev, next []byte) (string, error) {
	a, err := parseShape(prev)
	if err != nil {
		return "", err
	}
	b, err := parseShape(next)
	if err != nil {
		return "", err
	}
	const breaking, compatible = "breaking", "compatible"
	if !reflect.DeepEqual(a.rest, b.rest) {
		return breaking, nil
	}
	for _, r := range b.Required {
		if !slices.Contains(a.Required, r) {
			return breaking, nil
		}
	}
	for name, old := range a.Properties {
		if now, ok := b.Properties[name]; !ok || !reflect.DeepEqual(old, now) {
			return breaking, nil
		}
	}
	// A new constrained property can reject payloads that were free to use that name before.
	if a.rest["additionalProperties"] != false {
		for name, p := range b.Properties {
			if _, ok := a.Properties[name]; !ok && len(p) > 0 && !onlyType(p) {
				return breaking, nil
			}
		}
	}
	return compatible, nil
}

// onlyType reports a plain optional typed field, which cairn treats as additive by convention.
func onlyType(p map[string]any) bool {
	_, ok := p["type"]
	return ok && len(p) == 1
}
