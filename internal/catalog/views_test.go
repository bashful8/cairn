package catalog

import (
	"strings"
	"testing"
)

// Verifies: R-CAT-03
func TestViewGeneration(t *testing.T) {
	for typ, cast := range map[string]string{
		"number": "::numeric", "integer": "::numeric", "boolean": "::boolean", "object": "payload->", "string": "payload->>",
	} {
		if got := column("f", typ); !strings.Contains(got, cast) {
			t.Errorf("%s: %s", typ, got)
		}
	}
	if got := column("it's", "string"); got != "payload->>'it''s'" {
		t.Errorf("quoting: %s", got)
	}
	if got := typeName([]any{"null", "boolean"}); got != "boolean" {
		t.Errorf("nullable: %q", got)
	}
	if got := typeName([]any{"string", "number"}); got != "" {
		t.Errorf("mixed: %q", got)
	}
	if got := ViewName("acme-co", "", "sales.order.placed"); got != "acme_co__shared__sales_order_placed" {
		t.Errorf("name: %s", got)
	}
	long := strings.Repeat("a", 60)
	a, b := ViewName("o", "x", long+".b.c"), ViewName("o", "x", long+".b.d")
	if len(a) != maxIdent || a == b {
		t.Errorf("long names: %s %s", a, b)
	}
}
