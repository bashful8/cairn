package catalog

import (
	"strings"
	"testing"
)

// Verifies: R-CAT-02
func TestClassify(t *testing.T) {
	base := `{"type":"object","properties":{"a":{"type":"string"}},"required":["a"]}`
	for next, want := range map[string]string{
		base: "compatible",
		`{"type":"object","properties":{"a":{"type":"string","description":"d"},"b":{"type":"number"}},"required":["a"]}`: "compatible",
		`{"type":"object","properties":{"a":{"type":"string"}}}`:                                                          "compatible",
		`{"type":"object","properties":{"a":{"type":"number"}},"required":["a"]}`:                                         "breaking",
		`{"type":"object","properties":{},"required":[]}`:                                                                 "breaking",
		`{"type":"object","properties":{"a":{"type":"string"},"b":{}},"required":["a","b"]}`:                              "breaking",
		`{"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string","maxLength":1}},"required":["a"]}`:     "breaking",
		`{"type":"object","additionalProperties":false,"properties":{"a":{"type":"string"}},"required":["a"]}`:            "breaking",
	} {
		if got, err := Classify([]byte(base), []byte(next)); err != nil || got != want {
			t.Errorf("%s: %s %v, want %s", next, got, err, want)
		}
	}
}

// Verifies: R-ING-03
func TestCompile(t *testing.T) {
	v, err := Compile([]byte(`{"type":"object","required":["total"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Validate([]byte(`{"total":1}`)); err != nil {
		t.Error(err)
	}
	if err := v.Validate([]byte(`{}`)); err == nil || !strings.Contains(err.Error(), "total") {
		t.Errorf("message should name the field: %v", err)
	}
	for _, bad := range []string{`x`, `1`, `{"type":7}`, `{"$ref":"file:///etc/passwd"}`, `{"$ref":"https://example.com/s"}`} {
		if _, err := Compile([]byte(bad)); err == nil {
			t.Errorf("%s: want error", bad)
		}
	}
}

func TestViewName(t *testing.T) {
	if got := ViewName("acme", "", "a.b.c"); got != "acme__shared__a_b_c" {
		t.Error(got)
	}
	if got := ViewName("acme", "shop", strings.Repeat("x", 90)); len(got) != maxIdent {
		t.Error(len(got))
	}
}
