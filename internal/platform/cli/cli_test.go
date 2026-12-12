package cli

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	ok := map[string]Command{
		"serve":               {Name: "serve", Mode: "all"},
		"serve --mode=api":    {Name: "serve", Mode: "api"},
		"serve --mode worker": {Name: "serve", Mode: "worker"},
		"serve -mode=admin":   {Name: "serve", Mode: "admin"},
		"migrate":             {Name: "migrate"},
		"version":             {Name: "version"},
	}
	for in, want := range ok {
		got, err := Parse(strings.Fields(in))
		if err != nil || got != want {
			t.Errorf("Parse(%q) = %+v, %v; want %+v", in, got, err, want)
		}
	}

	for _, in := range []string{
		"bogus", "serve --mode=x", "serve --mode=", "serve --port=1",
		"serve extra", "migrate --mode=api", "version now",
	} {
		if _, err := Parse(strings.Fields(in)); err == nil {
			t.Errorf("Parse(%q): want error", in)
		}
	}
}

func TestParseNoArgsShowsUsage(t *testing.T) {
	_, err := Parse(nil)
	if err == nil || !strings.Contains(err.Error(), Usage()) {
		t.Fatalf("want error with usage, got %v", err)
	}
}

func TestParseOperatorCommands(t *testing.T) {
	got, err := Parse([]string{"subject", "purge", "--org=acme", "u1"})
	if err != nil || got.Action != "purge" || got.Org != "acme" || got.Arg != "u1" {
		t.Fatalf("%+v %v", got, err)
	}
	got, err = Parse([]string{"import", "--app", "shop", "f.ndjson"})
	if err != nil || got.App != "shop" || got.Env != "prod" || got.Org != "default" || got.Arg != "f.ndjson" {
		t.Fatalf("%+v %v", got, err)
	}
	got, err = Parse([]string{"delta-sync"})
	if err != nil || got.Name != "delta-sync" || got.Org != "" { // no org: all of them
		t.Fatalf("%+v %v", got, err)
	}
	if got, err = Parse([]string{"delta-sync", "--org=acme"}); err != nil || got.Org != "acme" {
		t.Fatalf("%+v %v", got, err)
	}
	got, err = Parse([]string{"dlq", "discard", "--org=acme", "--seq=7", "--yes"})
	if err != nil || got.Action != "discard" || got.Org != "acme" || got.Seq != 7 || !got.Yes {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err = Parse([]string{"dlq", "discard"}); err != nil || got.Seq != 0 || got.Yes { // dry run by default
		t.Fatalf("%+v %v", got, err)
	}
	for _, in := range []string{"dlq list --yes", "dlq replay --seq=3", "subject", "subject drop x", "dlq", "dlq drop", "query", "import f", "bench --rate=0 a.b.c", "export now"} {
		if _, err := Parse(strings.Fields(in)); err == nil {
			t.Errorf("Parse(%q): want error", in)
		}
	}
}
