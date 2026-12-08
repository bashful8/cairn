package main

import (
	"context"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	env := map[string]string{"CAIRN_PG_URL": "postgres://%zz", "CAIRN_NATS_URL": "nats://x"}
	cases := []struct {
		args     string
		env      map[string]string
		code     int
		out, err string
	}{
		{"version", nil, 0, "cairn dev (none)\n", ""},
		{"", nil, 2, "", "Usage:"},
		{"serve", nil, 1, "", "CAIRN_PG_URL"},
		{"migrate", env, 1, "", "migrate failed"},
		{"serve", env, 1, "", "serve failed"},
	}
	for _, c := range cases {
		var out, errOut strings.Builder
		code := run(context.Background(), strings.Fields(c.args), func(k string) string { return c.env[k] }, &out, &errOut)
		if code != c.code || out.String() != c.out || !strings.Contains(errOut.String(), c.err) {
			t.Errorf("run(%q) = %d, %q, %q", c.args, code, out.String(), errOut.String())
		}
	}
}
