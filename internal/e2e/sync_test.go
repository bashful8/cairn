//go:build integration

package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/leandrolor/cairn/internal/catalog"
)

const eventsYAML = `events:
  - code: auth.user.registered
    app: shop
    description: A person signed up
    status: active
    attributes:
      email: {pii: true, indexed: true}
    schema:
      type: object
      properties:
        email: {type: string}
`

// Verifies: R-CAT-01, R-CAT-02 through events.yaml
func TestEventsFilePushAndPull(t *testing.T) {
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")
	ctx := context.Background()
	store := &catalog.Store{Pool: w.pool}
	org := w.org("default")

	push := func(file string) string {
		t.Helper()
		changes, err := store.Push(ctx, "cli", org, []byte(file))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(changes, "; ")
	}
	if got := push(eventsYAML); got != "auth.user.registered: version 1 (initial); auth.user.registered: active" {
		t.Fatal(got)
	}
	w.eventually("pushed event accepted", func() bool {
		res := w.send(base, key, `{"code":"auth.user.registered","payload":{"email":"a@b.c"}}`)
		return res["accepted"] == float64(1)
	})
	if got := push(eventsYAML); got != "" {
		t.Fatal("second push changed:", got)
	}

	pulled, err := store.Pull(ctx, org)
	if err != nil {
		t.Fatal(err)
	}
	if got := push(string(pulled)); got != "" {
		t.Fatalf("pushing a pull changed %q:\n%s", got, pulled)
	}

	changed := strings.Replace(eventsYAML, "pii: true, indexed: true", "pii: true", 1) +
		"        plan: {type: string}\n"
	if got := push(changed); got != "auth.user.registered: updated; auth.user.registered: version 2 (compatible)" {
		t.Fatal(got)
	}

	for _, bad := range []string{
		"events:\n  - code: a.b.created\n    colour: red\n",
		strings.Replace(eventsYAML, "status: active", "status: live", 1),
		eventsYAML + strings.TrimPrefix(eventsYAML, "events:\n"),
	} {
		if _, err := store.Push(ctx, "cli", org, []byte(bad)); err == nil {
			t.Errorf("accepted:\n%s", bad)
		}
	}
}
