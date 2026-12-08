//go:build integration

package testenv

import (
	"context"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

func TestPostgresReusesDatabase(t *testing.T) {
	ctx := context.Background()
	if _, err := Postgres(t).Exec(ctx, "CREATE TABLE keep (a int)"); err != nil {
		t.Fatal(err)
	}
	if _, err := Postgres(t).Exec(ctx, "SELECT * FROM keep"); err != nil {
		t.Fatal(err)
	}
}

func TestNATSAndName(t *testing.T) {
	t.Setenv("CAIRN_TEST_STREAM_PREFIX", "t.x")
	name := Name(t, "EVENTS")
	if name != "t_x_TestNATSAndName_EVENTS" {
		t.Fatalf("name %q", name)
	}
	js, ctx := NATS(t), context.Background()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Storage: jetstream.MemoryStorage}); err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteStream(ctx, name); err != nil {
		t.Fatal(err)
	}
}
