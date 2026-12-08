//go:build integration

// Package e2e drives the running service over HTTP against real Postgres and NATS.
package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/leandrolor/cairn/internal/catalog"
	"github.com/leandrolor/cairn/internal/ingest"
	"github.com/leandrolor/cairn/internal/platform/app"
	"github.com/leandrolor/cairn/internal/platform/config"
	"github.com/leandrolor/cairn/internal/platform/testenv"
)

const adminToken = "test-admin-token"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type world struct {
	t    *testing.T
	cfg  config.Config
	pool *pgxpool.Pool
}

func newWorld(t *testing.T, tenancy string) *world {
	js := testenv.NATS(t)
	pool := testenv.Postgres(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "DROP SCHEMA IF EXISTS catalog, events, views, ops CASCADE"); err != nil {
		t.Fatal(err)
	}
	_ = js.DeleteStream(ctx, "EVENTS") // may not exist
	_ = js.DeleteStream(ctx, "EVENTS_DLQ")
	cfg := config.Config{
		PostgresURL: testenv.PostgresURL(t), NATSURL: os.Getenv("CAIRN_TEST_NATS_URL"), Tenancy: tenancy,
		DefaultMinTrust: "public", StreamMaxBytes: 8 << 20, AdminTokenHash: ingest.HashToken(adminToken),
		NoSelfTelemetry: true,
	}
	if err := app.Migrate(ctx, cfg, quiet); err != nil {
		t.Fatal(err)
	}
	return &world{t, cfg, pool}
}

// start runs one process in the given mode and returns its base URL and a stop function.
func (w *world) start(mode string) (string, func()) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		w.t.Fatal(err)
	}
	cfg := w.cfg
	cfg.HTTPAddr = ln.Addr().String()
	ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.Serve(ctx, cfg, mode, quiet) }()
	base := "http://" + cfg.HTTPAddr
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		if err := <-done; err != nil {
			w.t.Errorf("serve %s: %v", mode, err)
		}
	}
	w.t.Cleanup(stop)
	w.eventually("healthz", func() bool {
		res, err := http.Get(base + "/healthz")
		if err == nil {
			res.Body.Close()
		}
		return err == nil
	})
	return base, stop
}

func (w *world) eventually(what string, ok func() bool) {
	w.t.Helper()
	for range 200 {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	w.t.Fatalf("timed out waiting for %s", what)
}

func (w *world) call(method, url, token, body string, headers ...string) (int, map[string]any) {
	w.t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		w.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out) // list responses leave out nil
	return res.StatusCode, out
}

func (w *world) must(status int, method, url, token, body string) map[string]any {
	w.t.Helper()
	got, out := w.call(method, url, token, body)
	if got != status {
		w.t.Fatalf("%s %s = %d %v, want %d", method, url, got, out, status)
	}
	return out
}

func (w *world) count(where string, args ...any) (n int) {
	w.t.Helper()
	if err := w.pool.QueryRow(context.Background(), "SELECT count(*) FROM events.events WHERE "+where, args...).Scan(&n); err != nil {
		w.t.Fatal(err)
	}
	return n
}

const orderSchema = `{"type":"object","properties":{"total":{"type":"number"}},"required":["total"]}`

// setup registers an app, a secret key and an active event in org.
func (w *world) setup(base, org string) string {
	o := base + "/admin/v1/orgs/" + org
	w.must(201, "POST", o+"/apps", adminToken, `{"slug":"shop"}`)
	key := w.must(201, "POST", o+"/apps/shop/keys", adminToken, `{"env":"prod","kind":"secret"}`)["key"].(string)
	w.must(201, "POST", o+"/events", adminToken, `{"app":"shop","code":"sales.order.placed","schema":`+orderSchema+`}`)
	w.must(200, "POST", o+"/events/sales.order.placed/status", adminToken, `{"app":"shop","status":"active"}`)
	return key
}

// send retries while the API's catalog cache catches up with the setup.
func (w *world) send(base, key, body string) map[string]any {
	w.t.Helper()
	var status int
	var out map[string]any
	w.eventually("acceptance", func() bool {
		status, out = w.call("POST", base+"/v1/events", key, body)
		return status == 202 && len(out["rejected"].([]any)) == 0
	})
	return out
}

// Verifies: R-ING-01
func TestAcknowledgedEventsSurviveWorkerOutageAndRestart(t *testing.T) {
	w := newWorld(t, "single")
	admin, _ := w.start("admin")
	key := w.setup(admin, "default")
	api, stopAPI := w.start("api")

	// No worker is running: the 202 rests on the broker alone.
	w.send(api, key, `[{"code":"sales.order.placed","payload":{"total":1}},{"code":"sales.order.placed","payload":{"total":2}}]`)
	stopAPI()
	if n := w.count("true"); n != 0 {
		t.Fatalf("stored without a worker: %d", n)
	}

	_, stop := w.start("worker")
	w.eventually("both stored", func() bool { return w.count("true") == 2 })
	stop()

	api, _ = w.start("api")
	w.send(api, key, `{"code":"sales.order.placed","payload":{"total":3}}`)
	w.start("worker")
	w.eventually("third stored", func() bool { return w.count("true") == 3 })
}

// Verifies: R-ING-02, R-ING-04, R-ING-05
func TestRetriesInferenceAndSpoofing(t *testing.T) {
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")

	id := uuid.Must(uuid.NewV7()).String()
	body := `{"code":"sales.order.placed","event_id":"` + id + `","payload":{"total":1},` +
		`"org_id":"` + uuid.NewString() + `","trust":"imported","ip":"8.8.8.8","env":"x","received_at":"2000-01-01T00:00:00Z"}`
	w.send(base, key, body)
	w.send(base, key, body)
	w.send(base, key, `{"code":"sales.order.placed","payload":{"total":2}}`)
	w.eventually("stored", func() bool { return w.count("true") == 2 })

	var trust, env, ip string
	var version int
	var received time.Time
	err := w.pool.QueryRow(context.Background(), `SELECT trust, env, ip, schema_version, received_at
		FROM events.events WHERE event_id=$1`, id).Scan(&trust, &env, &ip, &version, &received)
	if err != nil {
		t.Fatal(err)
	}
	if trust != "signed" || env != "prod" || ip != "127.0.0.0" || version != 1 || received.Year() == 2000 {
		t.Fatalf("server-derived fields: %s %s %s %d %v", trust, env, ip, version, received)
	}
}

// Verifies: R-CAT-01, R-CAT-02, R-CAT-03, R-DX-02
func TestCatalogLifecycleAndViews(t *testing.T) {
	w := newWorld(t, "single")
	base, _ := w.start("all")
	key := w.setup(base, "default")
	o := base + "/admin/v1/orgs/default"
	dev := w.must(201, "POST", o+"/token", adminToken, "")["token"].(string)

	code := func(out map[string]any) string { return out["rejected"].([]any)[0].(map[string]any)["code"].(string) }
	if got := code(w.must(202, "POST", base+"/v1/events", key, `{"code":"sales.order.paid"}`)); got != "unknown_code" {
		t.Fatalf("got %s", got)
	}
	w.must(201, "POST", o+"/events", dev, `{"app":"shop","code":"sales.order.paid","schema":{"type":"object"}}`)
	w.eventually("draft visible", func() bool {
		return code(w.must(202, "POST", base+"/v1/events", key, `{"code":"sales.order.paid"}`)) == "inactive_code"
	})
	w.must(200, "POST", o+"/events/sales.order.paid/status", dev, `{"app":"shop","status":"active"}`)
	w.send(base, key, `{"code":"sales.order.paid"}`)

	v2 := `{"type":"object","properties":{"total":{"type":"number"},"note":{"type":"string"}},"required":["total"]}`
	got := w.must(201, "POST", o+"/events", dev, `{"app":"shop","code":"sales.order.placed","schema":`+v2+`}`)
	if got["version"] != 2.0 || got["compatibility"] != "compatible" {
		t.Fatalf("v2: %v", got)
	}
	got = w.must(201, "POST", o+"/events", dev, `{"app":"shop","code":"sales.order.placed","schema":{"type":"object"}}`)
	if got["compatibility"] != "breaking" {
		t.Fatalf("v3: %v", got)
	}

	w.send(base, key, `{"code":"sales.order.placed","schema_version":1,"payload":{"total":9.5}}`)
	view := pgx.Identifier{"views", catalog.ViewName("default", "shop", "sales.order.placed")}.Sanitize()
	w.eventually("typed row", func() bool {
		var total float64
		err := w.pool.QueryRow(context.Background(), "SELECT total FROM "+view).Scan(&total)
		return err == nil && total == 9.5
	})
	var events []catalog.Event
	events, err := (&catalog.Store{Pool: w.pool}).Events(context.Background(), w.org("default"))
	if err != nil || len(events) != 2 || len(events[1].Versions) != 3 {
		t.Fatalf("list: %+v %v", events, err)
	}

	// An analyst's own view survives new fields and blocks, without half-applying, a change of type.
	if _, err := w.pool.Exec(context.Background(), "CREATE VIEW views.mine AS SELECT total FROM "+view); err != nil {
		t.Fatal(err)
	}
	w.must(201, "POST", o+"/events", dev, `{"app":"shop","code":"sales.order.placed",
		"schema":{"type":"object","properties":{"total":{"type":["number","null"]},"coupon":{"type":"string"}}}}`)
	if _, err := w.pool.Exec(context.Background(), "SELECT coupon, total + 1 FROM "+view); err != nil {
		t.Fatal(err)
	}
	refused := w.must(409, "POST", o+"/events", dev, `{"app":"shop","code":"sales.order.placed",
		"schema":{"type":"object","properties":{"total":{"type":"string"}}}}`)
	if !strings.Contains(refused["error"].(string), "views.mine") {
		t.Fatal(refused)
	}
	events, err = (&catalog.Store{Pool: w.pool}).Events(context.Background(), w.org("default"))
	if err != nil || len(events[1].Versions) != 4 {
		t.Fatalf("refused version was saved: %+v %v", events, err)
	}

	// A view rebuilt from the catalog, as restore does, has the same columns in the same order.
	columns := func() (c string) {
		if err := w.pool.QueryRow(context.Background(), `SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute
			WHERE attrelid=to_regclass($1) AND attnum>0`, view).Scan(&c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	grown := columns()
	if _, err := w.pool.Exec(context.Background(), "DROP VIEW views.mine, "+view); err != nil {
		t.Fatal(err)
	}
	if err := (&catalog.Store{Pool: w.pool}).RefreshAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := columns(); got != grown {
		t.Fatalf("columns: %s, then %s", grown, got)
	}
}

// Verifies: R-CAT-03 — codes that differ only in "." and "_" cannot take over each other's view.
func TestViewNameCollisionRefused(t *testing.T) {
	w := newWorld(t, "multi")
	base, _ := w.start("admin")
	w.must(201, "POST", base+"/admin/v1/orgs", adminToken, `{"slug":"a-b"}`)
	w.must(409, "POST", base+"/admin/v1/orgs", adminToken, `{"slug":"a_b"}`)
	w.must(400, "POST", base+"/admin/v1/orgs", adminToken, `{"slug":"a_"}`)
	events := base + "/admin/v1/orgs/a-b/events"
	define := func(want int, code string) map[string]any {
		return w.must(want, "POST", events, adminToken, `{"code":"`+code+`","schema":{"type":"object"}}`)
	}
	status := func(code, to string) {
		w.must(200, "POST", events+"/"+code+"/status", adminToken, `{"status":"`+to+`"}`)
	}
	define(201, "sales.order_item.added")
	status("sales.order_item.added", "active")
	if got := define(409, "sales.order.item_added"); !strings.Contains(got["error"].(string), "sales.order_item.added") {
		t.Fatal(got)
	}
	view := pgx.Identifier{"views", catalog.ViewName("a-b", "", "sales.order_item.added")}.Sanitize()
	if _, err := w.pool.Exec(context.Background(), "SELECT payload FROM "+view); err != nil {
		t.Fatal(err)
	}
	// Once retired, the name is free; the retired event never takes the view with it again.
	status("sales.order_item.added", "deprecated")
	status("sales.order_item.added", "retired")
	define(201, "sales.order.item_added")
	status("sales.order.item_added", "active")
	if err := (&catalog.Store{Pool: w.pool}).RefreshAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := w.pool.Exec(context.Background(), "SELECT payload FROM "+view); err != nil {
		t.Fatal(err)
	}
}

func (w *world) org(slug string) catalog.Org {
	o, err := (&catalog.Store{Pool: w.pool}).Org(context.Background(), slug)
	if err != nil {
		w.t.Fatal(err)
	}
	return o
}

// Verifies: R-TEN-01, R-SEC-01
func TestTenantIsolationAndAuthz(t *testing.T) {
	w := newWorld(t, "multi")
	base, _ := w.start("all")
	devs := map[string]string{}
	for _, org := range []string{"acme", "globex"} {
		w.must(201, "POST", base+"/admin/v1/orgs", adminToken, `{"slug":"`+org+`"}`)
		devs[org] = w.must(201, "POST", base+"/admin/v1/orgs/"+org+"/token", adminToken, "")["token"].(string)
		key := w.setup(base, org)
		w.send(base, key, `{"code":"sales.order.placed","payload":{"total":1}}`)
		w.must(401, "GET", base+"/admin/v1/orgs/"+org+"/events", key, "")
	}
	w.eventually("stored", func() bool { return w.count("true") == 2 })

	acme := base + "/admin/v1/orgs/acme"
	w.must(200, "GET", acme+"/events", devs["acme"], "")
	w.must(403, "GET", acme+"/events", devs["globex"], "")
	w.must(403, "POST", acme+"/apps", devs["acme"], `{"slug":"x"}`)
	w.must(401, "POST", base+"/admin/v1/orgs", devs["acme"], `{"slug":"x"}`)
	w.must(401, "GET", acme+"/events", "nope", "")

	ctx := context.Background()
	err := catalog.AsOrg(ctx, w.pool, w.org("acme").ID, func(tx pgx.Tx) error {
		for _, from := range []string{
			"events.events", "catalog.applications", "catalog.event_definitions",
			pgx.Identifier{"views", catalog.ViewName("acme", "shop", "sales.order.placed")}.Sanitize(),
		} {
			var n int
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+from).Scan(&n); err != nil {
				return err
			}
			if n != 1 {
				t.Errorf("%s: acme sees %d rows", from, n)
			}
		}
		var n int
		other := pgx.Identifier{"views", catalog.ViewName("globex", "shop", "sales.order.placed")}.Sanitize()
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+other).Scan(&n); err != nil {
			return err
		}
		if n != 0 {
			t.Errorf("acme reads %d globex rows through its view", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Verifies: R-SEC-02, R-ING-06
func TestTrustLevelsAndOverload(t *testing.T) {
	w := newWorld(t, "single")
	w.cfg.StreamMaxBytes = 1 << 20
	w.cfg.RateLimitIP = 1
	base, _ := w.start("admin")
	secret := w.setup(base, "default")
	o := base + "/admin/v1/orgs/default"
	issued := w.must(201, "POST", o+"/apps/shop/keys", adminToken, `{"env":"prod","kind":"public","origins":["https://ok.example"]}`)
	public, signing := issued["key"].(string), issued["signing_secret"].(string)
	w.must(201, "POST", o+"/events", adminToken, `{"app":"shop","code":"web.page.viewed","public":true,"min_trust":"delegated","schema":{"type":"object"}}`)
	w.must(200, "POST", o+"/events/web.page.viewed/status", adminToken, `{"app":"shop","status":"active"}`)
	api, _ := w.start("api")

	view := `{"code":"web.page.viewed","actor_id":"spoofed"}`
	rejected := func(out map[string]any) string { return out["rejected"].([]any)[0].(map[string]any)["code"].(string) }
	if _, out := w.call("POST", api+"/v1/events", public, view); rejected(out) != "trust_too_low" {
		t.Fatalf("anonymous public: %v", out)
	}
	if _, out := w.call("POST", api+"/v1/events", public, `{"code":"sales.order.placed","payload":{"total":1}}`); rejected(out) != "not_public" {
		t.Fatalf("private event: %v", out)
	}
	if status, _ := w.call("POST", api+"/v1/events", public, view, "Origin", "https://evil.example"); status != 403 {
		t.Fatalf("origin: %d", status)
	}
	if status, _ := w.call("POST", api+"/v1/events", public, view, "X-Cairn-Delegated", "a.b"); status != 401 {
		t.Fatalf("forged token: %d", status)
	}
	if status, _ := w.call("POST", api+"/v1/events", secret, view, "X-Cairn-Signature", "00"); status != 401 {
		t.Fatalf("bad hmac: %d", status)
	}
	token := ingest.MintDelegated(signing, "user-7", time.Now().Add(time.Minute))
	status, out := w.call("POST", api+"/v1/events", public, view, "X-Cairn-Delegated", token)
	if status != 202 || out["accepted"] != 1.0 {
		t.Fatalf("delegated: %d %v", status, out)
	}

	// The per-IP bucket (burst 500) is exhausted by a large batch.
	batch := "[" + strings.TrimSuffix(strings.Repeat(view+",", 500), ",") + "]"
	if status, _ := w.call("POST", api+"/v1/events", public, batch); status != 429 {
		t.Fatalf("rate limit: %d", status)
	}

	// With no worker the 1 MiB stream fills and the API must refuse, not buffer.
	big := `{"code":"sales.order.placed","payload":{"total":1,"pad":"` + strings.Repeat("x", 30_000) + `"}}`
	full := false
	for range 60 {
		if status, _ := w.call("POST", api+"/v1/events", secret, big); status == 503 {
			full = true
			break
		}
	}
	if !full {
		t.Fatal("no 503 from a full stream")
	}

	w.start("worker")
	w.eventually("delegated actor stored", func() bool {
		return w.count("actor_id='user-7' AND trust='delegated'") == 1
	})
}
