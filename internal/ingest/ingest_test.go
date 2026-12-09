package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

type schema struct{ err error }

func (s schema) Validate([]byte) error { return s.err }

type fakeCatalog struct{ key domain.Key }

func (f fakeCatalog) Key(h string) (domain.Key, bool) { return f.key, h == HashToken("k") }

func (f fakeCatalog) Definition(_, _ uuid.UUID, code string) (domain.Definition, bool) {
	d := domain.Definition{Code: code, Status: "active", Latest: 2,
		Schemas: map[int]domain.Validator{1: schema{}, 2: schema{}}}
	switch code {
	case "a.b.missing":
		return d, false
	case "a.b.draft":
		d.Status = "draft"
	case "a.b.invalid":
		d.Schemas[2] = schema{errors.New("total is required")}
	case "a.b.signed":
		d.MinTrust = "signed"
	}
	return d, true
}

type publisher struct {
	got []*domain.Event
	err error
}

func (p *publisher) Publish(_ context.Context, e []*domain.Event) error {
	p.got = append(p.got, e...)
	return p.err
}

var now = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

func process(t *testing.T, pub *publisher, trust string, public bool, items ...string) Result {
	t.Helper()
	raws := make([]json.RawMessage, len(items))
	for i, s := range items {
		raws[i] = json.RawMessage(s)
	}
	req := &Request{Key: domain.Key{Public: public}, Trust: trust, Now: now}
	res, err := New(fakeCatalog{}, pub, "public").Process(context.Background(), req, raws)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Verifies: R-ING-03
func TestRejectionCodes(t *testing.T) {
	cases := map[string]string{
		`{"code":"a.b.missing"}`:                                                         UnknownCode,
		`{"code":"a.b.draft"}`:                                                           InactiveCode,
		`{"code":"a.b.invalid"}`:                                                         SchemaInvalid,
		`{"code":"a.b.ok","schema_version":9}`:                                           VersionUnknown,
		`{"code":"a.b.ok","occurred_at":"2000-01-01T00:00:00Z"}`:                         TimeOutOfWindow,
		`{"code":"a.b.ok","occurred_at":"2026-12-07T12:06:00Z"}`:                         TimeOutOfWindow,
		`{"code":"a.b.ok","payload":{"x":"` + strings.Repeat("y", MaxEventBytes) + `"}}`: TooLarge,
		`{"code":"a.b.ok","actor_id":"` + strings.Repeat("y", 600) + `"}`:                TooLarge,
		`{"code":"a.b.signed"}`:                                                          TrustTooLow,
		`{}`:                                                                             SchemaInvalid,
		`7`:                                                                              SchemaInvalid,
		`{"code":"a.b.ok","event_id":"nope"}`:                                            SchemaInvalid,
		`{"code":"a.b.ok","payload":[1]}`:                                                SchemaInvalid,
		`{"code":"a.b.ok","payload":{"x":["\u0000"]}}`:                                   SchemaInvalid,
	}
	for in, want := range cases {
		res := process(t, &publisher{}, "public", false, `{"code":"a.b.ok"}`, in)
		if res.Accepted != 1 || len(res.Rejected) != 1 || res.Rejected[0].Code != want ||
			res.Rejected[0].Index != 1 || res.Rejected[0].Message == "" {
			t.Errorf("%.80s: got %+v, want %s", in, res.Rejected, want)
		}
	}
	res := process(t, &publisher{}, "public", true, `{"code":"a.b.ok"}`)
	if len(res.Rejected) != 1 || res.Rejected[0].Code != NotPublic {
		t.Errorf("not public: %+v", res)
	}
}

// Verifies: R-ING-02, R-ING-04
func TestInferenceAndBatchDedup(t *testing.T) {
	pub := &publisher{}
	id := "019392a0-0000-7000-8000-000000000000"
	at := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	v7 := uuid.Must(uuid.NewV7())
	sec, nsec := v7.Time().UnixTime()
	minted := time.Unix(sec, nsec).UTC()

	res := process(t, pub, "signed", false,
		`{"code":"a.b.ok"}`,
		`{"code":"a.b.ok","event_id":"`+id+`","occurred_at":"2026-12-07T11:00:00Z"}`,
		`{"code":"a.b.ok","event_id":"`+id+`","occurred_at":"2026-12-07T11:00:00Z"}`,
		// client clock one hour slow: occurred_at is shifted by the skew
		`{"code":"a.b.ok","occurred_at":"2026-12-07T10:00:00Z","sent_at":"2026-12-07T11:00:00Z"}`,
	)
	if res.Accepted != 4 || len(pub.got) != 3 {
		t.Fatalf("accepted %d published %d", res.Accepted, len(pub.got))
	}
	first := pub.got[0]
	if first.EventID.Version() != 7 || first.SchemaVersion != 2 || !first.OccurredAt.Equal(now) ||
		string(first.Payload) != "{}" || string(first.Context) != "{}" {
		t.Errorf("inferred: %+v", first)
	}
	if !pub.got[1].OccurredAt.Equal(at) || !pub.got[2].OccurredAt.Equal(at) {
		t.Errorf("times: %v %v", pub.got[1].OccurredAt, pub.got[2].OccurredAt)
	}
	// A UUIDv7 fixes occurred_at, so retries stay identical.
	req := &Request{Now: minted.Add(time.Minute), Trust: "signed"}
	p := &publisher{}
	if _, err := New(fakeCatalog{}, p, "public").Process(context.Background(), req,
		[]json.RawMessage{json.RawMessage(`{"code":"a.b.ok","event_id":"` + v7.String() + `"}`)}); err != nil {
		t.Fatal(err)
	}
	if len(p.got) != 1 || !p.got[0].OccurredAt.Equal(minted) {
		t.Errorf("v7 time: %+v", p.got)
	}
}

// Verifies: R-ING-03
func TestHTTPStatuses(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	run := func(pubErr error, method, auth, body string) int {
		h := Handler(New(fakeCatalog{}, &publisher{err: pubErr}, "public"), Limits{}, log)
		req := httptest.NewRequest(method, "/v1/events", strings.NewReader(body))
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	ok := `{"code":"a.b.ok"}`
	cases := []struct {
		err          error
		method, auth string
		body         string
		want         int
	}{
		{nil, "POST", "Bearer k", ok, 202},
		{nil, "OPTIONS", "", "", 204},
		{nil, "GET", "Bearer k", "", 405},
		{nil, "POST", "", ok, 401},
		{nil, "POST", "Bearer x", ok, 401},
		{nil, "POST", "Bearer k", "nope", 400},
		{nil, "POST", "Bearer k", `"s"`, 400},
		{nil, "POST", "Bearer k", strings.Repeat(" ", MaxBodyBytes+1), 413},
		{nil, "POST", "Bearer k", "[" + strings.Repeat("{},", 500) + "{}]", 413},
		{ports.ErrUnavailable, "POST", "Bearer k", ok, 503},
		{errors.New("boom"), "POST", "Bearer k", ok, 500},
	}
	for i, c := range cases {
		if got := run(c.err, c.method, c.auth, c.body); got != c.want {
			t.Errorf("case %d: got %d want %d", i, got, c.want)
		}
	}
}

func TestDelegatedTokenExpiryAndIP(t *testing.T) {
	if _, ok := verifyDelegated("s", MintDelegated("s", "u", now.Add(-time.Second)), now); ok {
		t.Error("expired accepted")
	}
	if _, ok := verifyDelegated("s", MintDelegated("s", "u", now.Add(2*time.Hour)), now); ok {
		t.Error("long-lived accepted")
	}
	if d, ok := verifyDelegated("s", MintDelegated("s", "u", now.Add(time.Minute)), now); !ok || d.ActorID != "u" {
		t.Error("valid refused")
	}
	for in, want := range map[string]string{"1.2.3.4": "1.2.3.0", "2001:db8:1:2::3": "2001:db8:1::", "x": ""} {
		if got := domain.TruncateIP(in); got != want {
			t.Errorf("truncate %s = %s", in, got)
		}
	}
	r := &http.Request{RemoteAddr: "8.8.8.8:1", Header: http.Header{"X-Forwarded-For": {"1.1.1.1"}}}
	if got := clientIP(r); got != "8.8.8.8" {
		t.Errorf("untrusted peer: %s", got)
	}
	r.RemoteAddr = "10.0.0.2:1"
	r.Header.Set("X-Forwarded-For", "6.6.6.6, 1.1.1.1")
	if got := clientIP(r); got != "1.1.1.1" {
		t.Errorf("proxy: %s", got)
	}
}
