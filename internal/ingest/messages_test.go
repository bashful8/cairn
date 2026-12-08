package ingest

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// Verifies: R-ING-03
func TestDecodeProblemsNameTheField(t *testing.T) {
	for raw, want := range map[string]string{
		`1`:                                 "must be a JSON object",
		`{"code":"a","sent_at":"abc"}`:      `"sent_at" must be an RFC 3339 time`,
		`{"code":"a","occurred_at":5}`:      `"occurred_at" must be an RFC 3339 time`,
		`{"code":"a","actor_id":5}`:         `"actor_id" must be a string`,
		`{"code":"a","schema_version":"2"}`: `"schema_version" must be an integer`,
	} {
		var in input
		err := json.Unmarshal([]byte(raw), &in)
		if err == nil {
			t.Fatalf("%s decoded", raw)
		}
		if got := decodeProblem([]byte(raw), err); !strings.Contains(got, want) {
			t.Errorf("%s: %s", raw, got)
		}
	}
}

// Verifies: R-ING-02
func TestRetryUnstableMarksEventsOnlyTheBrokerCanRecognise(t *testing.T) {
	// A correction for a clock one hour slow, a v4 id without a time, and four retry-safe forms.
	pub := &publisher{}
	process(t, pub, "signed", false,
		`{"code":"a.b.ok","occurred_at":"2026-12-07T10:00:00Z","sent_at":"2026-12-07T11:00:00Z"}`,
		`{"code":"a.b.ok","event_id":"9f1c2a4e-1111-4222-8333-444455556666"}`,
		`{"code":"a.b.ok","event_id":"9f1c2a4e-1111-4222-8333-444455556667","occurred_at":"2026-12-07T11:59:00Z"}`,
		`{"code":"a.b.ok"}`,
	)
	got := []bool{}
	for _, e := range pub.got {
		got = append(got, e.RetryUnstable)
	}
	if want := []bool{true, true, false, false}; !slices.Equal(got, want) {
		t.Fatalf("unstable: %v, want %v", got, want)
	}
}

// Verifies: R-ING-03 — a misspelled field is pointed out instead of vanishing.
func TestUnknownFieldsAreWarnedAbout(t *testing.T) {
	if got := ignored(map[string]any{"code": 1, "Actor_ID": 1, "payload": 1, "sent_at": 1}); got != "" {
		t.Fatalf("known fields: %s", got)
	}
	got := ignored(map[string]any{"code": 1, "actorid": 1, "trust": 1})
	if !strings.Contains(got, `"actorid", "trust"`) {
		t.Fatalf("warning: %s", got)
	}
}
