// Package ingest is the Pipes-and-Filters pipeline behind POST /v1/events.
package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

// Limits of one request.
const (
	MaxEvents     = 500
	MaxBodyBytes  = 1 << 20
	MaxEventBytes = 32 << 10
	maxPast       = 7 * 24 * time.Hour
	maxFuture     = 5 * time.Minute
	maxField      = 512
)

// Rejection codes.
const (
	UnknownCode     = "unknown_code"
	InactiveCode    = "inactive_code"
	NotPublic       = "not_public"
	SchemaInvalid   = "schema_invalid"
	VersionUnknown  = "version_unknown"
	TimeOutOfWindow = "time_out_of_window"
	TooLarge        = "too_large"
	TrustTooLow     = "trust_too_low"
)

// Rejection explains why one item was refused.
type Rejection struct {
	Index   int    `json:"index"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (r *Rejection) Error() string { return r.Code + ": " + r.Message }

func reject(code, msg string) error { return &Rejection{Code: code, Message: msg} }

// Warning points out something wrong in an event that was accepted nonetheless.
type Warning struct {
	Index   int    `json:"index"`
	Message string `json:"message"`
}

// maxWarnedFields bounds how much of a request a warning echoes back.
const maxWarnedFields = 5

// known are the JSON names of input.
var known = func() map[string]bool {
	m := map[string]bool{}
	t := reflect.TypeFor[input]()
	for i := range t.NumField() {
		f := t.Field(i)
		m[f.Tag.Get("json")] = true
	}
	return m
}()

// ignored warns about fields that will not be stored, most often misspellings.
func ignored(fields map[string]any) string {
	var names []string
	for name := range fields {
		// encoding/json matches field names regardless of case.
		if !known[strings.ToLower(name)] {
			names = append(names, strconv.Quote(name[:min(len(name), 40)]))
		}
	}
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	return "ignored unknown fields: " + strings.Join(names[:min(len(names), maxWarnedFields)], ", ") +
		`; custom data belongs in "payload" or "context"`
}

// Request is what Authenticate learned about the caller.
type Request struct {
	Key                           domain.Key
	Trust                         string
	ActorID                       string // set by a delegated token; overrides the client's value
	IP, UserAgent, Locale, Origin string
	Now                           time.Time
}

// input is the only set of fields a client may set; anything else it sends is ignored.
type input struct {
	Code          string          `json:"code"`
	EventID       string          `json:"event_id"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    *time.Time      `json:"occurred_at"`
	SentAt        *time.Time      `json:"sent_at"`
	ActorID       string          `json:"actor_id"`
	AnonymousID   string          `json:"anonymous_id"`
	DeviceID      string          `json:"device_id"`
	SessionID     string          `json:"session_id"`
	TenantID      string          `json:"tenant_id"`
	TraceID       string          `json:"trace_id"`
	CausationID   string          `json:"causation_id"`
	AppVersion    string          `json:"app_version"`
	Context       json.RawMessage `json:"context"`
	Payload       json.RawMessage `json:"payload"`
}

type item struct {
	raw   json.RawMessage
	in    input
	def   domain.Definition
	event domain.Event
	warn  string
}

type stage func(*Request, *item) error

// Pipeline validates, enriches and publishes events.
type Pipeline struct {
	catalog ports.CatalogReader
	pub     ports.Publisher
	// DefaultMinTrust applies when neither the event nor the application sets one.
	DefaultMinTrust string
	// OnReject, if set, is told of every refused item of a request that was answered.
	OnReject func(org, app, reason string)
}

// New builds a pipeline.
func New(catalog ports.CatalogReader, pub ports.Publisher, defaultMinTrust string) *Pipeline {
	return &Pipeline{catalog: catalog, pub: pub, DefaultMinTrust: defaultMinTrust}
}

// Result lists what happened to each item.
type Result struct {
	Accepted int          `json:"accepted"`
	EventIDs []string     `json:"event_ids"`
	Rejected []*Rejection `json:"rejected"`
	Warnings []Warning    `json:"warnings,omitempty"`
}

// Process runs every item through the stages and publishes the survivors.
// An error means nothing may be considered accepted.
func (p *Pipeline) Process(ctx context.Context, req *Request, raws []json.RawMessage) (Result, error) {
	res := Result{EventIDs: []string{}, Rejected: []*Rejection{}}
	stages := []stage{p.decode, p.resolve, p.infer, p.validate, p.enrich}
	var batch []*domain.Event
	seen := map[uuid.UUID]bool{}

next:
	for i, raw := range raws {
		it := &item{raw: raw}
		for _, s := range stages {
			if err := s(req, it); err != nil {
				r, ok := err.(*Rejection)
				if !ok {
					return Result{}, err
				}
				r.Index = i
				res.Rejected = append(res.Rejected, r)
				continue next
			}
		}
		res.Accepted++
		if it.warn != "" {
			res.Warnings = append(res.Warnings, Warning{i, it.warn})
		}
		res.EventIDs = append(res.EventIDs, it.event.EventID.String())
		if !seen[it.event.EventID] { // batch dedup
			seen[it.event.EventID] = true
			batch = append(batch, &it.event)
		}
	}
	if len(batch) > 0 {
		if err := p.pub.Publish(ctx, batch); err != nil {
			return Result{}, err
		}
	}
	// Counted last: a request that failed will be retried whole.
	if p.OnReject != nil {
		for _, r := range res.Rejected {
			p.OnReject(req.Key.Org, req.Key.App, r.Code)
		}
	}
	return res, nil
}

func (p *Pipeline) decode(_ *Request, it *item) error {
	if len(it.raw) > MaxEventBytes {
		return reject(TooLarge, "event exceeds 32 KB")
	}
	if err := json.Unmarshal(it.raw, &it.in); err != nil {
		return reject(SchemaInvalid, decodeProblem(it.raw, err))
	}
	if it.in.Code == "" {
		return reject(SchemaInvalid, `"code" is required`)
	}
	// Postgres cannot store U+0000; accepting it would turn a 202 into a dead letter.
	var v any
	if err := json.Unmarshal(it.raw, &v); err != nil {
		return reject(SchemaInvalid, "a number is too large to store")
	}
	if hasNUL(v) {
		return reject(SchemaInvalid, "strings must not contain U+0000")
	}
	if fields, ok := v.(map[string]any); ok {
		it.warn = ignored(fields)
	}
	for _, f := range []string{it.in.ActorID, it.in.AnonymousID, it.in.DeviceID, it.in.SessionID,
		it.in.TenantID, it.in.TraceID, it.in.CausationID, it.in.AppVersion} {
		if len(f) > maxField {
			return reject(TooLarge, "identifier fields are limited to 512 bytes")
		}
	}
	for name, obj := range map[string]*json.RawMessage{"context": &it.in.Context, "payload": &it.in.Payload} {
		t := bytes.TrimSpace(*obj)
		if len(t) == 0 || string(t) == "null" {
			*obj = json.RawMessage("{}")
		} else if t[0] != '{' {
			return reject(SchemaInvalid, `"`+name+`" must be an object`)
		}
	}
	return nil
}

// decodeProblem says which field of an event could not be read, and what it must be.
func decodeProblem(raw []byte, err error) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return "each event must be a JSON object"
	}
	for _, name := range []string{"occurred_at", "sent_at"} {
		var t *time.Time
		if v, ok := fields[name]; ok && json.Unmarshal(v, &t) != nil {
			return `"` + name + `" must be an RFC 3339 time, e.g. "2026-01-31T12:00:00Z"`
		}
	}
	var typ *json.UnmarshalTypeError
	if errors.As(err, &typ) {
		want := "a string"
		if typ.Field == "schema_version" {
			want = "an integer"
		}
		return `"` + typ.Field + `" must be ` + want
	}
	return "event could not be read: " + err.Error()
}

func hasNUL(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.ContainsRune(x, 0)
	case []any:
		for _, e := range x {
			if hasNUL(e) {
				return true
			}
		}
	case map[string]any:
		for k, e := range x {
			if strings.ContainsRune(k, 0) || hasNUL(e) {
				return true
			}
		}
	}
	return false
}

func (p *Pipeline) resolve(req *Request, it *item) error {
	def, ok := p.catalog.Definition(req.Key.OrgID, req.Key.AppID, it.in.Code)
	if !ok {
		if !domain.CodePattern.MatchString(it.in.Code) {
			return reject(UnknownCode, `"code" must be `+domain.CodeFormat)
		}
		return reject(UnknownCode, "register "+it.in.Code+" in the catalog before sending it")
	}
	if def.Status != "active" && def.Status != "deprecated" {
		advice := "activate it first"
		if def.Status == "retired" {
			advice = "retired events cannot be reactivated, send a different event"
		}
		return reject(InactiveCode, "event is "+def.Status+"; "+advice)
	}
	if req.Key.Public && !def.Public {
		return reject(NotPublic, "event is not flagged public; send it with a secret key")
	}
	minTrust := def.MinTrust
	if minTrust == "" {
		minTrust = req.Key.AppMinTrust
	}
	if minTrust == "" {
		minTrust = p.DefaultMinTrust
	}
	if domain.TrustRank(req.Trust) < domain.TrustRank(minTrust) {
		return reject(TrustTooLow, "event requires trust level "+minTrust)
	}
	it.def = def
	return nil
}

func (p *Pipeline) infer(req *Request, it *item) error {
	in, now := &it.in, req.Now
	var id uuid.UUID
	var err error
	if in.EventID == "" {
		if id, err = uuid.NewV7(); err != nil {
			return err
		}
	} else if id, err = uuid.Parse(in.EventID); err != nil {
		return reject(SchemaInvalid, `"event_id" must be a UUID`)
	}

	var occurred time.Time
	// Without a time of its own, a client's non-v7 event is stamped anew on every attempt.
	unstable := in.OccurredAt == nil && in.EventID != "" && id.Version() != 7
	switch {
	case in.OccurredAt != nil:
		occurred = *in.OccurredAt
	case in.EventID != "" && id.Version() == 7:
		sec, nsec := id.Time().UnixTime()
		occurred = time.Unix(sec, nsec)
	default:
		occurred = now
	}
	// Correct client clock skew on client-supplied times.
	if in.OccurredAt != nil && in.SentAt != nil {
		if skew := now.Sub(*in.SentAt); skew.Abs() > maxFuture {
			occurred = occurred.Add(skew)
			unstable = true // the correction differs on every attempt
		}
	}
	occurred = occurred.UTC().Truncate(time.Microsecond)
	if occurred.Before(now.Add(-maxPast)) || occurred.After(now.Add(maxFuture)) {
		return reject(TimeOutOfWindow, "occurred_at must be within 7 days past and 5 minutes future")
	}

	version := in.SchemaVersion
	if version == 0 {
		version = it.def.Latest
	}

	it.event = domain.Event{EventID: id, SchemaVersion: version, OccurredAt: occurred, RetryUnstable: unstable}
	return nil
}

func (p *Pipeline) validate(_ *Request, it *item) error {
	schema, ok := it.def.Schemas[it.event.SchemaVersion]
	if !ok {
		return reject(VersionUnknown, "no such schema_version for "+it.in.Code+"; the latest is "+strconv.Itoa(it.def.Latest)+", or omit the field")
	}
	if err := schema.Validate(it.in.Payload); err != nil {
		return reject(SchemaInvalid, err.Error())
	}
	return nil
}

func (p *Pipeline) enrich(req *Request, it *item) error {
	e, in, k := &it.event, &it.in, req.Key
	e.OrgID, e.AppID, e.Org, e.App, e.Env = k.OrgID, k.AppID, k.Org, k.App, k.Env
	e.Code, e.ReceivedAt, e.Trust = in.Code, req.Now.UTC().Truncate(time.Microsecond), req.Trust
	e.ActorID, e.AnonymousID, e.DeviceID, e.SessionID = in.ActorID, in.AnonymousID, in.DeviceID, in.SessionID
	if req.ActorID != "" {
		e.ActorID = req.ActorID
	}
	e.TenantID, e.TraceID, e.CausationID, e.AppVersion = in.TenantID, in.TraceID, in.CausationID, in.AppVersion
	e.IP, e.UserAgent, e.Locale, e.Origin = req.IP, clean(req.UserAgent), clean(req.Locale), clean(req.Origin)
	e.Context, e.Payload = in.Context, in.Payload
	return nil
}

// clean bounds a header value and makes it storable.
func clean(s string) string {
	if len(s) > maxField {
		s = s[:maxField]
	}
	return strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", "")
}
