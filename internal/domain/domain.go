// Package domain holds the event envelope and the catalog types shared across cairn.
package domain

import (
	"encoding/json"
	"errors"
	"net/netip"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Trust levels, weakest first. Imported events bypass ingestion.
const (
	TrustPublic    = "public"
	TrustDelegated = "delegated"
	TrustSigned    = "signed"
	TrustImported  = "imported"
)

// TrustRank orders trust levels; unknown or empty ranks lowest.
func TrustRank(t string) int {
	switch t {
	case TrustDelegated:
		return 1
	case TrustSigned:
		return 2
	}
	return 0
}

// Event is the stored envelope; it is also the broker message body.
type Event struct {
	EventID       uuid.UUID       `json:"event_id"`
	OrgID         uuid.UUID       `json:"org_id"`
	AppID         uuid.UUID       `json:"app_id"`
	Org           string          `json:"org"`
	App           string          `json:"app"`
	Env           string          `json:"env"`
	Code          string          `json:"code"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	ReceivedAt    time.Time       `json:"received_at"`
	ActorID       string          `json:"actor_id,omitempty"`
	AnonymousID   string          `json:"anonymous_id,omitempty"`
	DeviceID      string          `json:"device_id,omitempty"`
	SessionID     string          `json:"session_id,omitempty"`
	TenantID      string          `json:"tenant_id,omitempty"`
	TraceID       string          `json:"trace_id,omitempty"`
	CausationID   string          `json:"causation_id,omitempty"`
	AppVersion    string          `json:"app_version,omitempty"`
	IP            string          `json:"ip,omitempty"`
	UserAgent     string          `json:"user_agent,omitempty"`
	Locale        string          `json:"locale,omitempty"`
	Origin        string          `json:"origin,omitempty"`
	Trust         string          `json:"trust"`
	Context       json.RawMessage `json:"context,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	// RetryUnstable marks an event whose retry would get another occurred_at, so only the broker's
	// message id can recognise it. It is not part of the envelope.
	RetryUnstable bool `json:"-"`
}

// Key is an authenticated ingest key.
type Key struct {
	ID            uuid.UUID
	OrgID, AppID  uuid.UUID
	Org, App, Env string
	Public        bool
	SigningSecret string
	Origins       []string
	AppMinTrust   string
}

// Definition is an event definition as the ingest path needs it.
type Definition struct {
	Code     string
	Status   string
	Public   bool
	MinTrust string
	Latest   int
	Schemas  map[int]Validator
}

// Validator checks a payload against one schema version.
type Validator interface{ Validate(payload []byte) error }

// CodePattern is the shape of an event code; the database enforces the same.
var CodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$`)

// CodeFormat describes CodePattern to people.
const CodeFormat = "<domain>.<entity>.<past_action> in lower case, e.g. sales.order.placed"

// Catalog errors.
var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
	ErrInvalid  = errors.New("invalid")
)

// HasNUL reports whether a decoded JSON value holds U+0000, which Postgres cannot store.
func HasNUL(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.ContainsRune(x, 0)
	case []any:
		for _, e := range x {
			if HasNUL(e) {
				return true
			}
		}
	case map[string]any:
		for k, e := range x {
			if strings.ContainsRune(k, 0) || HasNUL(e) {
				return true
			}
		}
	}
	return false
}

// TruncateIP keeps /24 of IPv4 and /48 of IPv6.
func TruncateIP(ip string) string {
	a, err := netip.ParseAddr(ip)
	if err != nil {
		return ""
	}
	a = a.Unmap().WithZone("")
	bits := 48
	if a.Is4() {
		bits = 24
	}
	p, err := a.Prefix(bits)
	if err != nil {
		return ""
	}
	return p.Addr().String()
}
