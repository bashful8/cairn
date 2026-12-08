package ingest

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

// HashToken is how keys and tokens are stored.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

type delegated struct {
	Exp     int64  `json:"exp"`
	ActorID string `json:"actor_id,omitempty"`
}

// maxDelegatedTTL bounds how long a delegated token may live.
const maxDelegatedTTL = time.Hour

func sign(secret string, data []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(data)
	return m.Sum(nil)
}

// MintDelegated is what an application backend does to vouch for a client.
func MintDelegated(signingSecret, actorID string, exp time.Time) string {
	body, _ := json.Marshal(delegated{Exp: exp.Unix(), ActorID: actorID}) // cannot fail
	enc := base64.RawURLEncoding.EncodeToString(body)
	return enc + "." + base64.RawURLEncoding.EncodeToString(sign(signingSecret, []byte(enc)))
}

func verifyDelegated(signingSecret, token string, now time.Time) (delegated, bool) {
	var d delegated
	enc, mac, ok := strings.Cut(token, ".")
	got, err := base64.RawURLEncoding.DecodeString(mac)
	if !ok || err != nil || signingSecret == "" || !hmac.Equal(got, sign(signingSecret, []byte(enc))) {
		return d, false
	}
	body, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil || json.Unmarshal(body, &d) != nil {
		return d, false
	}
	exp := time.Unix(d.Exp, 0)
	return d, now.Before(exp) && exp.Sub(now) <= maxDelegatedTTL
}

// Limits configures the in-memory token buckets, in events per second.
type Limits struct {
	Key, IP float64
}

// maxBuckets caps limiter memory; reaching it resets every bucket.
const maxBuckets = 100_000

type limiter struct {
	mu      sync.Mutex
	buckets map[string]*rate.Limiter
}

func (l *limiter) allow(id string, perSec float64, n int, now time.Time) bool {
	if perSec <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[id]
	if b == nil {
		if len(l.buckets) >= maxBuckets {
			clear(l.buckets)
		}
		b = rate.NewLimiter(rate.Limit(perSec), max(int(perSec*2), MaxEvents))
		l.buckets[id] = b
	}
	return b.AllowN(now, n)
}

// Handler serves POST /v1/events (and its CORS preflight).
func Handler(p *Pipeline, limits Limits, log *slog.Logger) http.Handler {
	lim := &limiter{buckets: map[string]*rate.Limiter{}}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		origin := r.Header.Get("Origin")
		if r.Method == http.MethodOptions {
			// Preflights carry no credentials; the POST itself enforces the key's allowlist.
			cors(w, origin)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodPost {
			fail(w, http.StatusMethodNotAllowed, "use POST")
			return
		}
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			fail(w, http.StatusUnauthorized, "missing bearer ingest key")
			return
		}
		key, ok := p.catalog.Key(HashToken(token))
		if !ok {
			fail(w, http.StatusUnauthorized, "unknown or revoked ingest key")
			return
		}
		ip := clientIP(r)
		req := &Request{
			Key: key, Trust: domain.TrustSigned, IP: truncateIP(ip), Now: now,
			UserAgent: r.UserAgent(), Locale: firstLocale(r.Header.Get("Accept-Language")), Origin: origin,
		}
		if key.Public {
			req.Trust = domain.TrustPublic
			if origin != "" && !slices.Contains(key.Origins, origin) {
				fail(w, http.StatusForbidden, "origin not allowed for this key")
				return
			}
			if origin != "" {
				cors(w, origin)
			}
			if t := r.Header.Get("X-Cairn-Delegated"); t != "" {
				d, ok := verifyDelegated(key.SigningSecret, t, now)
				if !ok {
					fail(w, http.StatusUnauthorized, "invalid or expired delegated token")
					return
				}
				req.Trust, req.ActorID = domain.TrustDelegated, d.ActorID
			}
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				fail(w, http.StatusRequestEntityTooLarge, "body exceeds 1 MB")
			} else {
				fail(w, http.StatusBadRequest, "cannot read body")
			}
			return
		}
		if sig := r.Header.Get("X-Cairn-Signature"); sig != "" && !key.Public {
			got, err := hex.DecodeString(sig)
			if err != nil || !hmac.Equal(got, sign(key.SigningSecret, body)) {
				fail(w, http.StatusUnauthorized, "body signature does not match")
				return
			}
		}
		items, err := split(body)
		if err != nil {
			fail(w, http.StatusBadRequest, "body must be one uncompressed JSON event object, or an array of them")
			return
		}
		if len(items) > MaxEvents {
			fail(w, http.StatusRequestEntityTooLarge, "more than 500 events")
			return
		}
		allowed := lim.allow(key.ID.String(), limits.Key, len(items), now)
		if allowed && key.Public {
			allowed = lim.allow(key.ID.String()+"|"+ip, limits.IP, len(items), now)
		}
		if !allowed {
			w.Header().Set("Retry-After", "1")
			fail(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		res, err := p.Process(r.Context(), req, items)
		if err != nil {
			log.Error("ingest failed", "error", err)
			status := http.StatusInternalServerError
			if errors.Is(err, ports.ErrUnavailable) {
				status = http.StatusServiceUnavailable
				w.Header().Set("Retry-After", "5")
			}
			fail(w, status, "events were not accepted; retry with the same event_id")
			return
		}
		reply(w, http.StatusAccepted, res)
	})
}

func split(body []byte) ([]json.RawMessage, error) {
	t := bytes.TrimSpace(body)
	if len(t) == 0 || !json.Valid(t) {
		return nil, errors.New("invalid JSON")
	}
	switch t[0] {
	case '{':
		return []json.RawMessage{t}, nil
	case '[':
		var out []json.RawMessage
		err := json.Unmarshal(t, &out)
		return out, err
	}
	return nil, errors.New("not an object or array")
}

// clientIP trusts X-Forwarded-For only from a private or loopback peer (the reverse proxy),
// and then only its last entry, which that proxy appended.
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil || !(peer.IsPrivate() || peer.IsLoopback()) {
		return host
	}
	parts := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
	if a, err := netip.ParseAddr(strings.TrimSpace(parts[len(parts)-1])); err == nil {
		return a.String()
	}
	return host
}

// truncateIP keeps /24 of IPv4 and /48 of IPv6.
func truncateIP(ip string) string {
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

func firstLocale(h string) string {
	h, _, _ = strings.Cut(h, ",")
	h, _, _ = strings.Cut(h, ";")
	return strings.TrimSpace(h)
}

func cors(w http.ResponseWriter, origin string) {
	if origin == "" {
		return
	}
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", origin)
	h.Set("Access-Control-Allow-Methods", "POST")
	h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Cairn-Delegated")
	h.Set("Vary", "Origin")
}

func fail(w http.ResponseWriter, status int, msg string) {
	reply(w, status, map[string]string{"error": msg})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the client is gone if this fails
}
