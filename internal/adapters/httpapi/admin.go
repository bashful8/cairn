package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/leandrolor/cairn/internal/catalog"
	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ingest"
)

// Admin serves /admin/v1. Every route acts inside an explicit organization.
type Admin struct {
	Store     *catalog.Store
	TokenHash string // sha256 hex of the global admin token; empty disables admin identity
	SingleOrg bool
	Log       *slog.Logger
}

type caller struct {
	admin bool
	org   catalog.Org
}

func (c caller) name() string {
	if c.admin {
		return "admin"
	}
	return "developer"
}

type route func(ctx context.Context, c caller, r *http.Request) (int, any, error)

// Handler returns the admin routes.
func (a *Admin) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /admin/v1/orgs", a.createOrg)
	const org = "/admin/v1/orgs/{org}"
	mux.Handle("POST "+org+"/token", a.scoped(true, a.createToken))
	mux.Handle("POST "+org+"/apps", a.scoped(true, a.createApp))
	mux.Handle("POST "+org+"/apps/{app}/keys", a.scoped(true, a.createKey))
	mux.Handle("DELETE "+org+"/keys/{id}", a.scoped(true, a.revokeKey))
	mux.Handle("GET "+org+"/events", a.scoped(false, a.listEvents))
	mux.Handle("POST "+org+"/events", a.scoped(false, a.propose))
	mux.Handle("POST "+org+"/events/{code}/status", a.scoped(false, a.setStatus))
	return mux
}

func bearer(r *http.Request) string {
	t, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return t
}

func (a *Admin) isAdmin(token string) bool {
	return a.TokenHash != "" && token != "" &&
		subtle.ConstantTimeCompare([]byte(ingest.HashToken(token)), []byte(strings.ToLower(a.TokenHash))) == 1
}

func (a *Admin) createOrg(w http.ResponseWriter, r *http.Request) {
	if !a.isAdmin(bearer(r)) {
		writeJSON(w, http.StatusUnauthorized, errorBody("admin token required"))
		return
	}
	if a.SingleOrg {
		writeJSON(w, http.StatusForbidden, errorBody("CAIRN_TENANCY=single has only the default organization"))
		return
	}
	var in struct{ Slug string }
	if err := decode(w, r, &in); err != nil {
		a.fail(w, err)
		return
	}
	o, err := a.Store.CreateOrg(r.Context(), "admin", in.Slug)
	if err != nil {
		a.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, o)
}

func (a *Admin) scoped(adminOnly bool, next route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, slug := bearer(r), r.PathValue("org")
		c := caller{admin: a.isAdmin(token)}
		var err error
		if c.admin {
			c.org, err = a.Store.Org(r.Context(), slug)
		} else {
			c.org, err = a.Store.TokenOrg(r.Context(), token)
			if errors.Is(err, domain.ErrNotFound) {
				writeJSON(w, http.StatusUnauthorized, errorBody("unknown token"))
				return
			}
			// A developer must not learn whether another organization exists.
			if err == nil && (c.org.Slug != slug || adminOnly) {
				writeJSON(w, http.StatusForbidden, errorBody("not allowed for this token"))
				return
			}
		}
		if err != nil {
			a.fail(w, err)
			return
		}
		status, body, err := next(r.Context(), c, r)
		if err != nil {
			a.fail(w, err)
			return
		}
		writeJSON(w, status, body)
	})
}

func errorBody(msg string) map[string]string { return map[string]string{"error": msg} }

func (a *Admin) fail(w http.ResponseWriter, err error) {
	for target, status := range map[error]int{
		domain.ErrNotFound: http.StatusNotFound,
		domain.ErrConflict: http.StatusConflict,
		domain.ErrInvalid:  http.StatusBadRequest,
	} {
		if errors.Is(err, target) {
			writeJSON(w, status, errorBody(err.Error()))
			return
		}
	}
	a.Log.Error("admin request", "error", err)
	writeJSON(w, http.StatusInternalServerError, errorBody("internal error"))
}

func decode(w http.ResponseWriter, r *http.Request, into any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(into); err != nil {
		return errors.Join(domain.ErrInvalid, err)
	}
	return nil
}

func (a *Admin) createToken(ctx context.Context, c caller, _ *http.Request) (int, any, error) {
	t, err := a.Store.CreateToken(ctx, c.name(), c.org)
	return http.StatusCreated, map[string]string{"token": t}, err
}

func (a *Admin) createApp(ctx context.Context, c caller, r *http.Request) (int, any, error) {
	var in struct {
		Slug     string `json:"slug"`
		MinTrust string `json:"min_trust"`
	}
	if err := decode(nil, r, &in); err != nil {
		return 0, nil, err
	}
	id, err := a.Store.CreateApp(ctx, c.name(), c.org, in.Slug, in.MinTrust)
	return http.StatusCreated, map[string]any{"id": id, "slug": in.Slug}, err
}

func (a *Admin) createKey(ctx context.Context, c caller, r *http.Request) (int, any, error) {
	var in struct {
		Env     string   `json:"env"`
		Kind    string   `json:"kind"`
		Origins []string `json:"origins"`
	}
	if err := decode(nil, r, &in); err != nil {
		return 0, nil, err
	}
	k, err := a.Store.CreateKey(ctx, c.name(), c.org, r.PathValue("app"), in.Env, in.Kind, in.Origins)
	return http.StatusCreated, k, err
}

func (a *Admin) revokeKey(ctx context.Context, c caller, r *http.Request) (int, any, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return 0, nil, domain.ErrNotFound
	}
	return http.StatusOK, map[string]string{"status": "revoked"}, a.Store.RevokeKey(ctx, c.name(), c.org, id)
}

func (a *Admin) listEvents(ctx context.Context, c caller, _ *http.Request) (int, any, error) {
	events, err := a.Store.Events(ctx, c.org)
	return http.StatusOK, events, err
}

func (a *Admin) propose(ctx context.Context, c caller, r *http.Request) (int, any, error) {
	var d catalog.Draft
	if err := decode(nil, r, &d); err != nil {
		return 0, nil, err
	}
	v, err := a.Store.Propose(ctx, c.name(), c.org, d)
	return http.StatusCreated, v, err
}

func (a *Admin) setStatus(ctx context.Context, c caller, r *http.Request) (int, any, error) {
	var in struct {
		App    string `json:"app"`
		Status string `json:"status"`
	}
	if err := decode(nil, r, &in); err != nil {
		return 0, nil, err
	}
	err := a.Store.SetStatus(ctx, c.name(), c.org, in.App, r.PathValue("code"), in.Status)
	return http.StatusOK, map[string]string{"status": in.Status}, err
}

// OnlyAdmin serves read's result as JSON to the admin token alone.
func (a *Admin) OnlyAdmin(read func(context.Context) (any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.isAdmin(bearer(r)) {
			writeJSON(w, http.StatusUnauthorized, errorBody("admin token required"))
			return
		}
		body, err := read(r.Context())
		if err != nil {
			a.fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, body)
	})
}
