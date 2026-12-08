package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/leandrolor/cairn/internal/catalog"
	"github.com/leandrolor/cairn/internal/domain"
	"github.com/leandrolor/cairn/internal/ports"
)

const (
	selfApp    = "_cairn"
	selfStatus = "cairn.status.reported"
)

// telemetry reports cairn's own state as ordinary events of the application "_cairn".
type telemetry struct {
	pub          ports.Publisher
	orgID, appID uuid.UUID
}

// newTelemetry registers the application and its event in the default organization.
func newTelemetry(ctx context.Context, pool *pgxpool.Pool, pub ports.Publisher) (*telemetry, error) {
	store := &catalog.Store{Pool: pool}
	if _, err := store.CreateOrg(ctx, "system", "default"); err != nil && !errors.Is(err, domain.ErrConflict) {
		return nil, err
	}
	org, err := store.Org(ctx, "default")
	if err != nil {
		return nil, err
	}
	if _, err := store.CreateApp(ctx, "system", org, selfApp, ""); err != nil && !errors.Is(err, domain.ErrConflict) {
		return nil, err
	}
	_, err = store.Propose(ctx, "system", org, catalog.Draft{
		App: selfApp, Code: selfStatus, Description: "Hourly operational state of cairn",
		Schema: json.RawMessage(`{"type":"object"}`), DraftOnly: true,
	})
	// A conflict means it is already active; a repeated draft just gains an identical version.
	if err != nil && !errors.Is(err, domain.ErrConflict) {
		return nil, err
	}
	err = store.SetStatus(ctx, "system", org, selfApp, selfStatus, "active")
	if err != nil && !errors.Is(err, domain.ErrConflict) {
		return nil, err
	}
	t := &telemetry{pub: pub, orgID: org.ID}
	err = pool.QueryRow(ctx, "SELECT id FROM catalog.applications WHERE org_id=$1 AND slug=$2", org.ID, selfApp).Scan(&t.appID)
	return t, err
}

func (t *telemetry) report(ctx context.Context, s Status) error {
	payload, err := json.Marshal(s)
	if err != nil {
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("event id: %w", err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	return t.pub.Publish(ctx, []*domain.Event{{
		EventID: id, OrgID: t.orgID, AppID: t.appID, Org: "default", App: selfApp, Env: "prod",
		Code: selfStatus, SchemaVersion: 1, OccurredAt: now, ReceivedAt: now, Trust: domain.TrustSigned,
		Context: json.RawMessage("{}"), Payload: payload,
	}})
}
