package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
)

// ConnectorTenant is an instance's immutable source-account binding.
type ConnectorTenant struct {
	Instance string
	TenantID string
	BoundAt  time.Time
}

// BindConnectorTenant inserts the instance's first Tenant and returns the
// authoritative row, including after a competing first bind. Neither its ID
// nor its timestamp is ever updated. At is the core's observation time; zero
// uses the store clock. Every candidate is validated before opening the write
// transaction, even when a Tenant already exists. SQL diagnostics are private.
func (s *Store) BindConnectorTenant(ctx context.Context, instance, tenantID string, at time.Time) (ConnectorTenant, error) {
	if err := ident.ValidateInstanceName(instance); err != nil {
		return ConnectorTenant{}, fmt.Errorf("store.BindConnectorTenant: %w", err)
	}
	if err := ident.ValidateNative(tenantID); err != nil {
		return ConnectorTenant{}, fmt.Errorf("store.BindConnectorTenant: %w", err)
	}
	if at.IsZero() {
		at = s.now()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ConnectorTenant{}, errors.New("store.BindConnectorTenant: begin failed")
	}
	// Commit ends a successful write; rollback releases it on every failure.
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO connector_tenants (instance, tenant_id, bound_at) VALUES (?, ?, ?)
		ON CONFLICT(instance) DO NOTHING`, instance, tenantID, at.Unix()); err != nil {
		return ConnectorTenant{}, errors.New("store.BindConnectorTenant: write failed")
	}
	tenant, err := scanConnectorTenant(tx.QueryRowContext(ctx, `
		SELECT instance, tenant_id, bound_at FROM connector_tenants WHERE instance = ?`, instance))
	if err != nil {
		return ConnectorTenant{}, errors.New("store.BindConnectorTenant: read failed")
	}
	if err := tx.Commit(); err != nil {
		return ConnectorTenant{}, errors.New("store.BindConnectorTenant: commit failed")
	}
	return tenant, nil
}

func scanConnectorTenant(r rowScanner) (ConnectorTenant, error) {
	var tenant ConnectorTenant
	var boundAt int64
	if err := r.Scan(&tenant.Instance, &tenant.TenantID, &boundAt); err != nil {
		return ConnectorTenant{}, err
	}
	if err := ident.ValidateInstanceName(tenant.Instance); err != nil {
		return ConnectorTenant{}, err
	}
	if err := ident.ValidateNative(tenant.TenantID); err != nil {
		return ConnectorTenant{}, err
	}
	tenant.BoundAt = time.Unix(boundAt, 0).UTC()
	return tenant, nil
}
