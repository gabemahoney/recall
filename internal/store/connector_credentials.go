package store

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strings"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// ConnectorCredential is one stored Credential report. PosterID is scoped to
// the instance; the other names are configuration keys or source scope names,
// never credential values. Empty optional strings are stored as NULL.
type ConnectorCredential struct {
	Credential  string
	State       ingest.CredentialState
	PosterID    string
	DuplicateOf string
	NeededScope string
}

func validateConnectorCredentials(instance string, reports []ConnectorCredential) error {
	seen := make(map[string]struct{}, len(reports))
	for _, r := range reports {
		if !config.ValidSecretsKey(r.Credential) {
			return errors.New("invalid credential name")
		}
		if _, exists := seen[r.Credential]; exists {
			return errors.New("duplicate credential report")
		}
		seen[r.Credential] = struct{}{}
		if !r.State.Valid() {
			return errors.New("invalid credential state")
		}
		if r.PosterID != "" {
			if ref, err := ident.ParsePosterID(r.PosterID); err != nil || ref.Instance != instance {
				return errors.New("credential poster ID is not a poster ID of the instance")
			}
		}
		if r.DuplicateOf != "" && !config.ValidSecretsKey(r.DuplicateOf) {
			return errors.New("invalid duplicate credential name")
		}
		if r.NeededScope != "" && !validNeededScope(r.NeededScope) {
			return errors.New("invalid credential needed scope")
		}
	}
	return nil
}

func validNeededScope(scopes string) bool {
	for _, scope := range strings.Split(scopes, ",") {
		if scope == "" {
			return false
		}
		for i := 0; i < len(scope); i++ {
			c := scope[i]
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == ':' || c == '.' || c == '_') {
				return false
			}
		}
	}
	return true
}

// replaceConnectorCredentials runs only inside UpdateConnectorHealth, after
// the whole replacement has been validated. The caller discards SQL errors:
// database diagnostics must not carry a submitted report into an error/log.
func replaceConnectorCredentials(ctx context.Context, tx *sql.Tx, instance string, reports []ConnectorCredential) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM connector_credentials WHERE instance = ?`, instance); err != nil {
		return err
	}
	for _, r := range reports {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO connector_credentials (instance, credential, state, poster_id, duplicate_of, needed_scope)
			VALUES (?, ?, ?, ?, ?, ?)`, instance, r.Credential, string(r.State),
			nullString(r.PosterID), nullString(r.DuplicateOf), nullString(r.NeededScope)); err != nil {
			return err
		}
	}
	return nil
}

// ConnectorStatusSnapshot holds an instance's durable status in one read
// snapshot. Health is nil when no cycle health has been recorded. Credentials
// are ordered by name; configuration, not these rows, decides status membership
// and display order. Tenant is nil until bound, independently of health or
// Credentials. Purge is nil until the lifecycle creates its record, also
// independently of health. Further durable status belongs in this snapshot.
type ConnectorStatusSnapshot struct {
	Instance    string
	Health      *ConnectorHealth
	Credentials []ConnectorCredential
	Tenant      *ConnectorTenant
	Purge       *ConnectorPurge
}

// ListConnectorStatusSnapshots reads health, Credentials, Tenants and purges in
// one SQLite snapshot, ordered by instance. Instances with no record are absent;
// callers supply configured-but-unrecorded instances from their configuration.
// The existing Get/ListConnectorHealth APIs retain their health-only behavior.
func (s *Store) ListConnectorStatusSnapshots(ctx context.Context) ([]ConnectorStatusSnapshot, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: begin failed")
	}
	// Read-only: rollback terminates the snapshot on every path.
	defer func() { _ = tx.Rollback() }()
	health, err := listConnectorHealth(ctx, tx)
	if err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: health read failed")
	}
	byInstance := make(map[string]*ConnectorStatusSnapshot, len(health))
	for _, h := range health {
		byInstance[h.Instance] = &ConnectorStatusSnapshot{Instance: h.Instance, Health: &h}
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT instance, credential, state, poster_id, duplicate_of, needed_scope
		FROM connector_credentials ORDER BY instance ASC, credential ASC`)
	if err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: credentials read failed")
	}
	defer rows.Close()
	for rows.Next() {
		var instance string
		var r ConnectorCredential
		var poster, duplicate, scope sql.NullString
		if err := rows.Scan(&instance, &r.Credential, &r.State, &poster, &duplicate, &scope); err != nil {
			return nil, errors.New("store.ListConnectorStatusSnapshots: credentials scan failed")
		}
		r.PosterID, r.DuplicateOf, r.NeededScope = poster.String, duplicate.String, scope.String
		snapshot := byInstance[instance]
		if snapshot == nil {
			snapshot = &ConnectorStatusSnapshot{Instance: instance}
			byInstance[instance] = snapshot
		}
		snapshot.Credentials = append(snapshot.Credentials, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: credentials read failed")
	}
	if err := rows.Close(); err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: credentials close failed")
	}
	tenants, err := tx.QueryContext(ctx, `
		SELECT instance, tenant_id, bound_at FROM connector_tenants ORDER BY instance ASC`)
	if err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: tenants read failed")
	}
	defer tenants.Close()
	for tenants.Next() {
		tenant, err := scanConnectorTenant(tenants)
		if err != nil {
			return nil, errors.New("store.ListConnectorStatusSnapshots: tenants scan failed")
		}
		snapshot := byInstance[tenant.Instance]
		if snapshot == nil {
			snapshot = &ConnectorStatusSnapshot{Instance: tenant.Instance}
			byInstance[tenant.Instance] = snapshot
		}
		snapshot.Tenant = &tenant
	}
	if err := tenants.Err(); err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: tenants read failed")
	}
	if err := tenants.Close(); err != nil {
		return nil, errors.New("store.ListConnectorStatusSnapshots: tenants close failed")
	}
	purges, err := listConnectorPurges(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, purge := range purges {
		snapshot := byInstance[purge.Instance]
		if snapshot == nil {
			snapshot = &ConnectorStatusSnapshot{Instance: purge.Instance}
			byInstance[purge.Instance] = snapshot
		}
		snapshot.Purge = &purge
	}
	out := make([]ConnectorStatusSnapshot, 0, len(byInstance))
	for _, snapshot := range byInstance {
		out = append(out, *snapshot)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Instance < out[j].Instance })
	return out, nil
}
