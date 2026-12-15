// Scope: migration 022 Tenant binding, validation, durability and inclusion in
// the shared status snapshot. Runner wiring, health-writer preservation and
// caller/surface scoping belong to their respective package tests.
package store_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/ncruces/go-sqlite3"
)

// readTenantRows independently checks the complete durable row set, including
// the original timestamp, without relying on the status reader under test.
func readTenantRows(t *testing.T, s *store.Store) []store.ConnectorTenant {
	t.Helper()
	rows, err := s.DB().QueryContext(t.Context(), `SELECT instance, tenant_id, bound_at FROM connector_tenants ORDER BY instance`)
	must(t, err, "read Tenant rows")
	defer rows.Close()
	var out []store.ConnectorTenant
	for rows.Next() {
		var row store.ConnectorTenant
		var at int64
		must(t, rows.Scan(&row.Instance, &row.TenantID, &at), "scan Tenant row")
		row.BoundAt = time.Unix(at, 0).UTC()
		out = append(out, row)
	}
	must(t, rows.Err(), "finish Tenant rows")
	return out
}

func TestConnectorTenant_FirstBindingAndScopedSnapshotsSurviveReopen(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	clock := testkit.NewTestClock(testkit.ContractEpoch)
	h.Store.SetClock(clock.Now)
	first := store.ConnectorTenant{
		Instance: testkit.ContractInstance, TenantID: testkit.ContractConversationNative, BoundAt: clock.Now(),
	}
	got, err := h.Store.BindConnectorTenant(t.Context(), first.Instance, first.TenantID, clock.Now())
	must(t, err, "first bind")
	if got != first {
		t.Fatal("first bind did not return its authoritative row")
	}
	for _, candidate := range []string{first.TenantID, testkit.ContractConversationNativeOther} {
		clock.Advance(time.Minute)
		got, err = h.Store.BindConnectorTenant(t.Context(), first.Instance, candidate, clock.Now())
		must(t, err, "later bind")
		if got != first {
			t.Fatal("later bind changed the recorded ID or bound timestamp")
		}
	}
	other := store.ConnectorTenant{
		Instance: testkit.ContractInstanceOther, TenantID: testkit.ContractConversationNativeOther, BoundAt: clock.Now(),
	}
	got, err = h.Store.BindConnectorTenant(t.Context(), other.Instance, other.TenantID, time.Time{})
	must(t, err, "independent bind using store clock")
	if got != other {
		t.Fatal("other instance did not bind independently at the store clock's time")
	}
	wantRows := []store.ConnectorTenant{other, first}
	want := []store.ConnectorStatusSnapshot{
		{Instance: other.Instance, Tenant: &other},
		{Instance: first.Instance, Tenant: &first},
	}
	check := func() {
		t.Helper()
		if !reflect.DeepEqual(readTenantRows(t, h.Store), wantRows) {
			t.Fatal("durable Tenant rows, cardinality or bound timestamps changed")
		}
		if !reflect.DeepEqual(readCredentialStatus(t, h.Store), want) {
			t.Fatal("snapshot lost or misassociated an instance's Tenant, health or Credentials")
		}
	}
	check() // Both bindings are visible before any health or Credential row.
	testkit.Restart(t, h)
	check()
	clock.Advance(time.Minute)
	got, err = h.Store.BindConnectorTenant(t.Context(), first.Instance, other.TenantID, clock.Now())
	must(t, err, "different candidate after reopen")
	if got != first {
		t.Fatal("reopened binding lost its first ID or timestamp")
	}
	for i := range want {
		state := "ok"
		if want[i].Instance == other.Instance {
			state = string(ingest.ClassAuth)
		}
		reports := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialState(state)}}
		must(t, h.Store.UpdateConnectorHealth(t.Context(), want[i].Instance, store.HealthUpdate{
			State: state, LastSuccessfulCycleAt: clock.Now(), ReplaceCredentials: true, Credentials: reports,
		}), "add health and Credentials beside Tenant")
		want[i].Health = &store.ConnectorHealth{Instance: want[i].Instance, State: state, LastSuccessfulCycleAt: clock.Now()}
		want[i].Credentials = reports
	}
	check()
	testkit.Restart(t, h)
	check()
}

func TestConnectorTenant_CompetingFirstBindsConverge(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	other, err := store.Open(h.StateDir)
	must(t, err, "open competing store")
	t.Cleanup(func() { _ = other.Close() })
	stores := []*store.Store{h.Store, other}
	clock := testkit.NewTestClock(testkit.ContractEpoch)
	var candidates []store.ConnectorTenant
	for i := range 8 {
		candidates = append(candidates, store.ConnectorTenant{
			Instance: testkit.ContractInstance, TenantID: testkit.ContractMessageID(i + 1), BoundAt: clock.Now(),
		})
		clock.Advance(time.Minute)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	start := make(chan struct{})
	type result struct {
		row store.ConnectorTenant
		err error
	}
	results := make(chan result, len(candidates))
	var workers sync.WaitGroup
	for i, candidate := range candidates {
		workers.Go(func() {
			<-start
			row, err := stores[i%len(stores)].BindConnectorTenant(ctx, candidate.Instance, candidate.TenantID, candidate.BoundAt)
			results <- result{row, err}
		})
	}
	close(start)
	workers.Wait()
	close(results)
	rows := readTenantRows(t, h.Store)
	if len(rows) != 1 {
		t.Fatal("competing first binds did not leave exactly one row")
	}
	winner := rows[0]
	matched := false
	for _, candidate := range candidates {
		matched = matched || winner == candidate
	}
	if !matched {
		t.Fatal("winner's identity and timestamp do not match one submitted candidate")
	}
	for r := range results {
		must(t, r.err, "competing bind")
		if r.row != winner {
			t.Fatal("successful competing bind did not return the authoritative row")
		}
	}
	must(t, other.Close(), "close competing store")
	testkit.Restart(t, h)
	if !reflect.DeepEqual(readTenantRows(t, h.Store), rows) {
		t.Fatal("winning binding or timestamp changed after reopen")
	}
}

func TestConnectorTenant_ValidationRejectsWithoutMutationOrEcho(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "unbound"
		if bound {
			name = "already bound"
		}
		t.Run(name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			if bound {
				_, err := h.Store.BindConnectorTenant(t.Context(), testkit.ContractInstance, testkit.ContractConversationNative, testkit.ContractEpoch)
				must(t, err, "seed existing binding")
			}
			before := readTenantRows(t, h.Store)
			for _, tc := range []struct {
				name, instance, tenant, rejected string
				want                             error
			}{
				{"empty instance", "", testkit.ContractConversationNative, "", ident.ErrInstanceEmpty},
				{"reserved instance", ident.ReservedInstanceName, testkit.ContractConversationNative, ident.ReservedInstanceName, ident.ErrInstanceReserved},
				{"long instance", strings.Repeat("a", ident.MaxInstanceNameLen+1), testkit.ContractConversationNative, strings.Repeat("a", ident.MaxInstanceNameLen+1), ident.ErrInstanceTooLong},
				{"instance punctuation", "invalid:instance", testkit.ContractConversationNative, "invalid:instance", ident.ErrInstanceChar},
				{"empty Tenant", testkit.ContractInstance, "", "", ident.ErrNativeEmpty},
				{"Tenant whitespace", testkit.ContractInstance, testkit.ContractMessageNative + "\u00a0", testkit.ContractMessageNative, ident.ErrNativeChar},
				{"Tenant control", testkit.ContractInstance, testkit.ContractMessageNative + "\n", testkit.ContractMessageNative, ident.ErrNativeChar},
				{"Tenant format", testkit.ContractInstance, testkit.ContractMessageNative + "\u200b", testkit.ContractMessageNative, ident.ErrNativeChar},
				{"Tenant invalid UTF-8", testkit.ContractInstance, testkit.ContractMessageNative + "\xff", testkit.ContractMessageNative, ident.ErrNativeChar},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got, err := h.Store.BindConnectorTenant(t.Context(), tc.instance, tc.tenant, testkit.ContractEpoch.Add(time.Minute))
					if !errors.Is(err, tc.want) {
						t.Fatal("binding did not return the expected ident validation category")
					}
					if tc.rejected != "" && strings.Contains(err.Error(), tc.rejected) {
						t.Fatal("binding diagnostic echoed rejected input")
					}
					if got != (store.ConnectorTenant{}) {
						t.Fatal("rejected candidate returned a binding")
					}
					if !reflect.DeepEqual(readTenantRows(t, h.Store), before) {
						t.Fatal("invalid candidate changed durable Tenant rows")
					}
				})
			}
		})
	}
}

func TestConnectorTenant_AcceptsNativeIDContract(t *testing.T) {
	for _, tc := range []struct{ name, tenant string }{
		{"separator", ident.Separator},
		{"qualified-looking native ID", testkit.ContractPosterID},
		{"dotted ID", "1700000000.000100"},
		{"Unicode including replacement character", testkit.ContractMessageNative + "é\ufffd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			want := store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: tc.tenant, BoundAt: testkit.ContractEpoch}
			got, err := h.Store.BindConnectorTenant(t.Context(), want.Instance, want.TenantID, want.BoundAt)
			must(t, err, "valid native Tenant ID")
			if got != want || !reflect.DeepEqual(readTenantRows(t, h.Store), []store.ConnectorTenant{want}) {
				t.Fatal("native ID was narrowed, normalized or changed on persistence")
			}
			if snapshots := readCredentialStatus(t, h.Store); !reflect.DeepEqual(snapshots, []store.ConnectorStatusSnapshot{{Instance: want.Instance, Tenant: &want}}) {
				t.Fatal("valid native ID did not survive the snapshot reader")
			}
		})
	}
}

func TestConnectorTenant_FailedBindLeavesNoRowAndCanRetry(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := h.Store.BindConnectorTenant(ctx, testkit.ContractInstance, testkit.ContractConversationNative, testkit.ContractEpoch)
	if err == nil || got != (store.ConnectorTenant{}) || len(readTenantRows(t, h.Store)) != 0 {
		t.Fatal("cancelled binding succeeded or changed durable state")
	}
	// Fail after insertion, with a diagnostic that must remain inside SQLite.
	diagnostic := testkit.ContractMessageNative
	_, err = h.Store.DB().ExecContext(t.Context(), `CREATE TRIGGER fail_tenant_bind AFTER INSERT ON connector_tenants
		BEGIN SELECT RAISE(ABORT, '`+diagnostic+`'); END`)
	if err != nil {
		t.Fatal("could not install Tenant failure trigger")
	}
	got, err = h.Store.BindConnectorTenant(t.Context(), testkit.ContractInstance, testkit.ContractConversationNative, testkit.ContractEpoch)
	if err == nil {
		t.Fatal("binding did not reach the failing insert")
	}
	if strings.Contains(err.Error(), diagnostic) {
		t.Fatal("binding error exposed the SQLite diagnostic")
	}
	if got != (store.ConnectorTenant{}) || len(readTenantRows(t, h.Store)) != 0 {
		t.Fatal("failed binding returned or persisted a Tenant")
	}
	testkit.Restart(t, h)
	if len(readTenantRows(t, h.Store)) != 0 {
		t.Fatal("rolled-back binding reappeared after reopen")
	}
	_, err = h.Store.DB().ExecContext(t.Context(), `DROP TRIGGER fail_tenant_bind`)
	must(t, err, "remove Tenant failure trigger")
	want := store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: testkit.ContractConversationNativeOther, BoundAt: testkit.ContractEpoch.Add(time.Minute)}
	got, err = h.Store.BindConnectorTenant(t.Context(), want.Instance, want.TenantID, want.BoundAt)
	must(t, err, "retry binding after failure")
	if got != want || !reflect.DeepEqual(readTenantRows(t, h.Store), []store.ConnectorTenant{want}) {
		t.Fatal("failed attempt prevented a later candidate from becoming the first binding")
	}
}

func TestConnectorTenant_SnapshotKeepsTenantWithItsHealthGeneration(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	clock := testkit.NewTestClock(testkit.ContractEpoch)
	seedCredentialHealth(t, h.Store)
	before := readCredentialStatus(t, h.Store)
	writer, err := store.Open(h.StateDir)
	must(t, err, "open snapshot writer")
	t.Cleanup(func() { _ = writer.Close() })
	clock.Advance(time.Minute)
	u := credentialUpdate(clock.Now(), store.ConnectorCredential{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth})
	tenant := store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: testkit.ContractConversationNative, BoundAt: clock.Now()}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	wrote := false
	var writeErr error
	// As in the Credential snapshot regression, the authorizer creates a
	// controlled interleaving. Health and Credentials have been read; commit
	// new health BEFORE the first binding, then let the Tenant SELECT proceed.
	// Old health plus this Tenant never existed at any database snapshot.
	tpAuthorizer(t, h.Store, func(action sqlite3.AuthorizerActionCode, table, _, _, _ string) sqlite3.AuthorizerReturnCode {
		if action == sqlite3.AUTH_READ && table == "connector_tenants" && !wrote {
			wrote = true
			writeErr = writer.UpdateConnectorHealth(ctx, tenant.Instance, u)
			if writeErr == nil {
				_, writeErr = writer.BindConnectorTenant(ctx, tenant.Instance, tenant.TenantID, tenant.BoundAt)
			}
			if writeErr != nil {
				return sqlite3.AUTH_DENY
			}
		}
		return sqlite3.AUTH_OK
	})
	got, readErr := h.Store.ListConnectorStatusSnapshots(ctx)
	tpAuthorizer(t, h.Store, nil)
	must(t, writeErr, "commit health then Tenant between snapshot components")
	must(t, readErr, "read during concurrent commits")
	if !wrote {
		t.Fatal("snapshot did not reach the controlled Tenant interleaving")
	}
	if !reflect.DeepEqual(got, before) {
		t.Fatal("snapshot mixed the new Tenant with older health or Credentials")
	}
	health := store.ConnectorHealth{
		Instance: tenant.Instance, State: u.State, ErrorDetail: u.ErrorDetail,
		LastSuccessfulCycleAt: u.LastSuccessfulCycleAt, LastFullPosterRefreshAt: u.LastFullPosterRefreshAt,
		ListExcluded: u.ListExcluded,
	}
	want := []store.ConnectorStatusSnapshot{{Instance: tenant.Instance, Health: &health, Credentials: u.Credentials, Tenant: &tenant}}
	if !reflect.DeepEqual(readCredentialStatus(t, h.Store), want) {
		t.Fatal("next snapshot did not see the new Tenant with the committed health and Credentials")
	}
}
