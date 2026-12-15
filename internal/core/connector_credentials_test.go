package core_test

// Scope: RecordHealth's Credential boundary over the real store: native
// identities, degraded success, replacement/preservation and value-free
// refusals. Runner sampling and status audience selection are covered elsewhere.

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func credentialSnapshots(t *testing.T, rig *testkit.ConnectorRig) []store.ConnectorStatusSnapshot {
	t.Helper()
	got, err := rig.Handle.Store.ListConnectorStatusSnapshots(t.Context())
	if err != nil {
		t.Fatalf("read Credential snapshots: %v", err)
	}
	return got
}

func TestRecordHealth_CredentialsAndDegradedSuccess(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	ci := rig.Instance(t, testkit.ContractInstance)
	ctx := t.Context()
	write := func(h core.HealthReport) {
		t.Helper()
		if err := ci.RecordHealth(ctx, h); err != nil {
			t.Fatalf("RecordHealth: %v", err)
		}
	}
	// A normal report-free caller still records its successful cycle.
	write(core.HealthReport{State: core.ConnectorStateOK, CycleSucceeded: true, FullPosterRefresh: true})
	first := rig.Clock.Now()
	wantHealth := store.ConnectorHealth{
		Instance: testkit.ContractInstance, State: core.ConnectorStateOK,
		LastSuccessfulCycleAt: first, LastFullPosterRefreshAt: first,
	}
	want := []store.ConnectorStatusSnapshot{{Instance: testkit.ContractInstance, Health: &wantHealth}}
	if got := credentialSnapshots(t, rig); !reflect.DeepEqual(got, want) {
		t.Fatal("report-free health changed its contract")
	}

	rig.Clock.Advance(time.Minute)
	detail := testkit.NewAdminSecret(t)
	write(core.HealthReport{
		State: core.ConnectorStateDegraded, Detail: detail.Reveal(), CycleSucceeded: true, RateLimited: true,
		ReplaceCredentials: true, Credentials: []ingest.CredentialReport{
			{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: testkit.ContractPosterNative},
			{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateMissingScope, NeededScope: "users:read"},
			{Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateDuplicate, NativePosterID: testkit.ContractPosterNative, DuplicateOf: testkit.SecretsTokenKey},
		},
	})
	wantHealth.State = core.ConnectorStateDegraded
	wantHealth.LastSuccessfulCycleAt = rig.Clock.Now()
	wantHealth.RateLimited = true
	want[0].Credentials = []store.ConnectorCredential{
		{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, PosterID: testkit.ContractPosterID},
		{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateMissingScope, NeededScope: "users:read"},
		{Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateDuplicate, PosterID: testkit.ContractPosterID, DuplicateOf: testkit.SecretsTokenKey},
	}
	got := credentialSnapshots(t, rig)
	for _, snapshot := range got {
		if snapshot.Health != nil {
			testkit.AssertNoSecrets(t, "degraded health detail", []byte(snapshot.Health.ErrorDetail), detail)
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("degraded cycle did not store scoped reports, a new success time, and empty detail")
	}
	rig.Restart(t)
	ci = rig.Instance(t, testkit.ContractInstance)
	if got := credentialSnapshots(t, rig); !reflect.DeepEqual(got, want) {
		t.Fatal("core-recorded Credential reports changed across restart")
	}

	// No replacement means the supplied reports are not even validated.
	rig.Clock.Advance(time.Minute)
	write(core.HealthReport{State: string(ingest.ClassAuth), Credentials: []ingest.CredentialReport{{NativePosterID: "\n"}}})
	wantHealth.State, wantHealth.RateLimited = string(ingest.ClassAuth), false
	if got := credentialSnapshots(t, rig); !reflect.DeepEqual(got, want) {
		t.Fatal("non-replacing health changed reports or successful-cycle timestamps")
	}
	write(core.HealthReport{State: core.ConnectorStateOK, ReplaceCredentials: true})
	wantHealth.State = core.ConnectorStateOK
	want[0].Credentials = nil
	if got := credentialSnapshots(t, rig); !reflect.DeepEqual(got, want) {
		t.Fatal("explicit empty replacement did not clear reports while preserving timestamps")
	}
}

func TestRecordHealth_CredentialNativeIdentityIsScopedPerInstance(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	// A colon is allowed inside a native poster ID; core must retain it.
	native := testkit.ContractPosterNative + ":reader"
	for _, instance := range []string{testkit.ContractInstanceOther, testkit.ContractInstance} {
		ci := rig.Instance(t, instance)
		if err := ci.RecordHealth(t.Context(), core.HealthReport{
			State: core.ConnectorStateOK, ReplaceCredentials: true,
			Credentials: []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: native}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	got := credentialSnapshots(t, rig)
	if len(got) != 2 {
		t.Fatalf("snapshots = %d, want two", len(got))
	}
	for _, s := range got {
		want := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, PosterID: s.Instance + ":" + native}}
		if !reflect.DeepEqual(s.Credentials, want) {
			t.Fatal("native identity did not keep its suffix and the reporting instance")
		}
	}
}

func TestRecordHealth_InvalidCredentialIdentityRejectsWholeWrite(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	ci := rig.Instance(t, testkit.ContractInstance)
	if err := ci.RecordHealth(t.Context(), core.HealthReport{
		State: core.ConnectorStateOK, CycleSucceeded: true, FullPosterRefresh: true,
		ReplaceCredentials: true, Credentials: []ingest.CredentialReport{{
			Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: testkit.ContractPosterNative,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	before := credentialSnapshots(t, rig)
	rig.Clock.Advance(time.Minute)
	secret := testkit.NewAdminSecret(t)
	for _, tc := range []struct {
		name, suffix string
	}{
		{"space", " "}, {"control", "\n"}, {"format", "\u200b"}, {"invalid UTF-8", "\xff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ci.RecordHealth(t.Context(), core.HealthReport{
				State: core.ConnectorStateDegraded, CycleSucceeded: true, FullPosterRefresh: true, RateLimited: true,
				ReplaceListExcluded: true, ListExcluded: []string{testkit.ContractPosterNativeOther},
				ReplaceCredentials: true, Credentials: []ingest.CredentialReport{
					{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth},
					{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK, NativePosterID: secret.Reveal() + tc.suffix},
				},
			})
			if err == nil {
				t.Fatal("malformed report identity accepted")
			}
			testkit.AssertNoSecrets(t, "RecordHealth rejection", []byte(err.Error()), secret)
			if !strings.Contains(err.Error(), "invalid credential poster ID") {
				t.Fatal("malformed identity did not return the value-free identity diagnostic")
			}
			if got := credentialSnapshots(t, rig); !reflect.DeepEqual(got, before) {
				t.Fatal("invalid later report changed durable health or reports")
			}
		})
	}
	// Unknown health states are refused before either health or reports change.
	err := ci.RecordHealth(t.Context(), core.HealthReport{State: secret.Reveal(), ReplaceCredentials: true})
	if err == nil {
		t.Fatal("unknown health state accepted")
	}
	testkit.AssertNoSecrets(t, "unknown health state", []byte(err.Error()), secret)
	if !strings.Contains(err.Error(), "unknown state") || !reflect.DeepEqual(credentialSnapshots(t, rig), before) {
		t.Fatal("unknown health state did not reject the write without mutation")
	}
}
