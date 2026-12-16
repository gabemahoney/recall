package store_test

// Scope: durable Cutover Purge initialization, population-only fixing,
// refusal, completion and atomic rollback. Physical deletion, full-schema
// preservation and batch budgets belong to connector_purge_test.go.

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func purgeStateListing(t *testing.T, s *store.Store, instance string, natives ...string) []string {
	t.Helper()
	var ds []store.ConversationDescriptor
	var refs []string
	for _, native := range natives {
		ds = append(ds, store.ConversationDescriptor{Instance: instance, NativeID: native, Kind: string(ingest.ConversationPublicChannel)})
		refs = append(refs, instance+":"+native)
	}
	must(t, s.SyncIncludedConversations(t.Context(), instance, ds), "record listing")
	return refs
}

func requirePurgeState(t *testing.T, s *store.Store, want store.ConnectorPurge, population, unfinished []string) {
	t.Helper()
	got, err := s.GetConnectorPurge(t.Context(), want.Instance)
	must(t, err, "read purge")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("purge = %+v, want %+v", got, want)
	}
	for _, set := range []struct {
		table string
		want  []string
	}{{"connector_purge_population", population}, {"connector_purge_conversations", unfinished}} {
		got := tpStrings(t, s.DB(), `SELECT conversation_ref FROM `+set.table+` WHERE instance = ? ORDER BY conversation_ref`, want.Instance)
		if !slices.Equal(got, set.want) {
			t.Fatalf("%s = %v, want %v", set.table, got, set.want)
		}
	}
}

func TestConnectorPurgeState_CapturesOnceAndFixesOnlyThePopulation(t *testing.T) {
	ctx := t.Context()
	h := testkit.OpenEmptyStore(t)
	testkit.RecordTopicTx(t, h.Store)
	instance := testkit.ContractInstance
	a, b, c := testkit.ContractConversationNative, testkit.ContractConversationNativeOther, testkit.ContractConversationNativeExcluded
	population := purgeStateListing(t, h.Store, instance, a, b, c)
	purgeStateListing(t, h.Store, instance, a, b) // c was already deselected at cutover.
	other := purgeStateListing(t, h.Store, testkit.ContractInstanceOther, a)
	if _, err := h.Store.GetConnectorPurge(ctx, instance); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("before initialization: %v, want ErrNotFound", err)
	}
	pending := store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStatePending}
	got, err := h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "initialize purge")
	if got != pending {
		t.Fatalf("initial record = %+v, want %+v", got, pending)
	}
	requirePurgeState(t, h.Store, pending, population, nil)
	if _, err := h.Store.GetConnectorHealth(ctx, instance); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("health before any cycle = %v, want ErrNotFound", err)
	}
	// A later listing adds a record, then omits it. Neither operation extends
	// the captured population or gives the newcomer to the purge.
	purgeStateListing(t, h.Store, instance, "newcomer")
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	_, err = h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "reinitialize pending")
	requirePurgeState(t, h.Store, pending, population, nil)
	listing := purgeStateListing(t, h.Store, instance, a)
	at := testkit.ContractEpoch.Add(time.Hour)
	want := store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStateRunning, FixedAt: at, ConversationCount: 2}
	got, err = h.Store.FixConnectorPurge(ctx, instance, listing, at)
	must(t, err, "fix purge")
	if got != want {
		t.Fatalf("fixed record = %+v, want %+v", got, want)
	}
	requirePurgeState(t, h.Store, want, nil, population[1:])
	// Listing changes and repeated entry points cannot replace a fixed set,
	// change its original count/time or complete unfinished work.
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	listing = purgeStateListing(t, h.Store, instance, b)
	_, err = h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "reinitialize running")
	_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at.Add(time.Hour))
	must(t, err, "repeat fix")
	_, err = h.Store.CompleteConnectorPurge(ctx, instance, at.Add(2*time.Hour))
	must(t, err, "completion while unfinished")
	requirePurgeState(t, h.Store, want, nil, population[1:])
	for _, ref := range append(append(slices.Clone(population), instance+":newcomer"), other...) {
		_, err := h.Store.GetConversation(ctx, ref)
		must(t, err, "lifecycle keeps conversation")
	}
	if _, err := h.Store.GetConnectorPurge(ctx, testkit.ContractInstanceOther); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("other instance's purge = %v, want absent", err)
	}
}

func TestConnectorPurgeState_RefusalUsesPopulationAndClearsOnSafeFix(t *testing.T) {
	ctx := t.Context()
	h := testkit.OpenEmptyStore(t)
	testkit.RecordTopicTx(t, h.Store)
	instance := testkit.ContractInstance
	a, b := testkit.ContractConversationNative, testkit.ContractConversationNativeOther
	population := purgeStateListing(t, h.Store, instance, a, b)
	_, err := h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "initialize purge")
	listing := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNativeExcluded)
	at := testkit.ContractEpoch
	want := store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStatePending, RefusedAt: at, RefusedPopulationSize: 2}
	_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at)
	must(t, err, "refuse whole population")
	requirePurgeState(t, h.Store, want, population, nil)
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	_, err = h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "reinitialize refused")
	requirePurgeState(t, h.Store, want, population, nil)
	// More newly recorded conversations cannot dilute the guard, and a
	// second refusal durably replaces its timestamp, not its population size.
	listing = purgeStateListing(t, h.Store, instance, testkit.ContractConversationNativeExcluded, "another-newcomer")
	want.RefusedAt = at.Add(time.Hour)
	_, err = h.Store.FixConnectorPurge(ctx, instance, listing, want.RefusedAt)
	must(t, err, "refuse despite newcomers")
	requirePurgeState(t, h.Store, want, population, nil)
	listing = purgeStateListing(t, h.Store, instance, a)
	want = store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStateRunning, FixedAt: at.Add(2 * time.Hour), ConversationCount: 1}
	_, err = h.Store.FixConnectorPurge(ctx, instance, listing, want.FixedAt)
	must(t, err, "safe fix after refusal")
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	requirePurgeState(t, h.Store, want, nil, population[1:])
	convs, err := h.Store.ListConversations(ctx, instance)
	must(t, err, "read retained conversations")
	if len(convs) != 4 {
		t.Fatalf("fix/refusal retained %d conversations, want 4", len(convs))
	}
}

func TestConnectorPurgeState_EmptySetCompletesPermanently(t *testing.T) {
	for _, scenario := range []string{"empty population", "empty population with later record", "all population listed"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			instance := testkit.ContractInstance
			var listing []string
			if scenario == "all population listed" {
				listing = purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative)
			}
			_, err := h.Store.EnsureConnectorPurge(ctx, instance)
			must(t, err, "initialize")
			if scenario == "empty population with later record" {
				purgeStateListing(t, h.Store, instance, testkit.ContractConversationNativeOther)
				listing = purgeStateListing(t, h.Store, instance)
			}
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			_, err = h.Store.EnsureConnectorPurge(ctx, instance)
			must(t, err, "reinitialize pending")
			at := testkit.ContractEpoch
			want := store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStateDone, FixedAt: at, CompletedAt: at}
			_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at)
			must(t, err, "empty fix")
			requirePurgeState(t, h.Store, want, nil, nil)
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			_, err = h.Store.EnsureConnectorPurge(ctx, instance)
			must(t, err, "reinitialize done")
			listing = purgeStateListing(t, h.Store, instance)
			_, err = h.Store.FixConnectorPurge(ctx, instance, listing, at.Add(time.Hour))
			must(t, err, "fix done")
			_, err = h.Store.CompleteConnectorPurge(ctx, instance, at.Add(2*time.Hour))
			must(t, err, "complete done")
			requirePurgeState(t, h.Store, want, nil, nil)
			if scenario == "empty population with later record" {
				_, err := h.Store.GetConversation(ctx, testkit.ContractConversationRefOther)
				must(t, err, "newcomer survives empty purge")
			}
		})
	}
}

// Snapshot only the lifecycle's write set and its source records. Batch tests
// own the schema-wide audit; this snapshot detects partially published writes.
func purgeStateSnapshot(t *testing.T, s *store.Store) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, table := range []string{"connector_purges", "connector_purge_population", "connector_purge_conversations", "conversations"} {
		out[table] = cpRows(t, s.DB(), `SELECT * FROM `+table)
	}
	return out
}

func requirePurgeUnchanged(t *testing.T, s *store.Store, before map[string][]string) {
	t.Helper()
	if !reflect.DeepEqual(purgeStateSnapshot(t, s), before) {
		t.Fatal("failed operation changed durable purge or conversation state")
	}
}

func TestConnectorPurgeState_RejectsInputsWithoutMutationOrDisclosure(t *testing.T) {
	ctx := t.Context()
	h := testkit.OpenEmptyStore(t)
	testkit.RecordTopicTx(t, h.Store)
	instance := testkit.ContractInstance
	listing := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative, testkit.ContractConversationNativeOther)
	_, err := h.Store.EnsureConnectorPurge(ctx, instance)
	must(t, err, "initialize")
	listing = purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative)
	before := purgeStateSnapshot(t, h.Store)
	secret := testkit.NewAdminSecret(t)
	bad := secret.Reveal() + "\n"
	at := testkit.ContractEpoch
	type inputCheck struct {
		name string
		run  func() error
	}
	checks := []inputCheck{
		{"initialize instance", func() error { _, err := h.Store.EnsureConnectorPurge(ctx, bad); return err }},
		{"read instance", func() error { _, err := h.Store.GetConnectorPurge(ctx, bad); return err }},
		{"fix instance", func() error { _, err := h.Store.FixConnectorPurge(ctx, bad, nil, at); return err }},
		{"complete instance", func() error { _, err := h.Store.CompleteConnectorPurge(ctx, bad, at); return err }},
	}
	for _, tc := range []struct {
		name string
		refs []string
	}{
		{"malformed reference", []string{instance + ":" + bad}},
		{"foreign reference", []string{testkit.ContractInstanceOther + ":" + secret.Reveal()}},
		{"duplicate reference", []string{listing[0], listing[0]}},
		{"unrecorded reference", []string{instance + ":" + secret.Reveal()}},
		{"missing included reference", nil},
		{"deselected reference", []string{testkit.ContractConversationRefOther}},
	} {
		checks = append(checks, inputCheck{tc.name, func() error { _, err := h.Store.FixConnectorPurge(ctx, instance, tc.refs, at); return err }})
	}
	for _, at := range []time.Time{{}, time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)} {
		checks = append(checks,
			inputCheck{"fix timestamp", func() error { _, err := h.Store.FixConnectorPurge(ctx, instance, listing, at); return err }},
			inputCheck{"completion timestamp", func() error { _, err := h.Store.CompleteConnectorPurge(ctx, instance, at); return err }})
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			err := check.run()
			if err == nil {
				t.Fatal("invalid input accepted")
			}
			testkit.AssertNoSecrets(t, "purge error", []byte(err.Error()), secret)
			requirePurgeUnchanged(t, h.Store, before)
		})
	}
	testkit.Restart(t, h)
	testkit.RecordTopicTx(t, h.Store)
	requirePurgeUnchanged(t, h.Store, before)
	// Supported times normalize to whole UTC seconds; counts/states are
	// derived by these APIs and are never caller-supplied fields.
	local := at.In(time.FixedZone("fixture", 2*60*60)).Add(123 * time.Millisecond)
	_, err = h.Store.FixConnectorPurge(ctx, instance, listing, local)
	must(t, err, "normalized timestamp")
	requirePurgeState(t, h.Store, store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStateRunning,
		FixedAt: at, ConversationCount: 1}, nil, []string{testkit.ContractConversationRefOther})
}

func TestConnectorPurgeState_RejectsMalformedStoredIdentities(t *testing.T) {
	for _, phase := range []string{"capture", "fix"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			instance := testkit.ContractInstance
			listing := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative, testkit.ContractConversationNativeOther)
			if phase == "fix" {
				_, err := h.Store.EnsureConnectorPurge(ctx, instance)
				must(t, err, "initialize")
			}
			purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative)
			secret := testkit.NewAdminSecret(t)
			native := secret.Reveal() + "\n"
			// Keep the schema's ref/native equality and foreign keys intact:
			// identifier grammar is the application boundary under test.
			tx, err := h.Store.DB().BeginTx(ctx, nil)
			must(t, err, "begin malformed fixture")
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, `PRAGMA defer_foreign_keys = ON`)
			must(t, err, "defer fixture references")
			_, err = tx.ExecContext(ctx, `UPDATE conversations SET ref = ?, native_id = ? WHERE ref = ?`, instance+":"+native, native, listing[1])
			must(t, err, "malformed stored identity")
			_, err = tx.ExecContext(ctx, `UPDATE connector_purge_population SET conversation_ref = ? WHERE conversation_ref = ?`, instance+":"+native, listing[1])
			must(t, err, "malformed population identity")
			must(t, tx.Commit(), "commit malformed fixture")
			before := purgeStateSnapshot(t, h.Store)
			if phase == "capture" {
				_, err = h.Store.EnsureConnectorPurge(ctx, instance)
			} else {
				_, err = h.Store.FixConnectorPurge(ctx, instance, listing[:1], testkit.ContractEpoch)
			}
			if err == nil {
				t.Fatal("malformed stored conversation accepted")
			}
			testkit.AssertNoSecrets(t, "stored identity error", []byte(err.Error()), secret)
			requirePurgeUnchanged(t, h.Store, before)
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			requirePurgeUnchanged(t, h.Store, before)
		})
	}
}

func TestConnectorPurgeState_RejectsInvalidStoredCombinations(t *testing.T) {
	for _, tc := range []struct {
		name, update string
	}{
		{"unknown state", `state = 'unsupported'`},
		{"pending with fixed fields", `fixed_at = 1, conversation_count = 1`},
		{"running with zero count", `state = 'running', fixed_at = 1, conversation_count = 0`},
		{"running with refusal", `state = 'running', fixed_at = 1, conversation_count = 1, refused_at = 1, refused_population_size = 1`},
		{"done without completion", `state = 'done', fixed_at = 1, conversation_count = 1`},
		{"timestamp outside supported range", `refused_at = 253402300800, refused_population_size = 1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			instance := testkit.ContractInstance
			_, err := h.Store.EnsureConnectorPurge(ctx, instance)
			must(t, err, "initialize")
			// These cross-field rules are deliberately application-enforced.
			cpExec(t, h.Store.DB(), `UPDATE connector_purges SET `+tc.update+` WHERE instance = ?`, instance)
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			before := purgeStateSnapshot(t, h.Store)
			for _, op := range []func() (store.ConnectorPurge, error){
				func() (store.ConnectorPurge, error) { return h.Store.GetConnectorPurge(ctx, instance) },
				func() (store.ConnectorPurge, error) { return h.Store.EnsureConnectorPurge(ctx, instance) },
				func() (store.ConnectorPurge, error) {
					return h.Store.FixConnectorPurge(ctx, instance, nil, testkit.ContractEpoch)
				},
				func() (store.ConnectorPurge, error) {
					return h.Store.CompleteConnectorPurge(ctx, instance, testkit.ContractEpoch)
				},
			} {
				if _, err := op(); err == nil {
					t.Fatal("invalid stored purge accepted")
				}
				requirePurgeUnchanged(t, h.Store, before)
			}
		})
	}
}

func TestConnectorPurgeState_TransactionalFailuresPublishNothing(t *testing.T) {
	for _, phase := range []string{"initialize", "refuse", "fix after refusal"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			h := testkit.OpenEmptyStore(t)
			testkit.RecordTopicTx(t, h.Store)
			instance := testkit.ContractInstance
			population := purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative, testkit.ContractConversationNativeOther)
			var listing []string
			if phase != "initialize" {
				_, err := h.Store.EnsureConnectorPurge(ctx, instance)
				must(t, err, "initialize")
				purgeStateListing(t, h.Store, instance)
				_, err = h.Store.FixConnectorPurge(ctx, instance, nil, testkit.ContractEpoch)
				must(t, err, "initial refusal")
				if phase == "fix after refusal" {
					listing = purgeStateListing(t, h.Store, instance, testkit.ContractConversationNative)
				}
			}
			trigger := "AFTER INSERT ON connector_purge_population"
			if phase == "refuse" {
				trigger = "AFTER UPDATE OF refused_at ON connector_purges"
			} else if phase == "fix after refusal" {
				trigger = "AFTER UPDATE OF state ON connector_purges"
			}
			cpExec(t, h.Store.DB(), `CREATE TRIGGER purge_state_fault `+trigger+` BEGIN SELECT RAISE(ABORT, 'purge fixture failure'); END`)
			// The temp state owns the trigger; remove it through the current
			// handle before Restart's registered close runs at test cleanup.
			faultInstalled := true
			removeFault := func() {
				if faultInstalled {
					cpExec(t, h.Store.DB(), `DROP TRIGGER IF EXISTS purge_state_fault`)
					faultInstalled = false
				}
			}
			t.Cleanup(removeFault)
			before := purgeStateSnapshot(t, h.Store)
			var err error
			if phase == "initialize" {
				_, err = h.Store.EnsureConnectorPurge(ctx, instance)
			} else {
				_, err = h.Store.FixConnectorPurge(ctx, instance, listing, testkit.ContractEpoch.Add(time.Hour))
			}
			if err == nil {
				t.Fatal("injected transaction failure did not fail")
			}
			if strings.Contains(err.Error(), "purge fixture failure") {
				t.Fatal("purge error exposed SQLite diagnostics")
			}
			requirePurgeUnchanged(t, h.Store, before)
			removeFault()
			testkit.Restart(t, h)
			testkit.RecordTopicTx(t, h.Store)
			requirePurgeUnchanged(t, h.Store, before)
			if phase == "initialize" {
				_, err = h.Store.EnsureConnectorPurge(ctx, instance)
				must(t, err, "retry initialize")
				requirePurgeState(t, h.Store, store.ConnectorPurge{Instance: instance, State: store.ConnectorPurgeStatePending}, population, nil)
			} else {
				_, err = h.Store.FixConnectorPurge(ctx, instance, listing, testkit.ContractEpoch.Add(time.Hour))
				must(t, err, "retry fix/refusal")
			}
		})
	}
}
