package core_test

// Scope: instance-scoped purge orchestration over the real store, injected
// timestamps, committed progress and the separate completion-write gap.
// Store lifecycle/atomicity and physical batch deletion have their own tests;
// connector cycle eligibility and ordering belong to the runner tests.

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func purgeCoreCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Reinstall both the observer and deterministic spacing clock after restart.
func purgeCoreObserve(t *testing.T, rig *testkit.ConnectorRig) *testkit.TopicTxRecorder {
	t.Helper()
	s := rig.Handle.Store
	s.SetClock(rig.Clock.Now)
	s.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		rig.Clock.Sleep(ctx, d)
		return ctx.Err()
	})
	rec := testkit.RecordTopicTx(t, s)
	t.Cleanup(func() { testkit.CheckTopicTxUntagged(t, rec.Records()) })
	return rec
}

func requireCorePurge(t *testing.T, ci *core.ConnectorInstance, want core.ConnectorPurge) {
	t.Helper()
	got, exists, err := ci.Purge(t.Context())
	purgeCoreCheck(t, err)
	if !exists || !reflect.DeepEqual(got, want) {
		t.Fatalf("purge exists=%v, record=%+v, want %+v", exists, got, want)
	}
}

func TestConnectorPurge_InstanceScopeAndInjectedClock(t *testing.T) {
	ctx := t.Context()
	a, b := testkit.ContractConversationNative, testkit.ContractConversationNativeOther
	rig, ci := connectorInstance(t, a, b)
	purgeCoreObserve(t, rig)
	other := rig.Instance(t, testkit.ContractInstanceOther)
	purgeCoreCheck(t, other.SyncConversations(ctx, []ingest.Conversation{testkit.FakeConversation(a), testkit.FakeConversation(b)}))
	for _, instance := range []*core.ConnectorInstance{ci, other} {
		if _, exists, err := instance.Purge(ctx); err != nil || exists {
			t.Fatalf("ordinary listing initialized purge: exists=%v, error=%v", exists, err)
		}
		for _, native := range []string{a, b} {
			msg := testkit.FakeNewMessage(native, testkit.ContractMessageNative, testkit.ContractPosterNative, testkit.ContractMessageText)
			_, err := instance.ApplyMessage(ctx, testkit.FakeExternalID(native, msg.ID), msg)
			purgeCoreCheck(t, err)
		}
		_, err := instance.EnsurePurge(ctx)
		purgeCoreCheck(t, err)
	}
	pending := core.ConnectorPurge{Instance: ci.Name(), State: core.ConnectorPurgePending}
	purgeCoreCheck(t, ci.ResumePurge(ctx))
	requireCorePurge(t, ci, pending)
	// Only the other instance refuses; both handles use their own namespace
	// even though the two stores of conversations share all native IDs.
	purgeCoreCheck(t, other.SyncConversations(ctx, nil))
	rig.Clock.Advance(time.Hour)
	refused := core.ConnectorPurge{Instance: other.Name(), State: core.ConnectorPurgePending,
		RefusedAt: rig.Clock.Now(), RefusedPopulationSize: 2}
	_, err := other.FixPurge(ctx, nil)
	purgeCoreCheck(t, err)
	requireCorePurge(t, other, refused)
	purgeCoreCheck(t, ci.SyncConversations(ctx, []ingest.Conversation{testkit.FakeConversation(a)}))
	rig.Clock.Advance(time.Hour)
	fixed := core.ConnectorPurge{Instance: ci.Name(), State: core.ConnectorPurgeRunning,
		FixedAt: rig.Clock.Now(), ConversationCount: 1}
	_, err = ci.FixPurge(ctx, []string{a})
	purgeCoreCheck(t, err)
	requireCorePurge(t, ci, fixed)
	rig.Clock.Advance(time.Hour)
	// Message ingestion is unavailable, but a fixed purge must still finish.
	rig.Gate.Close()
	if err := rig.Core.MessageGate(ctx); err == nil {
		t.Fatal("fixture's ingest gate is open")
	}
	purgeCoreCheck(t, ci.ResumePurge(ctx))
	done := fixed
	done.State, done.CompletedAt = core.ConnectorPurgeDone, rig.Clock.Now()
	requireCorePurge(t, ci, done)
	requireCorePurge(t, other, refused)
	rig.Restart(t)
	purgeCoreObserve(t, rig)
	ci, other = rig.Instance(t, ci.Name()), rig.Instance(t, other.Name())
	rig.Clock.Advance(time.Hour)
	_, err = ci.EnsurePurge(ctx)
	purgeCoreCheck(t, err)
	purgeCoreCheck(t, ci.ResumePurge(ctx))
	requireCorePurge(t, ci, done)
	requireCorePurge(t, other, refused)
	for _, check := range []struct {
		instance *core.ConnectorInstance
		items    int64
	}{{ci, 1}, {other, 2}} {
		n, err := rig.Handle.Store.CountItems(ctx, store.ListFilter{Source: check.instance.Name()})
		purgeCoreCheck(t, err)
		if n != check.items {
			t.Fatalf("%s retained items=%d, want %d", check.instance.Name(), n, check.items)
		}
	}
}

func TestConnectorPurge_ResumesCommittedProgressAndCompletionGap(t *testing.T) {
	for _, failure := range []string{"cancellation", "batch write", "completion write"} {
		t.Run(failure, func(t *testing.T) {
			ctx := t.Context()
			a, b, c := testkit.ContractConversationNative, testkit.ContractConversationNativeOther, testkit.ContractConversationNativeExcluded
			rig, ci := connectorInstance(t, a, b, c)
			purgeCoreObserve(t, rig)
			for _, native := range []string{b, c} {
				msg := testkit.FakeNewMessage(native, testkit.ContractMessageNative, testkit.ContractPosterNative, testkit.ContractMessageText)
				_, err := ci.ApplyMessage(ctx, testkit.FakeExternalID(native, msg.ID), msg)
				purgeCoreCheck(t, err)
			}
			_, err := ci.EnsurePurge(ctx)
			purgeCoreCheck(t, err)
			purgeCoreCheck(t, ci.SyncConversations(ctx, []ingest.Conversation{testkit.FakeConversation(a)}))
			fixed := core.ConnectorPurge{Instance: ci.Name(), State: core.ConnectorPurgeRunning,
				FixedAt: rig.Clock.Now(), ConversationCount: 2}
			_, err = ci.FixPurge(ctx, []string{a})
			purgeCoreCheck(t, err)
			requireCorePurge(t, ci, fixed)
			// Completing with unfinished rows must not advance the lifecycle.
			_, err = rig.Handle.Store.CompleteConnectorPurge(ctx, ci.Name(), rig.Clock.Now())
			purgeCoreCheck(t, err)
			requireCorePurge(t, ci, fixed)

			faultInstalled := false
			installFault := func(on string) {
				_, err := rig.Handle.Store.DB().ExecContext(ctx, `CREATE TRIGGER core_purge_fault `+on+` BEGIN SELECT RAISE(ABORT, 'core purge fixture failure'); END`)
				purgeCoreCheck(t, err)
				faultInstalled = true
			}
			removeFault := func() {
				if faultInstalled {
					_, err := rig.Handle.Store.DB().Exec(`DROP TRIGGER core_purge_fault`)
					purgeCoreCheck(t, err)
					faultInstalled = false
				}
			}
			t.Cleanup(removeFault)
			if failure == "completion write" {
				installFault(`AFTER UPDATE OF state ON connector_purges WHEN NEW.state = 'done'`)
			}
			resumeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			committed := 0
			// This interruption observer replaces the recorder. Apply the same
			// shared limit/hold checks to every record, including failed attempts,
			// without retaining its slices. Spacing itself has store coverage.
			rig.Handle.Store.SetTopicTxObserver(func(rec store.TopicTxStats) {
				testkit.CheckTopicTxUntagged(t, []store.TopicTxStats{rec})
				if rec.Kind != store.TopicTxConnectorPurge || !rec.Committed {
					return
				}
				committed++
				requireCorePurge(t, ci, fixed) // Even the final deletion leaves running.
				if committed == 1 {
					rig.Clock.Advance(time.Hour)
					switch failure {
					case "cancellation":
						cancel()
					case "batch write":
						installFault(`AFTER DELETE ON conversations`)
					}
				}
			})
			err = ci.ResumePurge(resumeCtx)
			if err == nil {
				t.Fatal("injected interruption did not fail")
			}
			if failure == "cancellation" && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation identity lost: %v", err)
			}
			if strings.Contains(err.Error(), "core purge fixture failure") {
				t.Fatal("core exposed SQLite diagnostics")
			}
			wantCommits, wantConversations := 1, 2
			if failure == "completion write" {
				wantCommits, wantConversations = 2, 1
			}
			if committed != wantCommits {
				t.Fatalf("committed deletion batches=%d, want %d", committed, wantCommits)
			}
			requireCorePurge(t, ci, fixed)
			conversations, err := ci.Conversations(ctx)
			purgeCoreCheck(t, err)
			if len(conversations) != wantConversations {
				t.Fatalf("conversations after interruption=%d, want %d", len(conversations), wantConversations)
			}
			removeFault()
			rig.Restart(t)
			rec := purgeCoreObserve(t, rig)
			ci = rig.Instance(t, testkit.ContractInstance)
			requireCorePurge(t, ci, fixed)
			// Recovery uses only durable work, with no Ensure/Sync/Fix call.
			rig.Clock.Advance(time.Hour)
			rig.Gate.Close()
			purgeCoreCheck(t, ci.ResumePurge(ctx))
			done := fixed
			done.State = core.ConnectorPurgeDone
			done.CompletedAt = rig.Clock.Now().Truncate(time.Second)
			requireCorePurge(t, ci, done)
			conversations, err = ci.Conversations(ctx)
			purgeCoreCheck(t, err)
			if len(conversations) != 1 || conversations[0].NativeID != a {
				t.Fatalf("after recovery, want only the listed conversation: %+v", conversations)
			}
			if failure == "completion write" {
				for _, record := range rec.Records() {
					if record.Kind == store.TopicTxConnectorPurge {
						t.Fatal("empty unfinished set ran another deletion batch")
					}
				}
			}
			rig.Restart(t)
			purgeCoreObserve(t, rig)
			ci = rig.Instance(t, testkit.ContractInstance)
			requireCorePurge(t, ci, done)
		})
	}
}
