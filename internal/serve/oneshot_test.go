package serve_test

// The per-probe deadline and semantic-off construction of
// OpenOneshotAvailability's provider, plus both providers' real Catch-Up
// adapters over changing store state and read-only missing-record defaults.
//
// Scope: with no WithOneshotProbeTimeout, or with a deadline that is not
// positive, the one-shot provider's probes run on serve's own deadline
// (availability.DefaultProbeTimeout), which a real one-shot CLI keeps;
// with a positive deadline they run on it. The deadline is read from what
// a probe reports: a chunker probe whose dependency never answers, run
// under a context already cancelled, reports its timeout reason at once,
// and that reason names the deadline the probe ran on
// (availability.FormatTimeoutReason). No case waits for a deadline.
//
// Not here: how a probe enforces its deadline
// (internal/availability/probes_test.go), cmd/recall's test seam that
// passes the option (cmd/recall/testmain_test.go), and the provider's
// connector and ingest-source wiring (connector_health_test.go).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Off wiring must bypass backend constructors as well as probes. Serial:
// malformed overrides are in-process only, never passed to a child launcher.
func TestOpenOneshotAvailability_SemanticOff(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, "://invalid")
	t.Setenv(config.LLMEndpointEnvVar, "://invalid")
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprint("explicit snapshot=", explicit), func(t *testing.T) {
			h := testkit.Load(t, testkit.Options{Channels: []string{}})
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			var sink bytes.Buffer
			opts := []serve.OneshotOption{serve.WithOneshotReadOnly(), serve.WithOneshotProbeTimeout(testkit.ProbeBackstopTimeout)}
			if explicit {
				testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
				opts = append(opts, serve.WithOneshotSemanticSearch(false))
			}
			o, err := serve.OpenOneshotAvailability(h.StateDir, &sink, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			p := o.Provider.(*availability.Probes)
			if p.Embedder != nil || p.Chunker != nil || p.Timeout != testkit.ProbeBackstopTimeout {
				t.Fatalf("off provider resolved a backend or lost timeout: %+v", p)
			}
			st := p.Status(t.Context())
			if st.Query != (availability.PathStatus{State: availability.StateOperational}) || st.Ingest.Reason != availability.ReasonNoIngestSource || st.SemanticSearch == nil || *st.SemanticSearch != (availability.SemanticSearchStatus{State: testkit.StatusSemanticSearchOff, Reason: availability.ReasonSemanticSearchOff}) {
				t.Fatalf("off status: %+v", st)
			}
			if sink.Len() != 0 {
				t.Fatalf("off constructor/probes warned: %s", &sink)
			}
			// Upgrade remains live even though the switch snapshot is fixed.
			testkit.SeedUpgradeState(t, h.Store.DB(), 1, 2)
			if got := p.QueryVerdict(t.Context()); got.Reason != availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 1, Total: 2}) || !got.SemanticSearchOff {
				t.Fatalf("upgrade verdict: %+v", got)
			}
		})
	}
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	o, err := serve.OpenOneshotAvailability(dir, io.Discard, serve.WithOneshotReadOnly())
	if o != nil {
		_ = o.Close()
	}
	if !errors.Is(err, core.ErrNoDatabase) {
		t.Fatalf("off read-only provider initialized missing DB: %v", err)
	}
}

// TestOpenOneshotAvailability_ProbeTimeout: the deadline the one-shot
// provider's probes run on, per WithOneshotProbeTimeout.
func TestOpenOneshotAvailability_ProbeTimeout(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	for _, tc := range []struct {
		name string
		opts []serve.OneshotOption
		want time.Duration
	}{
		{"no option keeps serve's deadline", nil, availability.DefaultProbeTimeout},
		{"zero keeps serve's deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(0)}, availability.DefaultProbeTimeout},
		{"negative keeps serve's deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(-time.Second)}, availability.DefaultProbeTimeout},
		{"positive is the deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(testkit.ProbeBackstopTimeout)}, testkit.ProbeBackstopTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, err := serve.OpenOneshotAvailability(t.TempDir(), io.Discard, tc.opts...)
			if err != nil {
				t.Fatalf("OpenOneshotAvailability: %v", err)
			}
			t.Cleanup(func() { _ = o.Close() })
			p, ok := o.Provider.(*availability.Probes)
			if !ok {
				t.Fatalf("one-shot Provider is %T, want *availability.Probes", o.Provider)
			}
			// Replace the built chunker seam, which would dial the closed
			// endpoint, with one that answers only after the test.
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			p.Chunker = availability.HealthCheckFunc(func(context.Context) error {
				<-release
				return nil
			})
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			want := availability.FormatTimeoutReason(availability.ReasonChunkerDown, tc.want)
			if got := p.ProbeChunker(ctx); got.Up || got.Reason != want {
				t.Errorf("chunker probe = %+v, want down with %q (Probes.Timeout %v)", got, want, p.Timeout)
			}
		})
	}
}

// Both constructors retain their real Catch-Up adapter. No runtime is opened
// and no worker runs during status, so any durable change belongs to the read.
func catchUpStatusProvider(t *testing.T, surface string, h *testkit.Handle, semanticSearch bool) *availability.Probes {
	t.Helper()
	dep := core.Deployment{Kind: core.DeploymentOpen}
	if surface == "resident" {
		rt := &serve.Runtime{Store: h.Store, Deployment: dep}
		serve.WithSemanticSearch(semanticSearch)(rt)
		p := rt.BuildAvailabilityProbes(io.Discard)
		p.Timeout = testkit.ProbeBackstopTimeout
		return p
	}
	o, err := serve.OpenOneshotAvailability(h.StateDir, io.Discard,
		serve.WithOneshotDeployment(dep), serve.WithOneshotReadOnly(),
		serve.WithOneshotSemanticSearch(semanticSearch),
		serve.WithOneshotProbeTimeout(testkit.ProbeBackstopTimeout))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	})
	p, ok := o.Provider.(*availability.Probes)
	if !ok {
		t.Fatalf("provider = %T, want *availability.Probes", o.Provider)
	}
	return p
}

func assertCatchUpStatusReadOnly(t *testing.T, p *availability.Probes, dir string, want *availability.CatchUpProgress) {
	t.Helper()
	before := testkit.ReadStartupSnapshot(t, dir)
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	got := p.Status(ctx)
	if !reflect.DeepEqual(got.CatchUp, want) {
		t.Errorf("Catch-Up = %+v, want %+v", got.CatchUp, want)
	}
	if got.Query != (availability.PathStatus{State: availability.StateOperational}) ||
		got.Ingest != (availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown}) ||
		got.SemanticSearch != nil || got.Upgrade != nil {
		t.Errorf("Catch-Up changed availability: %+v", got)
	}
	if after := testkit.ReadStartupSnapshot(t, dir); !reflect.DeepEqual(after, before) {
		t.Fatal("status changed durable data or schema")
	}
}

func TestAvailabilityCatchUp_RealProvidersReadFreshBothFamilies(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, testkit.WriteFakeConceptTableJSON(t))
	for _, surface := range []string{"resident", "oneshot"} {
		t.Run(surface, func(t *testing.T) {
			h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
			testkit.RecordTopicTx(t, h.Store)
			// Drain the fixture synchronously before seeding this episode.
			// The remaining stored corpus also participates in the purity check.
			h.JSONL.DrainQueues(t)
			testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
			ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
			defer cancel()
			for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
				if err := h.Store.EnqueuePending(ctx, store.PendingWork{Kind: kind}); err != nil {
					t.Fatal(err)
				}
			}
			owner := testkit.JSONLPosterID(testkit.JSONLBotOne)
			key := testkit.TopicStoreKeys[0]
			values := testkit.TopicStoreBulkValues(len(testkit.TopicStoreKeys))
			if _, err := h.Store.AddTopicValues(ctx, store.TopicAddRequest{
				Owner: owner, Key: store.TopicAddKey(key), Values: values,
			}, nil); err != nil {
				t.Fatal(err)
			}
			enter := func() {
				t.Helper()
				if err := h.Store.RecordSemanticOffStart(ctx); err != nil {
					t.Fatal(err)
				}
				if err := h.Store.EnterSemanticCatchUp(ctx); err != nil {
					t.Fatal(err)
				}
			}
			complete := func(kind coretype.PendingKind) {
				t.Helper()
				row, found, err := h.Store.ClaimPending(ctx, kind, nil)
				if err != nil || !found {
					t.Fatalf("claim pending %s: found=%v err=%v", kind, found, err)
				}
				if err := h.Store.CompletePending(ctx, row.ID); err != nil {
					t.Fatal(err)
				}
			}
			remove := func(values [][]byte) {
				t.Helper()
				result, err := h.Store.RemoveTopicValues(ctx, store.TopicRemoveRequest{Owner: owner, FoldedKey: key.Folded, Values: values})
				if err != nil || !result.Found {
					t.Fatalf("remove Topic values: found=%v err=%v", result.Found, err)
				}
				for _, removed := range result.Removed {
					if !removed {
						t.Fatal("fixture value was not removed")
					}
				}
			}
			enter()
			beforeOpen := testkit.ReadStartupSnapshot(t, h.StateDir)
			p := catchUpStatusProvider(t, surface, h, true)
			if after := testkit.ReadStartupSnapshot(t, h.StateDir); !reflect.DeepEqual(after, beforeOpen) {
				t.Fatal("provider construction changed durable data or schema")
			}
			// Two message jobs plus the seeded values; no production count is
			// used to calculate any expected progress figure.
			total := int64(2 + len(values))
			assertCatchUpStatusReadOnly(t, p, h.StateDir, &availability.CatchUpProgress{InProgress: true, Total: total})
			complete(coretype.PendingEmbed)
			remove(values[:1])
			assertCatchUpStatusReadOnly(t, p, h.StateDir, &availability.CatchUpProgress{InProgress: true, Done: 2, Total: total})
			// A new episode snapshot changes both the record and remaining;
			// a provider that caches either at construction is now wrong.
			if err := h.Store.EnqueuePending(ctx, store.PendingWork{Kind: coretype.PendingChunk}); err != nil {
				t.Fatal(err)
			}
			enter()
			total++
			assertCatchUpStatusReadOnly(t, p, h.StateDir, &availability.CatchUpProgress{InProgress: true, Done: 2, Total: total})
			remove(values[1:])
			complete(coretype.PendingChunk)
			complete(coretype.PendingChunk)
			// Status must omit completed work without clearing the active
			// record itself; the before/after snapshot includes that record.
			assertCatchUpStatusReadOnly(t, p, h.StateDir, nil)
		})
	}
}

func TestAvailabilityCatchUp_MissingRecordNeverMigrates(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	t.Setenv(config.FakeConceptTablePathEnvVar, testkit.WriteFakeConceptTableJSON(t))
	for _, surface := range []string{"resident", "oneshot"} {
		for _, missing := range []string{"table", "row"} {
			t.Run(surface+"/"+missing, func(t *testing.T) {
				h := testkit.Load(t)
				testkit.RecordTopicTx(t, h.Store)
				testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
				if missing == "row" {
					if err := h.Store.RecordSemanticOffStart(t.Context()); err != nil {
						t.Fatal(err)
					}
					if _, err := h.Store.DB().ExecContext(t.Context(), "DELETE FROM semantic_catch_up"); err != nil {
						t.Fatal(err)
					}
				}
				before := testkit.ReadStartupSnapshot(t, h.StateDir)
				rows, present := before.Rows["semantic_catch_up"]
				if present != (missing == "row") || len(rows) != 0 {
					t.Fatal("fixture does not have the requested missing record")
				}
				p := catchUpStatusProvider(t, surface, h, true)
				if p.CatchUp == nil {
					t.Fatal("Catch-Up reader is not wired")
				}
				ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
				defer cancel()
				if result := p.ProbeCatchUp(ctx); result.Err != nil || result.Snapshot != (availability.CatchUpSnapshot{}) {
					t.Fatalf("missing record probe = %+v, want successful empty snapshot", result)
				}
				assertCatchUpStatusReadOnly(t, p, h.StateDir, nil)
				if after := testkit.ReadStartupSnapshot(t, h.StateDir); !reflect.DeepEqual(after, before) {
					t.Fatal("read-only provider created or migrated missing state")
				}
			})
		}
	}
}

func TestAvailabilityCatchUp_RealProvidersOffSkipReader(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	for _, surface := range []string{"resident", "oneshot"} {
		t.Run(surface, func(t *testing.T) {
			h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
			testkit.RecordTopicTx(t, h.Store)
			h.JSONL.DrainQueues(t)
			ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
			defer cancel()
			if err := h.Store.EnqueuePending(ctx, store.PendingWork{Kind: coretype.PendingEmbed}); err != nil {
				t.Fatal(err)
			}
			if err := h.Store.RecordSemanticOffStart(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h.Store.EnterSemanticCatchUp(ctx); err != nil {
				t.Fatal(err)
			}
			snapshot, err := h.Store.ReadSemanticCatchUp(ctx)
			if err != nil || !snapshot.Record.CatchUp || snapshot.Record.Total != 1 || snapshot.Remaining.Total() != 1 {
				t.Fatalf("fixture lacks an active stored episode: %+v, %v", snapshot, err)
			}
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			before := testkit.ReadStartupSnapshot(t, h.StateDir)
			p := catchUpStatusProvider(t, surface, h, false)
			if !p.SemanticSearchOff || p.CatchUp == nil {
				t.Fatal("constructor lost the held off switch or real Catch-Up reader")
			}
			realReader := p.CatchUp
			var calls atomic.Int32
			p.CatchUp = func(ctx context.Context) (availability.CatchUpSnapshot, error) {
				calls.Add(1)
				return realReader(ctx)
			}
			// Changing disk config cannot change this provider's held switch.
			testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
			got := p.Status(ctx)
			if got.CatchUp != nil || got.SemanticSearch == nil || *got.SemanticSearch != (availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff}) ||
				got.Query != (availability.PathStatus{State: availability.StateOperational}) || got.Ingest != (availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}) {
				t.Errorf("off status: %+v", got)
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("off full status called the real Catch-Up reader %d times, want zero", n)
			}
			if after := testkit.ReadStartupSnapshot(t, h.StateDir); !reflect.DeepEqual(after, before) {
				t.Fatal("off provider construction/status changed durable data or schema")
			}
		})
	}
}
