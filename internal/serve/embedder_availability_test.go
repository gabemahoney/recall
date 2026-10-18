package serve_test

// b.dwj: queued inference must not turn the resident or one-shot health
// provider into a false outage for Topic search, message search or status.
// Metadata outages still refuse reads and recover without rebuilding providers.

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/testkit"
)

func TestEmbedderAvailability_QueuedInferenceAndMetadataRecovery(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	backend := testkit.StartFakeTEIServer(t)
	chunker := testkit.StartFakeLlamaServer(t)
	upstream, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var inferenceRequests atomic.Int64
	queued := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/embed" {
			inferenceRequests.Add(1)
			// This is an injected backend queue delay, not a synchronization
			// sleep: every inference exceeds the production probe budget.
			timer := time.NewTimer(2 * availability.DefaultProbeTimeout)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(queued.Close)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierTEI)
	t.Setenv(config.TEIEndpointEnvVar, queued.URL)
	t.Setenv(config.LLMEndpointEnvVar, chunker.URL)
	embedder, err := tei.New(tei.Options{BaseURL: queued.URL, RequestTimeout: testkit.ProbeBackstopTimeout})
	if err != nil {
		t.Fatal(err)
	}
	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	h := testkit.Load(t, testkit.Options{
		JSONL:    &testkit.JSONLOptions{},
		Embedder: &testkit.EmbedderOptions{ConceptTable: concepts},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	dep := healthDeployment(healthInstance(testkit.JSONLInstance, true))
	owner := testkit.JSONLPosterID(testkit.JSONLBotOne)
	ctx := context.Background()
	if err := h.Store.RecordTopicModelAtNormalStart(ctx, backend.ModelID()); err != nil {
		t.Fatal(err)
	}
	if _, err := core.TopicAdd(ctx, h.Store, core.TopicAddRequest{
		TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)},
		Key:          testkit.TopicSemanticKeyA, KeySupplied: true,
		Values: testkit.CoreTopicStrings(testkit.TopicSemanticBoth),
	}, core.WithTopicDeployment(dep)); err != nil {
		t.Fatal(err)
	}
	testkit.SeedTopicVectors(t, h.Store, owner, h.Embedder, nil)
	filter, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatal(err)
	}
	for name, build := range healthProviders {
		t.Run(name, func(t *testing.T) {
			probes := build(t, h.Store, h.StateDir, dep)
			// Up assertions use the guide's backstop, so host speed cannot
			// decide this regression. The inference count proves health
			// never enters the queue, even with that relaxed deadline.
			probes.Timeout = testkit.ProbeBackstopTimeout
			for _, phase := range []struct {
				name string
				up   bool
			}{
				{"queued", true}, {"metadata outage", false}, {"recovered", true},
			} {
				t.Run(phase.name, func(t *testing.T) {
					backend.SetHealthy(phase.up)
					before := inferenceRequests.Load()
					status := core.Status(ctx, probes, core.StatusAudience{})
					if phase.up {
						if status.Query.State != availability.StateOperational || status.Query.Reason != "" {
							t.Errorf("healthy queued backend: query status = %+v", status.Query)
						}
					} else if status.Query.State != availability.StateNotOperational || status.Query.Reason != availability.ReasonEmbedderDown {
						t.Errorf("metadata outage: query status = %+v", status.Query)
					}
					if got := inferenceRequests.Load() - before; got != 0 {
						t.Errorf("status submitted %d inference requests; want none", got)
					}
					for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
						before := inferenceRequests.Load()
						request := core.TopicSearchRequest{
							TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)},
							Text:         testkit.TopicSemanticQuery, TextSupplied: true,
							Mode: mode, ModeSupplied: true,
						}
						opts := []core.TopicOption{core.WithTopicDeployment(dep), core.WithTopicSearchEmbedder(embedder, func(ctx context.Context) bool {
							return probes.ProbeEmbedder(ctx).Up
						})}
						var page core.TopicSearchResult
						var err error
						if name == "oneshot" {
							page, err = core.TopicSearchStateDir(ctx, h.StateDir, request, opts...)
						} else {
							page, err = core.TopicSearch(ctx, h.Store, request, opts...)
						}
						if phase.up {
							if err != nil || len(page.Results) != 1 || page.Results[0].Value != testkit.TopicSemanticBoth {
								t.Errorf("%s Topic search = %+v, %v; want seeded value", mode, page, err)
							}
						} else if !errors.Is(err, core.ErrTopicEmbedderUnavailable) {
							t.Errorf("%s Topic outage error = %v", mode, err)
						}
						wantEmbeds := int64(0)
						if phase.up {
							wantEmbeds = 1
						}
						if got := inferenceRequests.Load() - before; got != wantEmbeds {
							t.Errorf("%s Topic search submitted %d inference requests; want %d", mode, got, wantEmbeds)
						}
						before = inferenceRequests.Load()
						messageRequest := core.PageRequest{
							Filter: filter, Text: testkit.JSONLTokenChannelOne, Mode: coretype.RetrievalMode(mode),
						}
						queryOpts := []core.QueryOption{core.WithAvailability(probes), core.WithEmbedder(embedder)}
						var messages *core.Page
						if name == "oneshot" {
							messages, err = core.QueryPageStateDir(ctx, h.StateDir, messageRequest, testkit.OpenVisibility, queryOpts...)
						} else {
							messages, err = core.QueryPage(ctx, h.Store, messageRequest, testkit.OpenVisibility, queryOpts...)
						}
						if phase.up {
							if err != nil || messages == nil || len(messages.Results) == 0 {
								t.Errorf("%s message search = %+v, %v; want messages", mode, messages, err)
							}
						} else {
							var refusal *core.QueryRefusalError
							if !errors.As(err, &refusal) || refusal.Reason != availability.ReasonEmbedderDown {
								t.Errorf("%s message outage error = %v; want QueryRefusalError", mode, err)
							}
						}
						if got := inferenceRequests.Load() - before; got != wantEmbeds {
							t.Errorf("%s message search submitted %d inference requests; want %d", mode, got, wantEmbeds)
						}
					}
				})
			}
		})
	}
}
