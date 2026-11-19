// Chunker caller-to-wire regressions. Exercise the boundary resolver and
// summary generator through the real llm HTTP client against a capturing
// httptest server; the in-process stubs cannot prove sampling options reach
// llama-server. Reuse the worker suites' boundary and chunk fixtures.
package worker_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/worker"
)

// TestChunker_ExplicitZeroTemperatureWire checks the actual JSON rather
// than the Go temperature field, so changing its representation cannot
// silently restore llama-server's default sampling for either caller.
func TestChunker_ExplicitZeroTemperatureWire(t *testing.T) {
	cases := []struct {
		name    string
		content string
		call    func(*testing.T, llm.Client)
	}{
		{
			name:    "boundary",
			content: `{"decisions":[{"index":1,"split":true}]}`,
			call: func(t *testing.T, client llm.Client) {
				resolver, err := worker.NewLLMBoundaryResolver(client)
				if err != nil {
					t.Fatalf("NewLLMBoundaryResolver: %v", err)
				}
				verdicts, err := resolver.Resolve(t.Context(), borderlineBoundaries(1))
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				if len(verdicts) != 1 || !verdicts[0].Split {
					t.Fatalf("verdicts = %+v, want one split verdict", verdicts)
				}
			},
		},
		{
			name:    "summary",
			content: `{"summary":"a deterministic topic summary"}`,
			call: func(t *testing.T, client llm.Client) {
				h := newSummaryHarness(t)
				chunkIDs := h.seedAndChunk(twoChunkSpecs())
				if len(chunkIDs) != 1 {
					t.Fatalf("chunk ids = %d, want 1", len(chunkIDs))
				}
				generator, err := worker.NewLLMSummaryGenerator(h.store, client)
				if err != nil {
					t.Fatalf("NewLLMSummaryGenerator: %v", err)
				}
				summary, err := generator.Generate(t.Context(), chunkIDs[0])
				if err != nil {
					t.Fatalf("Generate: %v", err)
				}
				if summary != "a deterministic topic summary" {
					t.Fatalf("summary = %q, want canned summary", summary)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			captured := make(chan map[string]any, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/completion" {
					t.Errorf("request = %s %s, want POST /completion", r.Method, r.URL.Path)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode completion request: %v", err)
					http.Error(w, "invalid request JSON", http.StatusBadRequest)
					return
				}
				select {
				case captured <- body:
				default:
					t.Error("unexpected extra completion request")
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]string{"content": tc.content}); err != nil {
					t.Errorf("encode completion response: %v", err)
				}
			}))
			t.Cleanup(srv.Close)
			client, err := llm.New(llm.Options{BaseURL: srv.URL, RequestTimeout: time.Minute})
			if err != nil {
				t.Fatalf("llm.New: %v", err)
			}

			tc.call(t, client)

			select {
			case body := <-captured:
				temperature, present := body["temperature"]
				if !present {
					t.Fatal("/completion body omits temperature; want explicit numeric temperature:0 for greedy decoding")
				}
				if temperature != float64(0) {
					t.Errorf("/completion temperature = %#v, want numeric 0", temperature)
				}
			default:
				t.Fatal("caller sent no completion request")
			}
		})
	}
}
