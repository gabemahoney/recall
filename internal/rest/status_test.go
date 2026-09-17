package rest_test

// REST GET /v1/status binding tests (t3.o7w.kh.33.4s — REST half).
//
// The status handler is a two-line closure: call the injected
// StatusFunc, encode the returned availability.Status as JSON, write
// HTTP 200. Per design decision D2 the endpoint returns 200 for
// EVERY availability state — a down path is DATA, not an HTTP error
// — so a monitoring probe can read the current status even when
// every backend is down. This file pins that D2 rule, the render
// fidelity (body decodes back into a struct DeepEqual to the stub),
// the wire-key contract (via testkit constants), the Content-Type
// header, and the method-guard (405 on a stray POST).
//
// Structural render-only invariant: nothing here imports availability
// probes/aggregation symbols — only the shared status types and
// reason constants — so a future refactor that pulled Probe*
// or Aggregate* into this file would break the invariant on sight.
//
// External test package (rest_test) breaks the import cycle
// testkit → rest → rest_test would otherwise create. The tests
// exercise rest.New + Server.Start against a loopback listener so
// the same registerRoutes + newStatusHandler path a real serve
// process uses is on the wire.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// restStatusCase names one state combination. The stub returns
// case.in; the handler must write it back verbatim with HTTP 200.
type restStatusCase struct {
	name string
	in   availability.Status
}

// restStatusCases enumerates D2 pins: both operational, query-only
// down (embedder), ingest-only down (tail), both-down (DB — the case
// the D2 rule was written for), and an in-progress upgrade that pins
// both paths down with the shared upgrade reason.
func restStatusCases() []restStatusCase {
	prog := availability.UpgradeProgress{InProgress: true, Done: 2, Total: 5}
	progReason := availability.FormatUpgradeReason(prog)
	return []restStatusCase{
		{
			name: "both_operational",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
		},
		{
			name: "query_down_embedder",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
		},
		{
			name: "ingest_down_tail",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
			},
		},
		{
			name: "both_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			},
		},
		{
			name: "upgrade_in_progress",
			in: availability.Status{
				Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Upgrade: &prog,
			},
		},
	}
}

// panicQuery is a QueryFunc that fails the test if invoked — proves
// the status test never trips the query path.
func panicQuery(t *testing.T) rest.QueryFunc {
	return func(context.Context, core.PageRequest) (*core.Page, error) {
		t.Fatalf("Deps.Query should not be invoked from a status test")
		return nil, nil
	}
}

// panicAnnotate is an AnnotateFunc that fails the test if invoked.
func panicAnnotate(t *testing.T) rest.AnnotateFunc {
	return func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
		t.Fatalf("Deps.Annotate should not be invoked from a status test")
		return core.AnnotateResult{}, nil
	}
}

// startStatusServer spins up a rest.Server on an ephemeral loopback
// port with the given StatusFunc, waits for readiness, and returns
// the base URL. t.Cleanup shuts the server down.
func startStatusServer(t *testing.T, stub rest.StatusFunc) string {
	t.Helper()
	srv := rest.New(0, rest.Deps{
		Query:    panicQuery(t),
		Annotate: panicAnnotate(t),
		Status:   stub,
	})
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	var wg sync.WaitGroup
	var startErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		startErr = srv.Start(ctx, ready)
	}()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		cancel()
		wg.Wait()
		t.Fatalf("rest.Server.Start did not signal ready within 3s")
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		if startErr != nil {
			t.Logf("rest.Server.Start returned: %v", startErr)
		}
	})
	return "http://" + srv.Addr()
}

// TestStatusREST_Returns200_EveryVariant is the D2 pin: for every
// state combination the endpoint MUST answer HTTP 200. A future
// regression that returned 503-on-down would trip here.
func TestStatusREST_Returns200_EveryVariant(t *testing.T) {
	for _, tc := range restStatusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			stub := rest.StatusFunc(func(context.Context) availability.Status {
				calls++
				return tc.in
			})
			base := startStatusServer(t, stub)
			resp, err := http.Get(base + rest.StatusPath)
			if err != nil {
				t.Fatalf("GET %s: %v", rest.StatusPath, err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("D2 violation: GET %s returned %d for %s; want 200\nbody=%s",
					rest.StatusPath, resp.StatusCode, tc.name, body)
			}
			if calls != 1 {
				t.Fatalf("StatusFunc called %d times; want exactly 1", calls)
			}
		})
	}
}

// TestStatusREST_BodyMatchesStub_EveryVariant round-trips the body
// through the shared availability.Status and asserts DeepEqual with
// the stub. Proves render-only: any field rename, drop, or transform
// would break the equality.
func TestStatusREST_BodyMatchesStub_EveryVariant(t *testing.T) {
	for _, tc := range restStatusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			stub := rest.StatusFunc(func(context.Context) availability.Status {
				calls++
				return tc.in
			})
			base := startStatusServer(t, stub)
			resp, err := http.Get(base + rest.StatusPath)
			if err != nil {
				t.Fatalf("GET %s: %v", rest.StatusPath, err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatalf("decode body: %v\n--- body ---\n%s", err, body)
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("body did not match stub\nwant: %+v\n got: %+v\nraw: %s",
					tc.in, got, body)
			}
		})
	}
}

// TestStatusREST_BodyKeysMatchTestkitContract pins the wire-level key
// set independently of the round-trip. A struct-tag typo that renamed
// e.g. "reason" to "reasons" would deep-equal against a same-typo
// input; asserting the raw JSON key set against testkit constants
// closes that loophole.
func TestStatusREST_BodyKeysMatchTestkitContract(t *testing.T) {
	for _, tc := range restStatusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			stub := rest.StatusFunc(func(context.Context) availability.Status { return tc.in })
			base := startStatusServer(t, stub)
			resp, err := http.Get(base + rest.StatusPath)
			if err != nil {
				t.Fatalf("GET %s: %v", rest.StatusPath, err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			var m map[string]any
			if err := json.Unmarshal(body, &m); err != nil {
				t.Fatalf("decode body into map: %v", err)
			}
			wantKeys := testkit.StatusTopLevelKeysNoUpgrade
			if tc.in.Upgrade != nil {
				wantKeys = testkit.StatusTopLevelKeysWithUpgrade
			}
			for _, k := range wantKeys {
				if _, ok := m[k]; !ok {
					t.Fatalf("body missing top-level key %q; got keys %v", k, mapKeys(m))
				}
			}
			if tc.in.Upgrade == nil {
				if _, ok := m[testkit.StatusFieldUpgrade]; ok {
					t.Fatalf("nil Status.Upgrade must elide %q; got keys %v",
						testkit.StatusFieldUpgrade, mapKeys(m))
				}
			}
			// Path states expose the right string enum values.
			for _, side := range []struct {
				key  string
				want availability.PathStatus
			}{
				{testkit.StatusFieldQuery, tc.in.Query},
				{testkit.StatusFieldIngest, tc.in.Ingest},
			} {
				child, ok := m[side.key].(map[string]any)
				if !ok {
					t.Fatalf("body.%s: want JSON object", side.key)
				}
				state, _ := child[testkit.StatusFieldState].(string)
				if state != string(side.want.State) {
					t.Fatalf("body.%s.%s = %q; want %q", side.key, testkit.StatusFieldState, state, side.want.State)
				}
				if side.want.State == availability.StateNotOperational {
					reason, _ := child[testkit.StatusFieldReason].(string)
					if reason != side.want.Reason {
						t.Fatalf("body.%s.%s = %q; want %q", side.key, testkit.StatusFieldReason, reason, side.want.Reason)
					}
				} else {
					if _, present := child[testkit.StatusFieldReason]; present {
						t.Fatalf("body.%s: operational path must elide %q", side.key, testkit.StatusFieldReason)
					}
				}
			}
		})
	}
}

// TestStatusREST_ContentTypeJSON pins Content-Type: application/json
// on a status response — a monitoring probe that content-negotiates
// on the response header must see the shared surface's advertised
// JSON media type.
func TestStatusREST_ContentTypeJSON(t *testing.T) {
	stub := rest.StatusFunc(func(context.Context) availability.Status { return restStatusCases()[0].in })
	base := startStatusServer(t, stub)
	resp, err := http.Get(base + rest.StatusPath)
	if err != nil {
		t.Fatalf("GET %s: %v", rest.StatusPath, err)
	}
	defer resp.Body.Close()
	ct := resp.Header.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q; want application/json prefix", ct)
	}
}

// TestStatusREST_NonGETRejectedWith405 pins the method-guard: POST
// (or any non-GET verb) on /v1/status returns 405 with the Allow: GET
// header. StatusFunc must NOT be invoked on the rejection path.
func TestStatusREST_NonGETRejectedWith405(t *testing.T) {
	var calls int
	stub := rest.StatusFunc(func(context.Context) availability.Status {
		calls++
		return restStatusCases()[0].in
	})
	base := startStatusServer(t, stub)
	resp, err := http.Post(base+rest.StatusPath, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST %s: %v", rest.StatusPath, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("stray POST: got %d; want 405", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); allow != http.MethodGet {
		t.Fatalf("Allow header = %q; want %q", allow, http.MethodGet)
	}
	if calls != 0 {
		t.Fatalf("StatusFunc called %d times on rejected verb; want 0", calls)
	}
}

// mapKeys returns the key list of a map, for readable failure
// messages when an expected key set does not match.
func mapKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
