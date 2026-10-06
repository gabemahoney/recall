package acceptance

// Poster records are open (SR-8.1, SR-8.3; Epic 11 AC 1's undeclared
// caller): `recall poster list|get` and recall_poster_list|get never
// refuse on identity or configuration state, are served whenever the
// database is readable, write no query_log rows and carry no
// request_id.
//
// Covered here, as a caller/config-state table over the testkit
// poster-paging fixture (TestPosterOpenRecords). Every row reads the
// same posters on each surface it has (a default list, a k=5 chain to
// its end, a get with a name history and a not-found get) and must
// match the baseline row byte for byte under the runner conventions
// (testkit.CheckPosterEquivalence), not merely succeed:
//
//   - baseline: a connector deployment with no caller declaration,
//     where a message query is refused with "caller identity missing";
//   - the same deployment with the embedder reported down (the fake
//     TEI's health switch);
//   - an invalid connectors.yaml, and a missing one over the instance
//     data: serve refuses to start, a CLI message read fails with the
//     config error, and the CLI poster reads are unchanged.
//
// Every row runs with RECALL_QUERY_LOG on: its reads change the
// query_log row count by zero (before and after, through the testkit
// reader), and no output or error text holds request_id.
//
// Open mode is a separate test (TestPosterOpenRecords_OpenMode): a
// directory holding any poster holds instance data (SR-1.1), so it is
// never in open mode. That test reads an open directory, proves a
// message query there writes a query_log row while the poster reads
// write none, then makes the same directory a connector deployment and
// requires byte-identical poster reads.
//
// Extension points: Epic 12 adds the declared-caller rows (unknown,
// refused, admin) to posterOpenRecordsRows, and Epic 16 adds lookup
// reads to posterOpenRecordsReads.
//
// Not covered here: the parity of each read (poster_surface_parity_test.go),
// availability and gating of message reads (the status and refusal
// tests). Every serve uses connectorServeEnv's fake sidecars.

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// posterOpenRecordsK is the page size of the read set's chain: the
// fixture's twelve posters take three pages.
const posterOpenRecordsK = 5

// posterOpenRead is one read of the read set. A list read continues its
// cursor to the end of the chain.
type posterOpenRead struct {
	name string
	req  testkit.PosterRequest
}

// posterOpenRecordsReads is the read set every fixture row runs.
func posterOpenRecordsReads() []posterOpenRead {
	k := posterOpenRecordsK
	return []posterOpenRead{
		{"list", testkit.PosterRequest{Op: testkit.PosterOpList}},
		{"list chain", testkit.PosterRequest{Op: testkit.PosterOpList, K: &k}},
		{"get", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingWorkMultiID}},
		{"get not found", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingAbsentID}},
	}
}

// readPosterSet runs reads on one surface of h and returns each result
// keyed "<read> page <n>".
func readPosterSet(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, reads []posterOpenRead) map[string]testkit.PosterResult {
	t.Helper()
	out := map[string]testkit.PosterResult{}
	for _, rd := range reads {
		req := rd.req
		for page := 1; ; page++ {
			if page > posterMaxChainPages {
				t.Fatalf("%s %s: chain did not end within %d pages", surface, rd.name, posterMaxChainPages)
			}
			r := runPosterOn(t, ctx, h, surface, req)
			out[fmt.Sprintf("%s page %d", rd.name, page)] = r
			if r.Page == nil || r.Page.NextCursor == nil {
				break
			}
			req = testkit.PosterRequest{Op: testkit.PosterOpList, Cursor: *r.Page.NextCursor}
		}
	}
	return out
}

// assertSameReads fails t unless got (a row's reads on one surface)
// holds the same reads as each baseline surface's, each equivalent.
func assertSameReads(t *testing.T, baseline map[string]map[string]testkit.PosterResult, row, surface string, got map[string]testkit.PosterResult) {
	t.Helper()
	for baseSurface, want := range baseline {
		if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
			t.Errorf("%s %s reads %q; baseline %s reads %q", row, surface,
				slices.Sorted(maps.Keys(got)), baseSurface, slices.Sorted(maps.Keys(want)))
			continue
		}
		for key, r := range got {
			if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
				"baseline " + baseSurface: want[key], row + " " + surface: r,
			}); err != nil {
				t.Errorf("%s: %v", key, err)
			}
		}
	}
}

// assertNoRequestID fails t if any result's output or error text holds
// request_id.
func assertNoRequestID(t *testing.T, surface string, results map[string]testkit.PosterResult) {
	t.Helper()
	for key, r := range results {
		if strings.Contains(string(r.Output), "request_id") || strings.Contains(r.ErrText, "request_id") {
			t.Errorf("%s %s carries request_id:\n%s%s", surface, key, r.Output, r.ErrText)
		}
	}
}

// queryLogCount returns the number of query_log rows of stateDir.
func queryLogCount(t *testing.T, ctx context.Context, stateDir string) int {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("testkit.ReadQueryLogStateDir: %v", err)
	}
	return len(rows)
}

// posterOpenRecordsRow is one caller/config state of the fixture
// directory.
type posterOpenRecordsRow struct {
	name string
	// connectors, when non-nil, is written into the directory before
	// the row; nil keeps the previous row's file.
	connectors *testkit.ConnectorsFixture
	// env is added to the serve and CLI env.
	env func(t *testing.T) []string
	// serves is false when serve must refuse to start: the row reads
	// through the CLI only.
	serves bool
	// check proves the row's state holds, on h.
	check func(t *testing.T, ctx context.Context, h *testkit.ServeHarness)
}

// posterOpenRecordsRows is the caller/config-state table; the first row
// is the baseline.
func posterOpenRecordsRows() []posterOpenRecordsRow {
	browse := queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)})
	invalid, absent := testkit.ConnectorsInvalidUnknownKey(), testkit.ConnectorsAbsent()
	configError := func(f testkit.ConnectorsFixture, problem config.ConnectorsConfigProblem) func(*testing.T, context.Context, *testkit.ServeHarness) {
		return func(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
			res, err := testkit.RunCLIRefusal(ctx, h, browse)
			if err != nil {
				t.Fatalf("CLI message query: %v", err)
			}
			if !res.Refused() {
				t.Fatalf("CLI message query succeeded under %s; want the config error", f.Name)
			}
			assertConfigRefusalLine(t, "CLI message query", res.Text+"\n", h.StateDir, problem, f.Planted)
		}
	}
	return []posterOpenRecordsRow{
		{
			name:   "connector deployment, no caller declaration",
			serves: true,
			check: func(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
				results, err := testkit.RunRefusal(ctx, h, browse)
				if err != nil {
					t.Fatalf("message query: %v", err)
				}
				if err := testkit.CheckRefusal(results, core.RefusalCallerIdentityMissing); err != nil {
					t.Errorf("message query: %v", err)
				}
			},
		},
		{
			name:   "embedder down",
			serves: true,
			env: func(t *testing.T) []string {
				tei := testkit.StartFakeTEIServer(t)
				tei.SetHealthy(false)
				return []string{config.EmbedderEnvVar + "=", config.TEIEndpointEnvVar + "=" + tei.URL}
			},
			check: func(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
				for _, run := range []func(context.Context, *testkit.ServeHarness) (availability.Status, error){testkit.RunCLIStatus, testkit.RunMCPStatus} {
					st, err := run(ctx, h)
					if err != nil {
						t.Fatalf("status: %v", err)
					}
					if st.Query.State == availability.StateOperational {
						t.Errorf("status query = %+v; want the embedder reported down", st.Query)
					}
				}
			},
		},
		{
			name:       "invalid connectors.yaml",
			connectors: &invalid,
			check:      configError(invalid, invalid.Problem),
		},
		{
			name:       "missing connectors.yaml over instance data",
			connectors: &absent,
			check:      configError(absent, config.ConnectorsConfigMissingWithInstanceData),
		},
	}
}

// TestPosterOpenRecords runs the read set in every caller/config state
// of the fixture directory, in table order, against the baseline row.
func TestPosterOpenRecords(t *testing.T) {
	logOn := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
	defer cancel()

	st := testkit.PreparePosterPagingState(t)
	st.Connectors.Write(t, st.StateDir)
	reads := posterOpenRecordsReads()
	var baseline map[string]map[string]testkit.PosterResult

	for i, row := range posterOpenRecordsRows() {
		ok := t.Run(row.name, func(t *testing.T) {
			if row.connectors != nil {
				row.connectors.Write(t, st.StateDir)
			}
			env := slices.Clone(logOn)
			if row.env != nil {
				env = append(env, row.env(t)...)
			}
			var h *testkit.ServeHarness
			surfaces := []string{testkit.StatusSurfaceCLI}
			if row.serves {
				srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: env})
				if err != nil {
					t.Fatalf("testkit.StartServe: %v", err)
				}
				defer func() {
					if err := srv.Close(); err != nil {
						t.Errorf("stop serve: %v", err)
					}
				}()
				h = srv
				surfaces = append(surfaces, testkit.StatusSurfaceMCP)
			} else {
				if code, out := runServeExpectingExit(t, st.StateDir, env); code == 0 {
					t.Fatalf("serve exit code 0; want a refusal to start\n%s", out)
				}
				cli, err := testkit.NewCLIOnlyHarness(st.StateDir, env)
				if err != nil {
					t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
				}
				h = cli
			}
			row.check(t, ctx, h)

			before := queryLogCount(t, ctx, st.StateDir)
			got := map[string]map[string]testkit.PosterResult{}
			for _, surface := range surfaces {
				got[surface] = readPosterSet(t, ctx, h, surface, reads)
				assertNoRequestID(t, surface, got[surface])
			}
			if after := queryLogCount(t, ctx, st.StateDir); after != before {
				t.Errorf("poster reads changed the query_log row count from %d to %d; want no rows", before, after)
			}

			if i == 0 {
				baseline = got
				if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
					"cli": got[testkit.StatusSurfaceCLI]["get page 1"], "mcp": got[testkit.StatusSurfaceMCP]["get page 1"],
				}); err != nil || got[testkit.StatusSurfaceCLI]["get page 1"].Record == nil {
					t.Fatalf("baseline get is not a record on both surfaces: %v", err)
				}
				for _, surface := range surfaces {
					if n := len(got[surface]); n != len(reads)+2 {
						t.Fatalf("baseline %s has %d results; want %d (the chain's three pages)", surface, n, len(reads)+2)
					}
				}
			}
			for _, surface := range surfaces {
				assertSameReads(t, baseline, row.name, surface, got[surface])
			}
		})
		if i == 0 && !ok {
			t.Fatal("the baseline row failed; the other rows have nothing to compare with")
		}
	}
}

// TestPosterOpenRecords_OpenMode reads posters in an open directory (a
// legacy-only corpus: no connectors.yaml, no instance data), where a
// message query succeeds and writes a query_log row while the poster
// reads write none, then makes the directory a connector deployment and
// requires byte-identical poster reads there, where a message query is
// refused.
func TestPosterOpenRecords_OpenMode(t *testing.T) {
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
	defer cancel()

	h := testkit.Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir
	reads := []posterOpenRead{
		{"list", testkit.PosterRequest{Op: testkit.PosterOpList}},
		{"get not found", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingAbsentID}},
	}
	readBoth := func(t *testing.T, srv *testkit.ServeHarness) map[string]map[string]testkit.PosterResult {
		t.Helper()
		before := queryLogCount(t, ctx, stateDir)
		out := map[string]map[string]testkit.PosterResult{}
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			out[surface] = readPosterSet(t, ctx, srv, surface, reads)
			assertNoRequestID(t, surface, out[surface])
		}
		if after := queryLogCount(t, ctx, stateDir); after != before {
			t.Errorf("poster reads changed the query_log row count from %d to %d; want no rows", before, after)
		}
		return out
	}

	open, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: env})
	if err != nil {
		t.Fatalf("testkit.StartServe (open): %v", err)
	}
	baseline := readBoth(t, open)
	for surface, results := range baseline {
		if p := results["list page 1"].Page; p == nil || len(p.Results) != 0 || p.HasMore {
			t.Errorf("open-mode %s list = %s%s; want an empty final page", surface, results["list page 1"].Output, results["list page 1"].ErrText)
		}
		text, rejected, err := testkit.PosterCanonical(results["get not found page 1"])
		if want := (&core.PosterNotFoundError{ID: testkit.PosterPagingAbsentID}).Error(); err != nil || !rejected || text != want {
			t.Errorf("open-mode %s get = %q (rejected %v, err %v); want %q", surface, text, rejected, err, want)
		}
	}
	// The control: in open mode a message query runs and is logged, so
	// the reader sees this directory's rows.
	before := queryLogCount(t, ctx, stateDir)
	if _, err := testkit.RunCLI(ctx, open, testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}); err != nil {
		t.Fatalf("open-mode message query: %v", err)
	}
	if after := queryLogCount(t, ctx, stateDir); after != before+1 {
		t.Fatalf("open-mode message query moved the query_log row count from %d to %d; want one row", before, after)
	}
	if err := open.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}

	absent := t.TempDir()
	deployment, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: env, Connectors: ptr(testkit.ConnectorsMulti(
		filepath.Join(absent, testkit.ConnectorsInstanceWork+".jsonl"),
		filepath.Join(absent, testkit.ConnectorsInstanceHome+".jsonl"),
		filepath.Join(absent, testkit.ConnectorsInstanceDisabled+".jsonl"),
	))})
	if err != nil {
		t.Fatalf("testkit.StartServe (connector deployment): %v", err)
	}
	results, err := testkit.RunRefusal(ctx, deployment, queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}))
	if err != nil {
		t.Fatalf("message query: %v", err)
	}
	if err := testkit.CheckRefusal(results, core.RefusalCallerIdentityMissing); err != nil {
		t.Errorf("message query in the deployment: %v", err)
	}
	got := readBoth(t, deployment)
	for surface, r := range got {
		assertSameReads(t, baseline, "connector deployment", surface, r)
	}
}
