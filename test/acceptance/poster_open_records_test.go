package acceptance

// Poster records are open (SR-8.1, SR-8.3; Epic 11 AC 1's undeclared
// caller): `recall poster list|get|lookup` and
// recall_poster_list|get|lookup never refuse on identity or
// configuration state, are served whenever the database is readable,
// write no query_log rows and carry no request_id; lookup never calls
// the embedder (names have no embeddings).
//
// Covered here, as a caller/config-state table run over two fixture
// directories (TestPosterOpenRecords): the testkit poster-paging
// fixture with its list and get reads (a default list, a k=5 chain to
// its end, a get with a name history and a not-found get), and the
// name-lookup fixture's twin set with its lookup reads (a fuzzy lookup,
// a fuzzy k=1 chain to its end and an exact lookup). Every row reads
// the same posters on each surface it has and must match its fixture's
// baseline row byte for byte under the runner conventions
// (testkit.CheckPosterEquivalence), not merely succeed:
//
//   - baseline: a connector deployment with no caller declaration,
//     where a message query is refused with "caller identity missing";
//   - the same deployment with the embedder reported down (the fake
//     TEI's health switch); over the twin set, which holds no message
//     and so gives serve nothing to embed, the fake TEI receives no
//     request during the lookup reads (its request accounting);
//   - declared callers (Epic 12), each with a valid secrets file and the
//     declaration on every poster read, every continuation of a list or
//     lookup chain included: an unknown poster ID and a poster the
//     fixture holds (for the twin set, the poster its lookups return),
//     where a message query is refused with "caller not recognized",
//     and admin through a run-time-named variable holding the run-time
//     admin secret, where a message query returns a page;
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
// never in open mode. That test reads an open directory (list, get,
// fuzzy and exact lookup, all empty), proves a message query there
// writes a query_log row while the poster reads write none, then makes
// the same directory a connector deployment and requires byte-identical
// poster reads.
//
// Extension point: Epic 14 adds its reads to a fixture's read set, or a
// fixture to posterOpenRecordsFixtures; every row, the declared callers
// included, then runs over them.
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

// lookupOpenRecordsReads is the read set of the name-lookup fixture
// (testkit.NameLookupTwinSet): a fuzzy lookup, a fuzzy k=1 chain (two
// pages) and an exact lookup.
func lookupOpenRecordsReads() []posterOpenRead {
	k, fuzzy, exact, yes := 1, testkit.NameLookupQueryMycc, testkit.NameLookupMyccTargetName, true
	return []posterOpenRead{
		{"lookup", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &fuzzy}},
		{"lookup chain", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &fuzzy, K: &k}},
		{"lookup exact", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &exact, Exact: &yes}},
	}
}

// readPosterSet runs reads on one surface of h, declaring caller on
// every read and every continuation of its chain, and returns each
// result keyed "<read> page <n>".
func readPosterSet(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, reads []posterOpenRead, caller testkit.SurfaceCaller) map[string]testkit.PosterResult {
	t.Helper()
	out := map[string]testkit.PosterResult{}
	for _, rd := range reads {
		req := rd.req
		for page := 1; ; page++ {
			if page > posterMaxChainPages {
				t.Fatalf("%s %s: chain did not end within %d pages", surface, rd.name, posterMaxChainPages)
			}
			r := runPosterAs(t, ctx, h, surface, req, caller)
			out[fmt.Sprintf("%s page %d", rd.name, page)] = r
			if r.NextCursor() == "" {
				break
			}
			req = testkit.PosterRequest{Op: rd.req.Op, Cursor: r.NextCursor()}
		}
	}
	return out
}

// runPosterAs runs req on surface of h declaring caller: runPosterOn's
// runners when nothing is declared, their declaring siblings otherwise.
func runPosterAs(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, req testkit.PosterRequest, caller testkit.SurfaceCaller) testkit.PosterResult {
	t.Helper()
	if caller.IsZero() {
		return runPosterOn(t, ctx, h, surface, req)
	}
	run := testkit.RunCLIPosterCaller
	if surface == testkit.StatusSurfaceMCP {
		run = testkit.RunMCPPosterCaller
	}
	r, err := run(ctx, h, req, caller)
	if err != nil {
		t.Fatalf("%s poster %s (%s): %v", surface, req.Op, caller, err)
	}
	return r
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
	// secrets, when true, starts serve with a valid secrets file
	// holding a run-time admin secret (ServeOptions.Secrets).
	secrets bool
	// caller, when non-nil, is the declaration of the row's message
	// query and of every poster read, built from the started h.
	caller func(t *testing.T, h *testkit.ServeHarness) testkit.SurfaceCaller
	// check proves the row's state holds, on h, for the row's
	// declaration c.
	check func(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller)
	// embedder, when non-nil, returns the fake TEI the row's env wired
	// as serve's embedder (after env has run).
	embedder func() *testkit.FakeTEIServer
}

// posterOpenRecordsRows is the caller/config-state table of fx's
// directory; the first row is the baseline.
func posterOpenRecordsRows(fx posterOpenRecordsFixture) []posterOpenRecordsRow {
	browse := queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)})
	invalid, absent := testkit.ConnectorsInvalidUnknownKey(), testkit.ConnectorsAbsent()
	var tei *testkit.FakeTEIServer
	configError := func(f testkit.ConnectorsFixture, problem config.ConnectorsConfigProblem) func(*testing.T, context.Context, *testkit.ServeHarness, testkit.SurfaceCaller) {
		return func(t *testing.T, ctx context.Context, h *testkit.ServeHarness, _ testkit.SurfaceCaller) {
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
	refused := func(want string) func(*testing.T, context.Context, *testkit.ServeHarness, testkit.SurfaceCaller) {
		return func(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller) {
			op := browse
			op.Caller = c
			results, err := testkit.RunRefusal(ctx, h, op)
			if err != nil {
				t.Fatalf("message query: %v", err)
			}
			if err := testkit.CheckRefusal(results, want); err != nil {
				t.Errorf("message query: %v", err)
			}
		}
	}
	literal := func(id string) func(*testing.T, *testkit.ServeHarness) testkit.SurfaceCaller {
		return func(*testing.T, *testkit.ServeHarness) testkit.SurfaceCaller { return testkit.CallerLiteral(id) }
	}
	return []posterOpenRecordsRow{
		{
			name:   "connector deployment, no caller declaration",
			serves: true,
			check:  refused(core.RefusalCallerIdentityMissing),
		},
		{
			name:   "embedder down",
			serves: true,
			env: func(t *testing.T) []string {
				tei = testkit.StartFakeTEIServer(t)
				tei.SetHealthy(false)
				return []string{config.EmbedderEnvVar + "=", config.TEIEndpointEnvVar + "=" + tei.URL}
			},
			embedder: func() *testkit.FakeTEIServer { return tei },
			check: func(t *testing.T, ctx context.Context, h *testkit.ServeHarness, _ testkit.SurfaceCaller) {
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
			name:    "declared unknown poster ID",
			serves:  true,
			secrets: true,
			caller:  literal(fx.absentID),
			check:   refused(core.RefusalCallerNotRecognized),
		},
		{
			name:    "declared poster the database holds, refused",
			serves:  true,
			secrets: true,
			caller:  literal(fx.heldID),
			check:   refused(core.RefusalCallerNotRecognized),
		},
		{
			name:    "admin via a run-time-named variable",
			serves:  true,
			secrets: true,
			caller: func(t *testing.T, h *testkit.ServeHarness) testkit.SurfaceCaller {
				return testkit.CallerEnv(callerVarName(t), h.Secrets.AdminSecret.Reveal())
			},
			check: func(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller) {
				assertAdminQuery(t, ctx, h, "admin message query", browseReq(c))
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

// posterOpenRecordsFixture is one fixture directory the state table
// runs over, with its read set.
type posterOpenRecordsFixture struct {
	name string
	// prepare returns a fresh state directory of the fixture, with no
	// serve running, and its connector deployment.
	prepare func(t *testing.T) (string, testkit.ConnectorsFixture)
	reads   []posterOpenRead
	// results is the number of results the read set returns on each
	// surface (a chain's pages counted one by one).
	results int
	// noMessages is true when the fixture holds no message, so serve has
	// nothing to embed and an embedder request during the reads can
	// only come from them.
	noMessages bool
	// absentID is a well-formed poster ID the fixture does not hold and
	// heldID one it holds: the declared-caller rows' non-admin
	// declarations.
	absentID, heldID string
	// baseline checks the baseline row's reads hold real content.
	baseline func(t *testing.T, got map[string]map[string]testkit.PosterResult)
}

// posterOpenRecordsFixtures are the fixture directories of
// TestPosterOpenRecords.
func posterOpenRecordsFixtures() []posterOpenRecordsFixture {
	return []posterOpenRecordsFixture{
		{
			name: "poster paging",
			prepare: func(t *testing.T) (string, testkit.ConnectorsFixture) {
				st := testkit.PreparePosterPagingState(t)
				return st.StateDir, st.Connectors
			},
			reads:    posterOpenRecordsReads(),
			results:  len(posterOpenRecordsReads()) + 2, // the chain's three pages
			absentID: testkit.PosterPagingAbsentID,
			heldID:   testkit.PosterPagingWorkMultiID,
			baseline: func(t *testing.T, got map[string]map[string]testkit.PosterResult) {
				if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
					"cli": got[testkit.StatusSurfaceCLI]["get page 1"], "mcp": got[testkit.StatusSurfaceMCP]["get page 1"],
				}); err != nil || got[testkit.StatusSurfaceCLI]["get page 1"].Record == nil {
					t.Fatalf("baseline get is not a record on both surfaces: %v", err)
				}
			},
		},
		{
			name: "name lookup",
			prepare: func(t *testing.T) (string, testkit.ConnectorsFixture) {
				st := testkit.PrepareNameLookupState(t, testkit.NameLookupTwinSet)
				return st.StateDir, st.Connectors
			},
			reads:      lookupOpenRecordsReads(),
			results:    len(lookupOpenRecordsReads()) + 1, // the chain's two pages
			noMessages: true,
			// The paging fixture's absent ID is on the twin set's instance
			// and outside its native-ID range; the held ID is the poster
			// every lookup read returns.
			absentID: testkit.PosterPagingAbsentID,
			heldID:   testkit.NameLookupMyccTargetID,
			baseline: func(t *testing.T, got map[string]map[string]testkit.PosterResult) {
				want := map[string][]string{
					"lookup page 1":       {testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTwinID},
					"lookup chain page 1": {testkit.NameLookupMyccTargetID},
					"lookup chain page 2": {testkit.NameLookupMyccTwinID},
					"lookup exact page 1": {testkit.NameLookupMyccTargetID},
				}
				for surface, results := range got {
					for key, ids := range want {
						if p := results[key].LookupPage; p == nil || !slices.Equal(lookupPageIDs(p), ids) {
							t.Fatalf("baseline %s %s = %s%s; want IDs %q", surface, key, results[key].Output, results[key].ErrText, ids)
						}
					}
				}
			},
		},
	}
}

// TestPosterOpenRecords runs each fixture's read set in every
// caller/config state of its directory, in table order, against that
// fixture's baseline row. The fixtures run in parallel, each in its own
// state directory; a fixture's rows share its directory, so they run in
// order. Each fixture sets its deadline once it runs: it waits for a free
// slot after this function returns, so a deadline set here would run down
// while it waits (b.h7h).
func TestPosterOpenRecords(t *testing.T) {
	t.Parallel()
	logOn := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)

	for _, fx := range posterOpenRecordsFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			t.Parallel()
			// The fixture's deadline: its rows are sequential subtests, so
			// they share it.
			ctx, cancel := context.WithTimeout(context.Background(), posterParityTimeout)
			defer cancel()
			stateDir, connectors := fx.prepare(t)
			connectors.Write(t, stateDir)
			testkit.VisibilityEmpty().Write(t, stateDir)
			var baseline map[string]map[string]testkit.PosterResult

			for i, row := range posterOpenRecordsRows(fx) {
				ok := t.Run(row.name, func(t *testing.T) {
					if row.connectors != nil {
						row.connectors.Write(t, stateDir)
					}
					env := slices.Clone(logOn)
					if row.env != nil {
						env = append(env, row.env(t)...)
					}
					var h *testkit.ServeHarness
					surfaces := []string{testkit.StatusSurfaceCLI}
					if row.serves {
						opts := testkit.ServeOptions{StateDir: stateDir, Env: env}
						if row.secrets {
							opts.Secrets = &testkit.SecretsFixture{}
						}
						srv, err := testkit.StartServe(t, opts)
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
						if code, out := runServeExpectingExit(t, stateDir, env); code == 0 {
							t.Fatalf("serve exit code 0; want a refusal to start\n%s", out)
						}
						cli, err := testkit.NewCLIOnlyHarness(stateDir, env)
						if err != nil {
							t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
						}
						h = cli
					}
					var caller testkit.SurfaceCaller
					if row.caller != nil {
						caller = row.caller(t, h)
					}
					row.check(t, ctx, h, caller)

					var tei *testkit.FakeTEIServer
					var embedsBefore int64
					if row.embedder != nil && fx.noMessages {
						tei = row.embedder()
						embedsBefore = tei.EmbedRequests()
					}
					before := queryLogCount(t, ctx, stateDir)
					got := map[string]map[string]testkit.PosterResult{}
					for _, surface := range surfaces {
						got[surface] = readPosterSet(t, ctx, h, surface, fx.reads, caller)
						assertNoRequestID(t, surface, got[surface])
					}
					if after := queryLogCount(t, ctx, stateDir); after != before {
						t.Errorf("poster reads changed the query_log row count from %d to %d; want no rows", before, after)
					}
					if tei != nil {
						if n := tei.EmbedRequests() - embedsBefore; n != 0 {
							t.Errorf("the embedder received %d request(s) during the reads; want none", n)
						}
					}

					if i == 0 {
						baseline = got
						for _, surface := range surfaces {
							if n := len(got[surface]); n != fx.results {
								t.Fatalf("baseline %s has %d results; want %d", surface, n, fx.results)
							}
						}
						fx.baseline(t, got)
					}
					for _, surface := range surfaces {
						assertSameReads(t, baseline, row.name, surface, got[surface])
					}
				})
				if i == 0 && !ok {
					t.Fatal("the baseline row failed; the other rows have nothing to compare with")
				}
			}
		})
	}
}

// TestPosterOpenRecords_OpenMode reads posters in an open directory (a
// testkit corpus only: no connectors.yaml, no instance data), where a
// message query succeeds and writes a query_log row while the poster
// reads write none, then makes the directory a connector deployment and
// requires byte-identical poster reads there, where a message query is
// refused.
func TestPosterOpenRecords_OpenMode(t *testing.T) {
	t.Parallel()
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
	reads = append(reads, lookupOpenRecordsReads()...)
	readBoth := func(t *testing.T, srv *testkit.ServeHarness) map[string]map[string]testkit.PosterResult {
		t.Helper()
		before := queryLogCount(t, ctx, stateDir)
		out := map[string]map[string]testkit.PosterResult{}
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			out[surface] = readPosterSet(t, ctx, srv, surface, reads, testkit.SurfaceCaller{})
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
		for _, key := range []string{"lookup page 1", "lookup exact page 1"} {
			if p := results[key].LookupPage; p == nil || len(p.Results) != 0 || p.HasMore {
				t.Errorf("open-mode %s %s = %s%s; want an empty final page", surface, key, results[key].Output, results[key].ErrText)
			}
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
	)), Visibility: ptr(testkit.VisibilityEmpty())})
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
