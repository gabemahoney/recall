package acceptance

// The visibility.yaml lifecycle through the real `recall serve` and the
// real CLI (Epic 13 T1; SR-3.3, SR-3.4, SR-13.1, SR-14.2, SR-17), with
// fake sidecars only (connectorServeEnv), every file built by the
// testkit visibility and connectors builders, and every admin secret
// generated at run time and declared only through a run-time-named
// variable. Each connector deployment a serve runs on has one disabled
// instance (testkit.ConnectorsSingleDisabled): a connector deployment
// with no cycles, so status holds no connector block and stays still
// between reads. The cross-file pairs keep their fixture's
// connectors.yaml; only the CLI reads them.
//
// Covered here, one test per behaviour, each with its own serves and
// state directories and running in parallel with the others:
//
//   - Disabled mode (TestVisibilityConfig_DisabledMode): status shows
//     mode "disabled" and the fixed warning on both surfaces (field-equal),
//     with the disabled-mode key set, and the table's mode and warning
//     lines; an undeclared caller gets admin's query results (browse and
//     lexical) on both surfaces; every CLI read (two queries and a poster
//     list, get and lookup) writes exactly one warning line to stderr
//     while its --json stdout holds no warning; each serve start (two
//     starts) writes exactly one warning line.
//   - Load-once and CLI per invocation
//     (TestVisibilityConfig_ServeLoadsOnceCLIReadsPerInvocation): one
//     state directory, starting enforced with an empty file, then the
//     file deleted, edited to enforce: false and edited to an invalid
//     file. After each edit the running serve's status (mode, warnings,
//     problem) and its undeclared caller's outcome are unchanged, while
//     the next CLI status reports the new state at once; each restart
//     then reports the new state on both surfaces (missing, then
//     disabled, with its warning at start), and the invalid file stops
//     serve with the line the CLI's status names.
//   - Status content (TestVisibilityConfig_StatusContent): in a connector
//     deployment, status reports "visibility config missing" (both
//     surfaces, over a serve), every invalid visibility.yaml variant and
//     every invalid pair (CLI, since serve refuses to start), with the
//     same status for an undeclared, a refused and an admin caller apart
//     from the caller block each reads (missing, not_recognized, admin;
//     SR-14.2) and admin's zero Topic block (SR-12), naming the file and key (both files and both keys for a
//     pair), and
//     no output holds a planted file value, the admin secret or the
//     declared ID.
//   - Open mode (TestVisibilityConfig_OpenMode, SR-17): an absent, an
//     empty and an enforce: false file give byte-identical status (CLI
//     JSON and table, MCP) and query pages (browse and lexical, both
//     surfaces, request_id aside) with an empty CLI stderr and no serve
//     warning; then an invalid file stops serve, and CLI query fails
//     with serve's line for an undeclared, a refused and an admin
//     caller, as does admin's CLI annotate, while the other two callers'
//     annotate, admin only (b.hat), fails with "admin caller required"
//     (no annotate writes anything); poster list and status keep
//     working and status reports the problem.
//
// Not covered here: the loader's problem kinds case by case
// (internal/config), the mode and refusal-precedence tables
// (internal/core), the status render and key sets (cmd/recall,
// internal/availability), the per-read-path refusals of a missing
// or invalid file in a connector deployment (the read-path matrix), and
// serve's refusal over instance data writing nothing for an invalid
// file or pair (connector_config_refusal_test.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// visibilityConfigTimeout bounds the serves and surface calls a test or
// subtest runs on one context (visContext).
const visibilityConfigTimeout = 3 * time.Minute

// visSetup returns visEnv's env and a visContext for t, for a test
// whose subtests are all sequential. The recall binary is built, and the
// env resolved, before the deadline starts, so a cold build never eats
// into it.
func visSetup(t *testing.T) ([]string, context.Context) {
	t.Helper()
	env := visEnv(t)
	return env, visContext(t)
}

// visEnv returns the connector serve env, with the recall binary built.
func visEnv(t *testing.T) []string {
	t.Helper()
	env := connectorServeEnv(t)
	if _, err := testkit.EnsureRecallBinary(); err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}
	return env
}

// visContext is a context with a deadline visibilityConfigTimeout from
// now, for the work t runs next, cancelled when t ends. A parallel
// subtest waits for a free slot after its parent's body returns, so a
// deadline its parent set runs down while it waits: each parallel
// subtest takes its own right after t.Parallel (b.h7h).
func visContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), visibilityConfigTimeout)
	t.Cleanup(cancel)
	return ctx
}

// visServeWarning and visCLIWarning are the disabled-mode warning lines
// serve and a CLI read write to stderr.
var (
	visServeWarning = serveMessagePrefix + core.DisabledModeWarning
	visCLIWarning   = cliMessagePrefix + core.DisabledModeWarning
)

// visCaller is one caller declaration of the every-caller checks.
type visCaller struct {
	name   string
	caller testkit.SurfaceCaller
}

// visCallers returns an undeclared caller, a refused one (a declared
// placeholder poster ID no deployment accepts) and admin (the run-time
// secret through a run-time-named variable).
func visCallers(t *testing.T, secret testkit.TestSecret) []visCaller {
	t.Helper()
	return []visCaller{
		{"undeclared", testkit.SurfaceCaller{}},
		{"refused", testkit.CallerLiteral(testkit.ContractPosterID)},
		{"admin", testkit.CallerEnv(callerVarName(t), secret.Reveal())},
	}
}

// visConnectors is a connector deployment's connectors.yaml: one
// disabled instance, so serve runs no cycle.
func visConnectors(t *testing.T) *testkit.ConnectorsFixture {
	t.Helper()
	return ptr(testkit.ConnectorsSingleDisabled(filepath.Join(t.TempDir(), "source.jsonl")))
}

// visView is the part of a status visibility.yaml decides.
type visView struct {
	Mode          string
	ModeWarnings  []string
	ConfigProblem *availability.ConfigProblem
}

// visViewOf returns st's visView.
func visViewOf(st availability.Status) visView {
	return visView{Mode: st.Mode.String(), ModeWarnings: st.ModeWarnings, ConfigProblem: st.ConfigProblem}
}

// visMissingView is a connector deployment without visibility.yaml in
// stateDir: enforced, with the "visibility config missing" problem.
func visMissingView(stateDir string) visView {
	return visView{Mode: testkit.StatusModeEnforced, ConfigProblem: &availability.ConfigProblem{
		File:    config.VisibilityConfigPath(stateDir),
		Problem: testkit.StatusConfigProblemVisibilityConfigMissing,
		Message: core.RefusalVisibilityConfigMissing,
	}}
}

// visDisabledView is disabled mode: its mode and its one warning.
var visDisabledView = visView{Mode: testkit.StatusModeDisabled, ModeWarnings: []string{core.DisabledModeWarning}}

// visEnforcedView is an enforced connector deployment with a present,
// valid file.
var visEnforcedView = visView{Mode: testkit.StatusModeEnforced}

// assertVisInvalidProblem checks st reports f, an invalid
// visibility.yaml in stateDir: mode undetermined, the file, f's problem
// code and key, no instance or pair fields, and a message naming the
// file, the problem and the key.
func assertVisInvalidProblem(t *testing.T, what string, st availability.Status, stateDir string, f testkit.VisibilityFixture) {
	t.Helper()
	if st.Mode.String() != testkit.StatusModeUndetermined {
		t.Errorf("%s: mode %q; want %q", what, st.Mode, testkit.StatusModeUndetermined)
	}
	cp := st.ConfigProblem
	if cp == nil {
		t.Fatalf("%s: no config problem; want %s's", what, f.Name)
	}
	path := config.VisibilityConfigPath(stateDir)
	if cp.File != path || cp.Problem != f.Problem.Code() || cp.Key != f.Key || cp.Instance != "" || cp.PairFile != "" || cp.PairKey != "" || cp.PairLine != 0 {
		t.Errorf("%s: config problem %+v; want file %q, problem %q, key %q, no instance or pair fields", what, *cp, path, f.Problem.Code(), f.Key)
	}
	assertVisInvalidMessage(t, what, cp.Message, stateDir, f)
}

// assertVisInvalidMessage checks msg names the file of stateDir, f's
// problem kind and (when it has one) f's key.
func assertVisInvalidMessage(t *testing.T, what, msg, stateDir string, f testkit.VisibilityFixture) {
	t.Helper()
	prefix := fmt.Sprintf("visibility config %q invalid: %s", config.VisibilityConfigPath(stateDir), f.Problem)
	if !strings.HasPrefix(msg, prefix) {
		t.Errorf("%s: message %q does not start with %q", what, msg, prefix)
	}
	if f.Key != "" && !strings.Contains(msg, "key "+f.Key) {
		t.Errorf("%s: message %q does not name key %q", what, msg, f.Key)
	}
}

// assertVisRefusalLine checks out is exactly one line, the CLI's
// "recall: " prefix and an invalid-file message naming f (see
// assertVisInvalidMessage), holding no planted value, and returns the
// line without its terminator.
func assertVisRefusalLine(t *testing.T, who, out, stateDir string, f testkit.VisibilityFixture) string {
	t.Helper()
	line, ok := strings.CutSuffix(out, "\n")
	if !ok || strings.Contains(line, "\n") {
		t.Errorf("%s output is not exactly one line:\n%s", who, out)
	}
	msg, ok := strings.CutPrefix(line, testkit.CLIRefusalPrefix)
	if !ok {
		t.Errorf("%s line %q lacks %q", who, line, testkit.CLIRefusalPrefix)
	}
	assertVisInvalidMessage(t, who, msg, stateDir, f)
	assertNoneOf(t, who, out, f.Planted)
	return line
}

// assertNoneOf fails for each value of forbidden that out contains. The
// values are file values and placeholder IDs, never secrets.
func assertNoneOf(t *testing.T, where, out string, forbidden []string) {
	t.Helper()
	for _, v := range forbidden {
		if strings.Contains(out, v) {
			t.Errorf("%s echoes the value %q:\n%s", where, v, out)
		}
	}
}

// jsonObjectKeys returns the sorted keys of the JSON object raw, or of
// its object member at key when key is set.
func jsonObjectKeys(t *testing.T, what string, raw []byte, key string) []string {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("%s: not a JSON object: %v\n%s", what, err, raw)
	}
	if key != "" {
		inner, ok := m[key]
		if !ok {
			t.Fatalf("%s: no %q key:\n%s", what, key, raw)
		}
		return jsonObjectKeys(t, what+"."+key, inner, "")
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// assertJSONKeys fails unless the keys of raw (or of its member at key)
// are exactly want.
func assertJSONKeys(t *testing.T, what string, raw []byte, key string, want []string) {
	t.Helper()
	w := append([]string(nil), want...)
	sort.Strings(w)
	if got := jsonObjectKeys(t, what, raw, key); !reflect.DeepEqual(got, w) {
		t.Errorf("%s: keys %v; want %v", what, got, w)
	}
}

// visCLIStatusEveryCaller runs `recall status --json` against h for every
// caller and requires the same status for each apart from the caller
// block, which reads each caller's state under a config problem or with
// visibility.yaml missing (visRefusedCallerState), then `recall status`
// (table) undeclared; neither may hold the admin secret, the declared ID
// or a value of forbidden. It returns the first caller's decoded status,
// raw JSON and the table.
func visCLIStatusEveryCaller(t *testing.T, ctx context.Context, h *testkit.ServeHarness, callers []visCaller, secret testkit.TestSecret, forbidden []string) (availability.Status, []byte, string) {
	t.Helper()
	forbidden = append(append([]string(nil), forbidden...), testkit.ContractPosterID)
	var (
		raw   []byte
		first availability.Status
	)
	for _, c := range callers {
		out, err := testkit.RunCLIStatusOutputCaller(ctx, h, true, c.caller)
		if err != nil {
			t.Fatalf("recall status --json (%s): %v", c.name, err)
		}
		testkit.AssertNoSecrets(t, "CLI status --json ("+c.name+")", out, secret)
		assertNoneOf(t, "CLI status --json ("+c.name+")", string(out), forbidden)
		var st availability.Status
		if err := json.Unmarshal(out, &st); err != nil {
			t.Fatalf("decode CLI status (%s): %v\n%s", c.name, err, out)
		}
		if want := visRefusedCallerState(c.name); st.Caller == nil || st.Caller.State.String() != want {
			t.Errorf("CLI status --json (%s): %s %+v; want state %q", c.name, testkit.StatusFieldCaller, st.Caller, want)
		}
		// Admin alone carries the Topic block here (the empty store's zero
		// totals; the refused caller is no Topic owner): it is the one
		// difference besides the caller block.
		if wantTopics := visTopicsOf(c.name); !reflect.DeepEqual(st.Topics, wantTopics) {
			t.Errorf("CLI status --json (%s): %s %+v; want %+v", c.name, testkit.StatusFieldTopics, st.Topics, wantTopics)
		}
		if c.name == "admin" {
			assertJSONKeys(t, "CLI status --json (admin)", out, testkit.StatusFieldTopics, testkit.TopicsStatusKeysAdmin)
		}
		st.Caller, st.Topics = nil, nil
		if raw == nil {
			raw, first = out, st
		} else if !reflect.DeepEqual(st, first) {
			t.Errorf("CLI status --json for the %s caller differs from the %s caller's beyond the caller block:\n got %s\nwant %s", c.name, callers[0].name, out, raw)
		}
	}
	table, err := testkit.RunCLIStatusOutput(ctx, h, false)
	if err != nil {
		t.Fatalf("recall status: %v", err)
	}
	testkit.AssertNoSecrets(t, "CLI status table", table, secret)
	assertNoneOf(t, "CLI status table", string(table), forbidden)
	var st availability.Status
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("decode CLI status: %v\n%s", err, raw)
	}
	return st, raw, string(table)
}

// visTopicsOf is the Topic block a visCallers caller reads under a config
// problem or with visibility.yaml missing over an empty store: admin's
// zero totals, none for the others.
func visTopicsOf(name string) *availability.TopicsStatus {
	if name == "admin" {
		return &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{}}
	}
	return nil
}

// visRefusedCallerState is the caller block a visCallers caller reads
// under a config problem or with visibility.yaml missing (SR-14.2):
// admin is recognised, nothing declared reads missing, and every other
// declaration reads not_recognized. No conversation row is shown to
// anyone here: these deployments hold no connector conversation.
func visRefusedCallerState(name string) string {
	switch name {
	case "admin":
		return testkit.StatusCallerAdmin
	case "undeclared":
		return testkit.StatusCallerMissing
	}
	return testkit.StatusCallerNotRecognized
}

// TestVisibilityConfig_DisabledMode: enforce: false in a connector
// deployment. Status shows the mode and its warning on both surfaces,
// everyone sees everything, every CLI read and every serve start writes
// the warning once.
func TestVisibilityConfig_DisabledMode(t *testing.T) {
	t.Parallel()
	env, ctx := visSetup(t)

	// Settled: admin's and the undeclared caller's lexical pages on both
	// surfaces are compared exactly, so serve must write nothing
	// meanwhile (b.8f6).
	stateDir := prepareSettledStateDir(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: visConnectors(t),
		Visibility: ptr(testkit.VisibilityDisabled()),
		Secrets:    &testkit.SecretsFixture{},
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	secret := srv.Secrets.AdminSecret
	admin := testkit.CallerEnv(callerVarName(t), secret.Reveal())

	t.Run("status shows mode disabled and the warning on both surfaces", func(t *testing.T) {
		statuses, err := testkit.Status(ctx, srv)
		if err != nil {
			t.Fatalf("cross-surface status: %v", err)
		}
		for surface, st := range statuses {
			if got := visViewOf(st); !reflect.DeepEqual(got, visDisabledView) {
				t.Errorf("%s: %+v; want %+v", surface, got, visDisabledView)
			}
		}
		raw, err := testkit.RunCLIStatusOutput(ctx, srv, true)
		if err != nil {
			t.Fatalf("recall status --json: %v", err)
		}
		assertJSONKeys(t, "CLI status --json", raw, "", testkit.StatusTopLevelKeysDisabledEveryCaller)
		table, err := testkit.RunCLIStatusOutput(ctx, srv, false)
		if err != nil {
			t.Fatalf("recall status: %v", err)
		}
		for _, line := range []string{
			testkit.StatusTableModePrefix + testkit.StatusModeDisabled,
			testkit.StatusTableModeWarningPrefix + core.DisabledModeWarning,
		} {
			if n := countLines(string(table), line); n != 1 {
				t.Errorf("CLI table has %d %q line(s); want 1:\n%s", n, line, table)
			}
		}
	})

	t.Run("an undeclared caller gets admin's query results on both surfaces", func(t *testing.T) {
		k := 3
		reads := []struct {
			name string
			req  testkit.SurfaceRequest
		}{
			{"browse", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), K: &k}},
			{"lexical", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: callerQueryText, K: &k}},
		}
		for _, rd := range reads {
			var want string
			for _, c := range []visCaller{{"admin", admin}, {"undeclared", testkit.SurfaceCaller{}}} {
				req := rd.req
				req.Caller = c.caller
				what := c.name + " " + rd.name
				cli, res := runQueryBoth(t, ctx, srv, req)
				page := requireCLIPage(t, what, cli)
				text, _ := mcpSingleText(res)
				requireMCPPage(t, what, res)
				testkit.AssertNoSecrets(t, what+" outputs", []byte(cli.Stdout+cli.Stderr+text), secret)
				cliShape := openModePageShape(t, what+" CLI", cli.Stdout)
				mcpShape := openModePageShape(t, what+" MCP", text)
				if want == "" {
					if len(page.Results) == 0 {
						t.Fatalf("%s returned no results; want the corpus", what)
					}
					want = cliShape
				}
				for surface, shape := range map[string]string{"CLI": cliShape, "MCP": mcpShape} {
					if shape != want {
						t.Errorf("%s %s page differs from admin's CLI page:\n got %s\nwant %s", what, surface, shape, want)
					}
				}
			}
		}
	})

	t.Run("every CLI read writes one warning to stderr and leaves --json stdout alone", func(t *testing.T) {
		for i := 1; i <= 2; i++ {
			out, err := testkit.RunCLIQueryOutcome(ctx, srv, browseReq(testkit.SurfaceCaller{}))
			if err != nil {
				t.Fatalf("CLI query %d: %v", i, err)
			}
			if out.ExitCode != 0 || out.Stderr != visCLIWarning+"\n" {
				t.Errorf("CLI query %d: exit %d, stderr %q; want 0 and exactly %q", i, out.ExitCode, out.Stderr, visCLIWarning)
			}
			if !json.Valid([]byte(out.Stdout)) || strings.Contains(out.Stdout, core.DisabledModeWarning) {
				t.Errorf("CLI query %d: stdout is not a clean JSON page:\n%s", i, out.Stdout)
			}
		}
		// The corpus holds no poster records, so list and lookup return
		// empty pages and get answers not found: each still runs past the
		// mode check, which writes the warning before the core read.
		name := testkit.NameLookupQueryMycc
		for _, rd := range []struct {
			what     string
			req      testkit.PosterRequest
			notFound bool
		}{
			{"poster list", testkit.PosterRequest{Op: testkit.PosterOpList}, false},
			{"poster get", testkit.PosterRequest{Op: testkit.PosterOpGet, PosterID: testkit.PosterPagingAbsentID}, true},
			{"poster lookup", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &name}, false},
		} {
			poster, err := testkit.RunCLIPoster(ctx, srv, rd.req)
			if err != nil {
				t.Fatalf("CLI %s: %v", rd.what, err)
			}
			if strings.Contains(string(poster.Output), core.DisabledModeWarning) {
				t.Errorf("CLI %s: stdout holds the warning:\n%s", rd.what, poster.Output)
			}
			if rd.notFound {
				// stderr: the warning, then the not-found error.
				if poster.ExitCode == 0 || !strings.HasPrefix(poster.ErrText, visCLIWarning+"\n"+testkit.CLIRefusalPrefix) || countLines(poster.ErrText, visCLIWarning) != 1 {
					t.Errorf("CLI %s: exit %d, stderr %q; want non-zero, and exactly one %q line before the not-found error",
						rd.what, poster.ExitCode, poster.ErrText, visCLIWarning)
				}
				continue
			}
			if poster.ExitCode != 0 || poster.ErrText != visCLIWarning {
				t.Errorf("CLI %s: exit %d, stderr %q; want 0 and exactly %q", rd.what, poster.ExitCode, poster.ErrText, visCLIWarning)
			}
		}
	})

	// Last: it restarts serve.
	t.Run("each serve start writes one warning", func(t *testing.T) {
		if err := srv.Close(); err != nil {
			t.Fatalf("stop serve: %v", err)
		}
		again, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: srv.StateDir, Env: srv.Env})
		if err != nil {
			t.Fatalf("restart serve: %v", err)
		}
		if err := again.Close(); err != nil {
			t.Fatalf("stop restarted serve: %v", err)
		}
		for i, out := range []string{srv.Output.String(), again.Output.String()} {
			if n := countLines(out, visServeWarning); n != 1 {
				t.Errorf("serve start %d wrote %d %q line(s); want 1:\n%s", i+1, n, visServeWarning, out)
			}
			testkit.AssertNoSecrets(t, fmt.Sprintf("serve start %d output", i+1), []byte(out), secret)
		}
	})
}

// visServeSnapshot is what a running serve answers: its status's
// visView over MCP and its undeclared caller's browse outcome over MCP
// (the refusal text, or "" for a page).
type visServeSnapshot struct {
	view    visView
	outcome string
}

// visSnapshot reads srv's visServeSnapshot.
func visSnapshot(t *testing.T, ctx context.Context, srv *testkit.ServeHarness) visServeSnapshot {
	t.Helper()
	st, err := testkit.RunMCPStatus(ctx, srv)
	if err != nil {
		t.Fatalf("recall_status: %v", err)
	}
	res, err := testkit.RunMCPQueryResult(ctx, srv, browseReq(testkit.SurfaceCaller{}))
	if err != nil {
		t.Fatalf("MCP query: %v", err)
	}
	snap := visServeSnapshot{view: visViewOf(st)}
	if res.IsError {
		snap.outcome = mcpRefusalText(t, "undeclared MCP query", res)
	} else {
		requireMCPPage(t, "undeclared MCP query", res)
	}
	return snap
}

// TestVisibilityConfig_ServeLoadsOnceCLIReadsPerInvocation: serve reads
// visibility.yaml once, at start, so deleting it, disabling enforcement
// or breaking it while serve runs changes nothing serve answers; the CLI
// reads it on every invocation, so its next status shows each edit at
// once; and each restart shows the new state, or refuses to start.
func TestVisibilityConfig_ServeLoadsOnceCLIReadsPerInvocation(t *testing.T) {
	t.Parallel()
	env, ctx := visSetup(t)

	stateDir := t.TempDir()
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: visConnectors(t),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	served := visSnapshot(t, ctx, srv)
	if want := (visServeSnapshot{visEnforcedView, core.RefusalCallerIdentityMissing}); !reflect.DeepEqual(served, want) {
		t.Fatalf("serve started on an empty file: %+v; want %+v", served, want)
	}
	if n := countLines(srv.Output.String(), visServeWarning); n != 0 {
		t.Errorf("enforced serve wrote %d warning line(s); want none", n)
	}

	invalid := testkit.VisibilityInvalidMalformedGrantPoster()
	// Each edit: the file written while serve runs, what the next CLI
	// status must show, and what the restarted serve must answer (nil
	// restart: serve must refuse to start).
	edits := []struct {
		name    string
		fixture testkit.VisibilityFixture
		cli     func(t *testing.T, st availability.Status)
		restart *visServeSnapshot
	}{
		{
			name:    "deleted",
			fixture: testkit.VisibilityAbsent(),
			cli: func(t *testing.T, st availability.Status) {
				assertVisView(t, "CLI status", st, visMissingView(stateDir))
			},
			restart: &visServeSnapshot{visMissingView(stateDir), core.RefusalVisibilityConfigMissing},
		},
		{
			name:    "edited to enforce false",
			fixture: testkit.VisibilityDisabled(),
			cli:     func(t *testing.T, st availability.Status) { assertVisView(t, "CLI status", st, visDisabledView) },
			restart: &visServeSnapshot{visDisabledView, ""},
		},
		{
			name:    "edited to an invalid file",
			fixture: invalid,
			cli: func(t *testing.T, st availability.Status) {
				assertVisInvalidProblem(t, "CLI status", st, stateDir, invalid)
			},
		},
	}
	for _, e := range edits {
		e.fixture.Write(t, stateDir)

		t.Run(e.name+": serve answers unchanged", func(t *testing.T) {
			if got := visSnapshot(t, ctx, srv); !reflect.DeepEqual(got, served) {
				t.Errorf("serve after the edit: %+v; want its start-time %+v", got, served)
			}
		})

		var cliStatus availability.Status
		t.Run(e.name+": the next CLI invocation applies it", func(t *testing.T) {
			st, err := testkit.RunCLIStatus(ctx, srv)
			if err != nil {
				t.Fatalf("recall status --json: %v", err)
			}
			e.cli(t, st)
			cliStatus = st
		})

		if err := srv.Close(); err != nil {
			t.Fatalf("stop serve: %v", err)
		}
		if e.restart == nil {
			t.Run(e.name+": the restart refuses to start", func(t *testing.T) {
				code, out := runServeExpectingExit(t, stateDir, srv.Env)
				if code == 0 {
					t.Fatalf("serve exit code 0; want non-zero\n--- output ---\n%s", out)
				}
				line := assertVisRefusalLine(t, "restarted serve", string(out), stateDir, invalid)
				if cliStatus.ConfigProblem == nil || line != testkit.CLIRefusalPrefix+cliStatus.ConfigProblem.Message {
					t.Errorf("restarted serve's line %q differs from the CLI status's problem %+v", line, cliStatus.ConfigProblem)
				}
			})
			break
		}
		srv, err = testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: srv.Env})
		if err != nil {
			t.Fatalf("restart serve after %s: %v", e.name, err)
		}
		t.Run(e.name+": the restart reports the new state on both surfaces", func(t *testing.T) {
			statuses, err := testkit.Status(ctx, srv)
			if err != nil {
				t.Fatalf("cross-surface status: %v", err)
			}
			for surface, st := range statuses {
				assertVisView(t, surface, st, e.restart.view)
			}
			if got := visSnapshot(t, ctx, srv); !reflect.DeepEqual(got, *e.restart) {
				t.Errorf("restarted serve: %+v; want %+v", got, *e.restart)
			}
			want := 0
			if e.restart.view.Mode == testkit.StatusModeDisabled {
				want = 1
			}
			if n := countLines(srv.Output.String(), visServeWarning); n != want {
				t.Errorf("restarted serve wrote %d warning line(s); want %d", n, want)
			}
		})
		served = *e.restart
	}
}

// assertVisView fails unless st's visView is want.
func assertVisView(t *testing.T, what string, st availability.Status, want visView) {
	t.Helper()
	if got := visViewOf(st); !reflect.DeepEqual(got, want) {
		t.Errorf("%s: %+v (problem %+v); want %+v (problem %+v)", what, got, got.ConfigProblem, want, want.ConfigProblem)
	}
}

// TestVisibilityConfig_StatusContent: in a connector deployment, status
// reports the missing file, every invalid file and every invalid pair to
// every caller, naming the file and key and echoing no value. Each case
// is a parallel subtest on its own visContext.
func TestVisibilityConfig_StatusContent(t *testing.T) {
	t.Parallel()
	env := visEnv(t)

	t.Run("visibility config missing, both surfaces", func(t *testing.T) {
		t.Parallel()
		ctx := visContext(t)
		srv, err := testkit.StartServe(t, testkit.ServeOptions{
			StateDir:   t.TempDir(),
			Env:        env,
			Connectors: visConnectors(t),
			Visibility: ptr(testkit.VisibilityAbsent()),
			Secrets:    &testkit.SecretsFixture{},
		})
		if err != nil {
			t.Fatalf("testkit.StartServe: %v", err)
		}
		secret := srv.Secrets.AdminSecret
		callers := visCallers(t, secret)
		want := visMissingView(srv.StateDir)
		for _, c := range callers {
			statuses, err := testkit.StatusCaller(ctx, srv, c.caller)
			if err != nil {
				t.Fatalf("cross-surface status (%s): %v", c.name, err)
			}
			for surface, st := range statuses {
				assertVisView(t, surface+" ("+c.name+")", st, want)
			}
			text, err := testkit.RunMCPStatusTextCaller(ctx, srv, c.caller)
			if err != nil {
				t.Fatalf("recall_status (%s): %v", c.name, err)
			}
			testkit.AssertNoSecrets(t, "MCP status ("+c.name+")", []byte(text), secret)
			assertNoneOf(t, "MCP status ("+c.name+")", text, []string{testkit.ContractPosterID})
		}
		_, raw, table := visCLIStatusEveryCaller(t, ctx, srv, callers, secret, nil)
		assertJSONKeys(t, "CLI status --json", raw, "", testkit.StatusTopLevelKeysVisibilityConfigMissingCaller)
		assertJSONKeys(t, "CLI status --json", raw, testkit.StatusFieldConfigProblem, testkit.ConfigProblemKeysVisibilityConfigMissing)
		if line := testkit.StatusTableConfigProblemPrefix + core.RefusalVisibilityConfigMissing; countLines(table, line) != 1 {
			t.Errorf("CLI table lacks one %q line:\n%s", line, table)
		}
	})

	// Serve refuses to start on an invalid file or pair, so the CLI is
	// the surface that reports them.
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	cliEnv := append(append([]string(nil), env...), w.Env...)
	callers := visCallers(t, w.AdminSecret)
	cliHarness := func(t *testing.T, stateDir string) *testkit.ServeHarness {
		t.Helper()
		h, err := testkit.NewCLIOnlyHarness(stateDir, cliEnv)
		if err != nil {
			t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
		}
		return h
	}

	for _, f := range testkit.AllVisibilityInvalidFixtures() {
		t.Run("invalid visibility.yaml "+f.Name, func(t *testing.T) {
			t.Parallel()
			ctx := visContext(t)
			stateDir := t.TempDir()
			visConnectors(t).Write(t, stateDir)
			f.Write(t, stateDir)
			st, raw, table := visCLIStatusEveryCaller(t, ctx, cliHarness(t, stateDir), callers, w.AdminSecret, f.Planted)
			assertJSONKeys(t, "CLI status --json", raw, "", testkit.StatusTopLevelKeysConfigProblemCaller)
			assertVisInvalidProblem(t, "CLI status", st, stateDir, f)
			if line := testkit.StatusTableConfigProblemPrefix + st.ConfigProblem.Message; countLines(table, line) != 1 {
				t.Errorf("CLI table lacks one %q line:\n%s", line, table)
			}
		})
	}

	for _, f := range testkit.AllConfigPairInvalidFixtures() {
		t.Run("invalid pair "+f.Name, func(t *testing.T) {
			t.Parallel()
			ctx := visContext(t)
			stateDir := t.TempDir()
			f.Write(t, stateDir)
			forbidden := append(append([]string(nil), f.Planted...), testkit.ConnectorsPlantSourcePath)
			st, raw, table := visCLIStatusEveryCaller(t, ctx, cliHarness(t, stateDir), callers, w.AdminSecret, forbidden)
			assertJSONKeys(t, "CLI status --json", raw, "", testkit.StatusTopLevelKeysConfigProblemCaller)
			assertJSONKeys(t, "CLI status --json", raw, testkit.StatusFieldConfigProblem, f.ProblemKeys)
			if st.Mode.String() != testkit.StatusModeUndetermined {
				t.Errorf("mode %q; want %q", st.Mode, testkit.StatusModeUndetermined)
			}
			cp := st.ConfigProblem
			if cp == nil {
				t.Fatal("no config problem; want the pair's")
			}
			connPath, visPath := config.ConnectorsConfigPath(stateDir), config.VisibilityConfigPath(stateDir)
			if cp.File != connPath || cp.Key != config.ConfigPairConnectorsKey || cp.PairFile != visPath ||
				cp.PairKey != config.ConfigPairVisibilityKey || cp.Problem != testkit.StatusConfigProblemPair || cp.Instance != "" {
				t.Errorf("config problem %+v; want %s %q key %s, %s %q key %s, problem %q", *cp,
					config.ConnectorsConfigFileName, connPath, config.ConfigPairConnectorsKey,
					config.VisibilityConfigFileName, visPath, config.ConfigPairVisibilityKey, testkit.StatusConfigProblemPair)
			}
			if (cp.Line > 0) != f.CycleExplicit || (cp.PairLine > 0) != f.MaxAgeExplicit {
				t.Errorf("line %d, pair_line %d; want lines exactly for the explicit keys (cycle %v, max age %v)",
					cp.Line, cp.PairLine, f.CycleExplicit, f.MaxAgeExplicit)
			}
			for _, part := range []string{fmt.Sprintf("%q", connPath), fmt.Sprintf("%q", visPath), config.ConfigPairConnectorsKey, config.ConfigPairVisibilityKey} {
				if !strings.Contains(cp.Message, part) {
					t.Errorf("message %q does not name %s", cp.Message, part)
				}
			}
			if line := testkit.StatusTableConfigProblemPrefix + cp.Message; countLines(table, line) != 1 {
				t.Errorf("CLI table lacks one %q line:\n%s", line, table)
			}
		})
	}
}

// visOpenOutputs is what an open-mode serve and CLI answer, in a form
// comparable across serve starts (pages without request_id, see
// openModePageShape).
type visOpenOutputs struct {
	cliStatusJSON, cliStatusTable, mcpStatus string
	pages                                    map[string]string
	posterList                               string
}

// visCollectOpen reads srv's visOpenOutputs, undeclared: status on both
// surfaces, browse and lexical on both surfaces (each CLI query must
// exit 0 with an empty stderr), and the CLI poster list.
func visCollectOpen(t *testing.T, ctx context.Context, srv *testkit.ServeHarness) visOpenOutputs {
	t.Helper()
	out := visOpenOutputs{pages: map[string]string{}}
	js, err := testkit.RunCLIStatusOutput(ctx, srv, true)
	if err != nil {
		t.Fatalf("recall status --json: %v", err)
	}
	table, err := testkit.RunCLIStatusOutput(ctx, srv, false)
	if err != nil {
		t.Fatalf("recall status: %v", err)
	}
	mcp, err := testkit.RunMCPStatusText(ctx, srv)
	if err != nil {
		t.Fatalf("recall_status: %v", err)
	}
	out.cliStatusJSON, out.cliStatusTable, out.mcpStatus = string(js), string(table), mcp
	k := 2
	for name, req := range map[string]testkit.SurfaceRequest{
		"browse":  {Mode: string(coretype.RetrievalModeBrowse), K: &k},
		"lexical": {Mode: string(coretype.RetrievalModeLexical), Text: callerQueryText, K: &k},
	} {
		cli, res := runQueryBoth(t, ctx, srv, req)
		if cli.ExitCode != 0 || cli.Stderr != "" {
			t.Errorf("CLI %s: exit %d, stderr %q; want 0 and nothing", name, cli.ExitCode, cli.Stderr)
		}
		text, ok := mcpSingleText(res)
		if res.IsError || !ok {
			t.Fatalf("MCP %s: tool error or not one text block: %q", name, text)
		}
		out.pages["CLI "+name] = openModePageShape(t, "CLI "+name, cli.Stdout)
		out.pages["MCP "+name] = openModePageShape(t, "MCP "+name, text)
	}
	poster, err := testkit.RunCLIPoster(ctx, srv, testkit.PosterRequest{Op: testkit.PosterOpList})
	if err != nil {
		t.Fatalf("CLI poster list: %v", err)
	}
	if poster.ExitCode != 0 || poster.ErrText != "" {
		t.Errorf("CLI poster list: exit %d, stderr %q; want 0 and nothing", poster.ExitCode, poster.ErrText)
	}
	out.posterList = string(poster.Output)
	return out
}

// TestVisibilityConfig_OpenMode (SR-17): in open mode an absent, an empty
// and an enforce: false visibility.yaml are indistinguishable; an invalid
// one is a config error for every caller's query and admin's annotate
// (every other caller's annotate is refused as admin only, b.hat), while
// poster reads and status keep working.
func TestVisibilityConfig_OpenMode(t *testing.T) {
	t.Parallel()
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	env, ctx := visSetup(t)
	env = append(env, w.Env...)

	// Settled: the three serves' lexical pages are compared exactly, so
	// none of them may find queued work to write (b.8f6).
	h := loadSettled(t)
	target := h.Item(testkit.ItemInfraOncallBoot)
	stateDir := h.StateDir

	var base *visOpenOutputs
	for _, f := range []testkit.VisibilityFixture{testkit.VisibilityAbsent(), testkit.VisibilityEmpty(), testkit.VisibilityDisabled()} {
		t.Run(f.Name+" file", func(t *testing.T) {
			srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: env, Visibility: &f})
			if err != nil {
				t.Fatalf("testkit.StartServe: %v", err)
			}
			got := visCollectOpen(t, ctx, srv)
			if err := srv.Close(); err != nil {
				t.Fatalf("stop serve: %v", err)
			}
			if strings.Contains(srv.Output.String(), core.DisabledModeWarning) {
				t.Errorf("open-mode serve wrote the disabled-mode warning:\n%s", srv.Output.String())
			}
			if base == nil {
				base = &got
				return
			}
			for what, pair := range map[string][2]string{
				"CLI status --json": {got.cliStatusJSON, base.cliStatusJSON},
				"CLI status table":  {got.cliStatusTable, base.cliStatusTable},
				"MCP status":        {got.mcpStatus, base.mcpStatus},
				"CLI poster list":   {got.posterList, base.posterList},
			} {
				if pair[0] != pair[1] {
					t.Errorf("%s differs from the absent file's:\n got %s\nwant %s", what, pair[0], pair[1])
				}
			}
			if !reflect.DeepEqual(got.pages, base.pages) {
				t.Errorf("query pages differ from the absent file's:\n got %v\nwant %v", got.pages, base.pages)
			}
		})
	}
	if base == nil {
		t.Fatal("no open-mode baseline")
	}

	invalid := testkit.VisibilityInvalidMalformedGrantPoster()
	invalid.Write(t, stateDir)
	cli, err := testkit.NewCLIOnlyHarness(stateDir, env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	callers := visCallers(t, w.AdminSecret)

	t.Run("an invalid file stops serve and fails query and annotate for every caller", func(t *testing.T) {
		code, out := runServeExpectingExit(t, stateDir, env)
		if code == 0 {
			t.Fatalf("serve exit code 0; want non-zero\n--- output ---\n%s", out)
		}
		line := assertVisRefusalLine(t, "serve", string(out), stateDir, invalid)
		for _, c := range callers {
			q, err := testkit.RunCLIQueryOutcome(ctx, cli, browseReq(c.caller))
			if err != nil {
				t.Fatalf("CLI query (%s): %v", c.name, err)
			}
			a, err := testkit.RunCLIAnnotateOutcome(ctx, cli, testkit.RefusalAnnotate{ItemID: target.ID}, c.caller)
			if err != nil {
				t.Fatalf("CLI annotate (%s): %v", c.name, err)
			}
			annotateLine := line
			if c.name != "admin" {
				annotateLine = testkit.CLIRefusalPrefix + core.RefusalAdminCallerRequired
			}
			for op, r := range map[string]struct {
				out  testkit.CLIOutcome
				line string
			}{"query": {q, line}, "annotate": {a, annotateLine}} {
				what := fmt.Sprintf("CLI %s (%s)", op, c.name)
				o := r.out
				if o.ExitCode == 0 || o.Stdout != "" || o.Stderr != r.line+"\n" {
					t.Errorf("%s: exit %d, stdout %q, stderr %q; want non-zero, nothing, and the line %q", what, o.ExitCode, o.Stdout, o.Stderr, r.line)
				}
				testkit.AssertNoSecrets(t, what, []byte(o.Stdout+o.Stderr), w.AdminSecret)
				assertNoneOf(t, what, o.Stdout+o.Stderr, []string{testkit.ContractPosterID})
			}
		}
		if hasRefusalTag(t, ctx, stateDir, target) {
			t.Errorf("a refused annotate attached %q", testkit.RefusalAnnotateTag)
		}
	})

	t.Run("poster reads and status keep working and status reports the problem", func(t *testing.T) {
		poster, err := testkit.RunCLIPoster(ctx, cli, testkit.PosterRequest{Op: testkit.PosterOpList})
		if err != nil {
			t.Fatalf("CLI poster list: %v", err)
		}
		if poster.ExitCode != 0 || poster.ErrText != "" || string(poster.Output) != base.posterList {
			t.Errorf("CLI poster list: exit %d, stderr %q, stdout %q; want the valid file's %q", poster.ExitCode, poster.ErrText, poster.Output, base.posterList)
		}
		st, _, table := visCLIStatusEveryCaller(t, ctx, cli, callers, w.AdminSecret, invalid.Planted)
		assertVisInvalidProblem(t, "CLI status", st, stateDir, invalid)
		if line := testkit.StatusTableConfigProblemPrefix + st.ConfigProblem.Message; countLines(table, line) != 1 {
			t.Errorf("CLI table lacks one %q line:\n%s", line, table)
		}
	})
}
