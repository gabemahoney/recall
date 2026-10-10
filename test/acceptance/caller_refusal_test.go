package acceptance

// Caller refusals and admin at the surfaces (Epic 12 AC 1 to 4; SR-11.1,
// SR-11.2, SR-11.3 steps 1, 2, 4 and 5, SR-15.1, SR-17), over a real
// serve and the real CLI in a connector deployment (Epic 10's connector
// fixture over the testkit corpus), with fake sidecars only and every
// admin secret generated at run time by testkit and declared only
// through a run-time-named variable (`--principal-env <VAR>` on the CLI,
// the header on MCP).
//
// Covered here:
//
//   - AC 1: every declaration of nothing is refused with
//     core.RefusalCallerIdentityMissing on both surfaces: no flag;
//     --principal-env naming an unset and an empty variable; a
//     run-time-named variable holding the admin secret in the CLI's
//     environment with no flag (the caller is never taken implicitly);
//     an empty --principal value and an empty header.
//   - AC 2: every other non-admin declaration is refused with
//     core.RefusalCallerNotRecognized: a placeholder poster ID, the
//     literal word "admin", a malformed value, a run-time wrong secret
//     (literal and named-variable forms); and the declared secret of a
//     deployment whose secret is insecure, or whose secrets file is
//     rejected, where the CLI's stderr carries the fixed secrets message
//     line before the refusal line.
//   - Every refusal: the CLI exits non-zero with nothing on stdout and
//     the refusal line on stderr; MCP returns a tool error with a single
//     text block; the CLI line minus "recall: " equals the MCP text
//     equals the exported constant.
//   - AC 3: admin through a run-time-named variable reads everything:
//     browse, lexical, semantic, hybrid, a cursor continuation and
//     annotate by internal and by external ID proceed on both surfaces,
//     where an undeclared caller is refused for each (annotate, admin
//     only since b.hat, with core.RefusalAdminCallerRequired); refused
//     annotates write nothing and admin's do. Under an invalid connectors.yaml the
//     admin declaration gets the config error, byte-identical to an
//     undeclared caller's. After a chmod 0644 on the secrets file the
//     CLI, which reads it per invocation, refuses admin with "caller not
//     recognized" after the fixed rejected message, while MCP admin keeps
//     serve's start-time read.
//   - AC 4: a wrong secret and an unknown poster ID give byte-identical
//     CLI stdout, stderr and exit code, and identical MCP results, for a
//     query ("caller not recognized") and an annotate ("admin caller
//     required"), with no request_id anywhere.
//   - The header is read per request: one MCP session whose header
//     changes between calls (unknown, cleared, admin, unknown again),
//     and two concurrent sessions with different headers, each call
//     getting its own outcome.
//   - Open mode (SR-17): with and without any declaration, the admin
//     secret's included, fresh pages are identical apart from request_id
//     (and the cursor's minting time, see openModePageShape), and a
//     continuation of one cursor is byte-identical, on both surfaces.
//   - Caller refusals, and annotate's admin-only refusals, write no
//     invocation_log row on either surface, against a control rejection
//     that writes one on each.
//
// Not covered here: request_id placement and the refused query_log rows
// (refusal_request_id_placement_test.go), the gate's unit table
// (internal/core), the never-exposed sweep, status's admin_secret state
// (status_admin_secret_test.go), the declaration plumbing of the bridge
// (mcp_stdio_test.go) and the invocation-log redaction of --principal
// (invocation_log_cli_rows_test.go). Poster reads with a declaration are
// rows of TestPosterOpenRecords (poster_open_records_test.go).
//
// Every call goes through the testkit raw-outcome runners
// (testkit/surfacecaller.go); no argv, child environment or header is
// built here.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// callerRefusalTimeout bounds one test's serves and surface calls.
	callerRefusalTimeout = 4 * time.Minute

	// callerAdminWord is the literal word "admin": there is no
	// well-known admin name, so it is just another unrecognized ID.
	callerAdminWord = "admin"

	// callerMalformedValue is a declaration shaped like no poster ID.
	callerMalformedValue = "::not a poster id::"

	// callerQueryText is the text of the ranked reads: a corpus token
	// several items carry, so admin's ranked reads have results.
	callerQueryText = testkit.TokenFreq

	// callerInvalidMode is no retrieval mode: the MCP control
	// rejection's mode.
	callerInvalidMode = "not-a-mode"

	// callerConcurrentRounds is how many calls each concurrent session
	// makes.
	callerConcurrentRounds = 4
)

// callerRefusalEnv is the serve and CLI env of these tests: Epic 10's
// connector env with the query log (and so the invocation log) on.
func callerRefusalEnv(t *testing.T) []string {
	t.Helper()
	return append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
}

// callerVarName returns a fresh environment variable name chosen at run
// time: recall has no built-in name, so a test never relies on one.
func callerVarName(t *testing.T) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return "RECALL_TEST_CALLER_" + strings.ToUpper(hex.EncodeToString(b))
}

// callerDeployment is a running connector deployment over the testkit
// corpus with a valid secrets file holding a run-time admin secret.
type callerDeployment struct {
	srv *testkit.ServeHarness
	// admin declares the admin secret through a run-time-named
	// variable: the only form an admin secret is ever passed in.
	admin testkit.SurfaceCaller
	// varName is admin's variable name, reused by the other env forms.
	varName string
	// target is the corpus item the annotates by internal ID aim at,
	// extTarget the one the annotates by external ID aim at, so each
	// form's write is observed on its own item.
	target, extTarget coretype.Item
}

// startCallerDeployment loads the testkit corpus settled (loadSettled:
// serve starts with no queued work, so admin's ranked pages read on the
// two surfaces see one store state, b.8f6) and starts serve on it as a
// connector deployment (one instance over a source path that need not
// exist, as in connector_deployment_refusal_test.go) with secrets.
func startCallerDeployment(t *testing.T, env []string, secrets testkit.SecretsFixture) *callerDeployment {
	t.Helper()
	h := loadSettled(t)
	target, extTarget := h.Item(testkit.ItemInfraOncallBoot), h.Item(testkit.ItemInfraTerraDrift)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   h.StateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Visibility: ptr(testkit.VisibilityEmpty()),
		Secrets:    &secrets,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	name := callerVarName(t)
	return &callerDeployment{
		srv:       srv,
		admin:     testkit.CallerEnv(name, srv.Secrets.AdminSecret.Reveal()),
		varName:   name,
		target:    target,
		extTarget: extTarget,
	}
}

// browseReq is a fresh browse read declaring c.
func browseReq(c testkit.SurfaceCaller) testkit.SurfaceRequest {
	return testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), Caller: c}
}

// runQueryBoth runs req on the CLI and over MCP (a fresh session with
// req.Caller's header) against h and returns both raw outcomes.
func runQueryBoth(t *testing.T, ctx context.Context, h *testkit.ServeHarness, req testkit.SurfaceRequest) (testkit.CLIOutcome, *sdk.CallToolResult) {
	t.Helper()
	cli, err := testkit.RunCLIQueryOutcome(ctx, h, req)
	if err != nil {
		t.Fatalf("CLI query (%s): %v", req.Caller, err)
	}
	res, err := testkit.RunMCPQueryResult(ctx, h, req)
	if err != nil {
		t.Fatalf("MCP query (%s): %v", req.Caller, err)
	}
	return cli, res
}

// runAnnotateBoth runs annotate a declaring c on both surfaces.
func runAnnotateBoth(t *testing.T, ctx context.Context, h *testkit.ServeHarness, a testkit.RefusalAnnotate, c testkit.SurfaceCaller) (testkit.CLIOutcome, *sdk.CallToolResult) {
	t.Helper()
	cli, err := testkit.RunCLIAnnotateOutcome(ctx, h, a, c)
	if err != nil {
		t.Fatalf("CLI annotate (%s): %v", c, err)
	}
	res, err := testkit.RunMCPAnnotateResult(ctx, h, a, c)
	if err != nil {
		t.Fatalf("MCP annotate (%s): %v", c, err)
	}
	return cli, res
}

// mcpSingleText returns the text of a result whose content is exactly
// one text block; ok is false otherwise.
func mcpSingleText(res *sdk.CallToolResult) (text string, ok bool) {
	if res == nil || len(res.Content) != 1 {
		return "", false
	}
	tc, isText := res.Content[0].(*sdk.TextContent)
	if !isText {
		return "", false
	}
	return tc.Text, true
}

// assertCallerRefusal checks one refusal on both surfaces: the CLI exits
// non-zero, prints nothing on stdout and exactly preamble followed by
// the refusal line on stderr; MCP returns a tool error made of a single
// text block; and the CLI line minus "recall: ", the MCP text and want
// are byte-identical. preamble is the fixed secrets message line a
// rejected or insecure secret puts first, or "".
func assertCallerRefusal(t *testing.T, what string, cli testkit.CLIOutcome, res *sdk.CallToolResult, want, preamble string) {
	t.Helper()
	bare := cliRefusalText(t, what, cli, preamble)
	text := mcpRefusalText(t, what, res)
	if bare != text || text != want {
		t.Errorf("%s: CLI line minus prefix %q, MCP text %q, constant %q; want all equal", what, bare, text, want)
	}
}

// cliRefusalText checks the CLI half of a refusal (see
// assertCallerRefusal) and returns the refusal line minus "recall: ".
func cliRefusalText(t *testing.T, what string, cli testkit.CLIOutcome, preamble string) string {
	t.Helper()
	if cli.ExitCode == 0 {
		t.Errorf("%s: CLI exit code 0; want non-zero", what)
	}
	if cli.Stdout != "" {
		t.Errorf("%s: CLI stdout %q; want nothing", what, cli.Stdout)
	}
	rest, ok := strings.CutPrefix(cli.Stderr, preamble)
	if !ok {
		t.Errorf("%s: CLI stderr %q does not start with %q", what, cli.Stderr, preamble)
	}
	line, ok := strings.CutSuffix(rest, "\n")
	if !ok || strings.Contains(line, "\n") {
		t.Errorf("%s: CLI stderr after the preamble is not one line: %q", what, rest)
	}
	bare, ok := strings.CutPrefix(line, testkit.CLIRefusalPrefix)
	if !ok {
		t.Errorf("%s: CLI refusal line %q lacks %q", what, line, testkit.CLIRefusalPrefix)
	}
	return bare
}

// mcpRefusalText checks the MCP half of a refusal (see
// assertCallerRefusal) and returns its text.
func mcpRefusalText(t *testing.T, what string, res *sdk.CallToolResult) string {
	t.Helper()
	if !res.IsError {
		t.Errorf("%s: MCP result is not a tool error", what)
	}
	text, ok := mcpSingleText(res)
	if !ok || res.StructuredContent != nil {
		t.Errorf("%s: MCP result is not a single text block (%d blocks, structured %v)",
			what, len(res.Content), res.StructuredContent != nil)
	}
	return text
}

// requireCLIPage fails t unless out is a success whose stdout is one
// page, and returns it.
func requireCLIPage(t *testing.T, what string, out testkit.CLIOutcome) *core.Page {
	t.Helper()
	if out.ExitCode != 0 {
		t.Fatalf("%s: CLI exit code %d; want 0\nstderr: %s", what, out.ExitCode, out.Stderr)
	}
	var page core.Page
	if err := json.Unmarshal([]byte(out.Stdout), &page); err != nil {
		t.Fatalf("%s: CLI stdout is not a page: %v\n%s", what, err, out.Stdout)
	}
	return &page
}

// requireMCPPage fails t unless res is a success whose text is one
// page, and returns it.
func requireMCPPage(t *testing.T, what string, res *sdk.CallToolResult) *core.Page {
	t.Helper()
	text, ok := mcpSingleText(res)
	if res.IsError || !ok {
		t.Fatalf("%s: MCP result is a tool error or not one text block: %q", what, text)
	}
	var page core.Page
	if err := json.Unmarshal([]byte(text), &page); err != nil {
		t.Fatalf("%s: MCP text is not a page: %v\n%s", what, err, text)
	}
	return &page
}

// assertAdminQuery checks that req (declaring admin) proceeds on both
// surfaces and the two pages agree (testkit.CheckEquivalence), and
// returns the CLI page.
func assertAdminQuery(t *testing.T, ctx context.Context, h *testkit.ServeHarness, what string, req testkit.SurfaceRequest) *core.Page {
	t.Helper()
	cli, res := runQueryBoth(t, ctx, h, req)
	cliPage := requireCLIPage(t, what, cli)
	mcpPage := requireMCPPage(t, what, res)
	if err := testkit.CheckEquivalence(map[string]*core.Page{
		testkit.StatusSurfaceCLI: cliPage, testkit.StatusSurfaceMCP: mcpPage,
	}, 1e-9); err != nil {
		t.Errorf("%s: %v", what, err)
	}
	return cliPage
}

// TestCallerRefusal_AC1_NothingDeclaredIsIdentityMissing: every way of
// declaring nothing is refused with "caller identity missing" on both
// surfaces, with the admin secret present and enabled.
func TestCallerRefusal_AC1_NothingDeclaredIsIdentityMissing(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	d := startCallerDeployment(t, env, testkit.SecretsFixture{})

	cases := []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"no declaration", testkit.SurfaceCaller{}},
		{"principal-env naming an unset variable", testkit.CallerEnvUnset(d.varName)},
		{"principal-env naming an empty variable", testkit.CallerEnv(d.varName, "")},
		{"admin secret in a named variable but no flag", testkit.CallerEnvWithoutFlag(d.varName, d.srv.Secrets.AdminSecret.Reveal())},
		{"empty principal and empty header", testkit.CallerLiteral("")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, res := runQueryBoth(t, ctx, d.srv, browseReq(tc.caller))
			assertCallerRefusal(t, tc.name, cli, res, core.RefusalCallerIdentityMissing, "")
		})
	}
}

// TestCallerRefusal_AC2_DeclaredCallerNotRecognized: every non-admin
// declaration is refused with "caller not recognized", including the
// declared secret of a deployment whose admin is disabled because the
// secret is insecure or the file is rejected.
func TestCallerRefusal_AC2_DeclaredCallerNotRecognized(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()

	t.Run("admin present", func(t *testing.T) {
		d := startCallerDeployment(t, env, testkit.SecretsFixture{})
		wrong := testkit.NewWrongSecret(t, d.srv.Secrets.AdminSecret)
		cases := []struct {
			name   string
			caller testkit.SurfaceCaller
		}{
			{"placeholder poster ID", testkit.CallerLiteral(testkit.ContractPosterID)},
			{"the literal word admin", testkit.CallerLiteral(callerAdminWord)},
			{"malformed value", testkit.CallerLiteral(callerMalformedValue)},
			{"wrong secret, literal", testkit.CallerLiteral(wrong.Reveal())},
			{"wrong secret, named variable", testkit.CallerEnv(d.varName, wrong.Reveal())},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cli, res := runQueryBoth(t, ctx, d.srv, browseReq(tc.caller))
				assertCallerRefusal(t, tc.name, cli, res, core.RefusalCallerNotRecognized, "")
			})
		}
	})

	// Admin is disabled outside the present state: declaring the file's
	// secret is just another unrecognized declaration. The CLI reads the
	// file per invocation and prints the fixed secrets message first.
	disabled := []struct {
		name     string
		fixture  testkit.SecretsFixture
		preamble func(w *testkit.WrittenSecrets) string
	}{
		{
			name:     "insecure secret declared",
			fixture:  testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretShort)},
			preamble: func(*testkit.WrittenSecrets) string { return config.AdminSecretInsecureMessage },
		},
		{
			name:    "rejected file's secret declared",
			fixture: testkit.SecretsFixture{Variant: testkit.SecretsGroupBits},
			preamble: func(w *testkit.WrittenSecrets) string {
				return (&config.SecretsFileError{Path: w.Path, Problem: config.SecretsFileGroupOrOtherAccess}).Error()
			},
		},
	}
	for _, tc := range disabled {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := testkit.StartServe(t, testkit.ServeOptions{
				StateDir:   t.TempDir(),
				Env:        env,
				Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
				Visibility: ptr(testkit.VisibilityEmpty()),
				Secrets:    &tc.fixture,
			})
			if err != nil {
				t.Fatalf("testkit.StartServe: %v", err)
			}
			declared := testkit.CallerEnv(callerVarName(t), srv.Secrets.AdminSecret.Reveal())
			cli, res := runQueryBoth(t, ctx, srv, browseReq(declared))
			preamble := testkit.CLIRefusalPrefix + tc.preamble(srv.Secrets) + "\n"
			assertCallerRefusal(t, tc.name, cli, res, core.RefusalCallerNotRecognized, preamble)
		})
	}
}

// TestCallerRefusal_AC3_AdminViaNamedVariableReadsEverything: admin,
// declared through a run-time-named variable, proceeds on every read
// kind and both annotate forms on both surfaces, where an undeclared
// caller is refused; and a config error refuses admin too.
func TestCallerRefusal_AC3_AdminViaNamedVariableReadsEverything(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	d := startCallerDeployment(t, env, testkit.SecretsFixture{})

	k := 1
	first := assertAdminQuery(t, ctx, d.srv, "admin browse for a cursor", testkit.SurfaceRequest{
		Mode:   string(coretype.RetrievalModeBrowse),
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
		Caller: d.admin,
	})
	if first.NextCursor == nil {
		t.Fatalf("admin browse at k=1 issued no cursor (has_more=%v); want one to continue", first.HasMore)
	}
	cursor := *first.NextCursor

	reads := []struct {
		name string
		req  testkit.SurfaceRequest
	}{
		{"browse", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}},
		{"lexical", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: callerQueryText}},
		{"semantic", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeSemantic), Text: callerQueryText}},
		{"hybrid", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeHybrid), Text: callerQueryText}},
		{"cursor continuation", testkit.SurfaceRequest{Cursor: cursor}},
	}
	for _, rd := range reads {
		t.Run(rd.name, func(t *testing.T) {
			cli, res := runQueryBoth(t, ctx, d.srv, rd.req)
			assertCallerRefusal(t, "undeclared "+rd.name, cli, res, core.RefusalCallerIdentityMissing, "")

			req := rd.req
			req.Caller = d.admin
			page := assertAdminQuery(t, ctx, d.srv, "admin "+rd.name, req)
			t.Logf("admin %s: %d results, has_more %v", rd.name, len(page.Results), page.HasMore)
			if rd.name == "browse" && len(page.Results) == 0 {
				t.Errorf("admin browse returned no results; want the corpus")
			}
		})
	}

	annotates := []struct {
		name   string
		a      testkit.RefusalAnnotate
		target coretype.Item
	}{
		{"annotate by internal ID", testkit.RefusalAnnotate{ItemID: d.target.ID}, d.target},
		{"annotate by external ID", testkit.RefusalAnnotate{Source: d.extTarget.Source, ExternalID: d.extTarget.ExternalID}, d.extTarget},
	}
	for _, an := range annotates {
		t.Run(an.name, func(t *testing.T) {
			cli, res := runAnnotateBoth(t, ctx, d.srv, an.a, testkit.SurfaceCaller{})
			assertCallerRefusal(t, "undeclared "+an.name, cli, res, core.RefusalAdminCallerRequired, "")
			if hasRefusalTag(t, ctx, d.srv.StateDir, an.target) {
				t.Fatalf("refused annotates attached %q", testkit.RefusalAnnotateTag)
			}

			cli, res = runAnnotateBoth(t, ctx, d.srv, an.a, d.admin)
			if cli.ExitCode != 0 || !json.Valid([]byte(cli.Stdout)) {
				t.Errorf("admin %s on the CLI: exit %d, stdout %q, stderr %q; want a result", an.name, cli.ExitCode, cli.Stdout, cli.Stderr)
			}
			if text, ok := mcpSingleText(res); res.IsError || !ok || !json.Valid([]byte(text)) {
				t.Errorf("admin %s over MCP: is_error %v, text %q; want a result", an.name, res.IsError, text)
			}
			if !hasRefusalTag(t, ctx, d.srv.StateDir, an.target) {
				t.Errorf("admin %s did not attach %q", an.name, testkit.RefusalAnnotateTag)
			}
		})
	}

	t.Run("invalid connectors.yaml refuses admin with the config error", func(t *testing.T) {
		h := testkit.Load(t)
		if err := h.Close(); err != nil {
			t.Fatalf("testkit.Handle.Close: %v", err)
		}
		invalid := testkit.ConnectorsInvalidUnknownKey()
		invalid.Write(t, h.StateDir)
		w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
		cli, err := testkit.NewCLIOnlyHarness(h.StateDir, append(append([]string(nil), env...), w.Env...))
		if err != nil {
			t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
		}
		admin := testkit.CallerEnv(callerVarName(t), w.AdminSecret.Reveal())

		undeclared, err := testkit.RunCLIQueryOutcome(ctx, cli, browseReq(testkit.SurfaceCaller{}))
		if err != nil {
			t.Fatalf("undeclared CLI query: %v", err)
		}
		for _, run := range []struct {
			name string
			do   func() (testkit.CLIOutcome, error)
		}{
			{"admin query", func() (testkit.CLIOutcome, error) { return testkit.RunCLIQueryOutcome(ctx, cli, browseReq(admin)) }},
			{"admin annotate", func() (testkit.CLIOutcome, error) {
				return testkit.RunCLIAnnotateOutcome(ctx, cli, testkit.RefusalAnnotate{ItemID: d.target.ID}, admin)
			}},
		} {
			out, err := run.do()
			if err != nil {
				t.Fatalf("%s: %v", run.name, err)
			}
			if out.ExitCode == 0 || out.Stdout != "" {
				t.Errorf("%s: exit %d, stdout %q; want a refusal", run.name, out.ExitCode, out.Stdout)
			}
			line := assertConfigRefusalLine(t, run.name, out.Stderr, h.StateDir, invalid.Problem, invalid.Planted)
			t.Logf("%s: %q", run.name, line)
			if out != undeclared {
				t.Errorf("%s outcome %+v differs from the undeclared caller's %+v", run.name, out, undeclared)
			}
		}
	})

	// Last: it changes the deployment's secrets file. The CLI reads the
	// file per invocation, so a rejected file disables its admin at
	// once; serve read it at start, so MCP admin keeps working until a
	// restart.
	t.Run("after chmod 0644 the CLI refuses admin while serve keeps its start-time read", func(t *testing.T) {
		w := d.srv.Secrets
		if err := os.Chmod(w.Path, chmodRejectedMode); err != nil {
			t.Fatalf("chmod %o: %v", chmodRejectedMode, err)
		}
		cli, res := runQueryBoth(t, ctx, d.srv, browseReq(d.admin))
		preamble := testkit.CLIRefusalPrefix +
			(&config.SecretsFileError{Path: w.Path, Problem: config.SecretsFileGroupOrOtherAccess}).Error() + "\n"
		if got := cliRefusalText(t, "CLI admin after chmod", cli, preamble); got != core.RefusalCallerNotRecognized {
			t.Errorf("CLI admin after chmod: refusal %q; want %q", got, core.RefusalCallerNotRecognized)
		}
		requireMCPPage(t, "MCP admin after chmod", res)
	})
}

// hasRefusalTag reports whether it carries testkit.RefusalAnnotateTag,
// read through the store.
func hasRefusalTag(t *testing.T, ctx context.Context, stateDir string, it coretype.Item) bool {
	t.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	for _, a := range itemAnnotations(t, ctx, s, it) {
		if a.Key == testkit.RefusalAnnotateTag {
			return true
		}
	}
	return false
}

// TestCallerRefusal_AC4_WrongSecretIsAnUnknownCaller: a run-time wrong
// secret and an unknown poster ID, declared in the same form, give
// byte-identical CLI outcomes and identical MCP results, for a query and
// an annotate (admin only, b.hat: "admin caller required" for both),
// with no request_id anywhere.
func TestCallerRefusal_AC4_WrongSecretIsAnUnknownCaller(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	d := startCallerDeployment(t, env, testkit.SecretsFixture{})
	wrong := testkit.NewWrongSecret(t, d.srv.Secrets.AdminSecret).Reveal()

	forms := []struct {
		name           string
		wrong, unknown testkit.SurfaceCaller
	}{
		{"literal", testkit.CallerLiteral(wrong), testkit.CallerLiteral(testkit.ContractPosterID)},
		{"named variable", testkit.CallerEnv(d.varName, wrong), testkit.CallerEnv(d.varName, testkit.ContractPosterID)},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			type outcome struct {
				cli testkit.CLIOutcome
				mcp *sdk.CallToolResult
			}
			ops := []struct {
				name string
				want string
				run  func(c testkit.SurfaceCaller) outcome
			}{
				{"query", core.RefusalCallerNotRecognized, func(c testkit.SurfaceCaller) outcome {
					cli, res := runQueryBoth(t, ctx, d.srv, browseReq(c))
					return outcome{cli, res}
				}},
				{"annotate", core.RefusalAdminCallerRequired, func(c testkit.SurfaceCaller) outcome {
					cli, res := runAnnotateBoth(t, ctx, d.srv, testkit.RefusalAnnotate{ItemID: d.target.ID}, c)
					return outcome{cli, res}
				}},
			}
			for _, op := range ops {
				w, u := op.run(f.wrong), op.run(f.unknown)
				assertCallerRefusal(t, op.name+" with a wrong secret", w.cli, w.mcp, op.want, "")
				if w.cli != u.cli {
					t.Errorf("%s: CLI outcome with a wrong secret %+v differs from an unknown ID's %+v", op.name, w.cli, u.cli)
				}
				wj, err := json.Marshal(w.mcp)
				if err != nil {
					t.Fatalf("marshal MCP result: %v", err)
				}
				uj, err := json.Marshal(u.mcp)
				if err != nil {
					t.Fatalf("marshal MCP result: %v", err)
				}
				if string(wj) != string(uj) {
					t.Errorf("%s: MCP result with a wrong secret %s differs from an unknown ID's %s", op.name, wj, uj)
				}
				for where, s := range map[string]string{"CLI stdout": w.cli.Stdout, "CLI stderr": w.cli.Stderr, "MCP result": string(wj)} {
					if strings.Contains(s, "request_id") {
						t.Errorf("%s: %s carries request_id: %q", op.name, where, s)
					}
				}
				t.Logf("%s: exit %d, stderr %q, mcp %s (wrong secret == unknown ID)", op.name, w.cli.ExitCode, w.cli.Stderr, wj)
			}
		})
	}
}

// TestCallerRefusal_MCPHeaderReadPerRequest: serve reads the header on
// every request: one session's calls follow its header as it changes,
// and concurrent sessions with different headers never see each
// other's outcome.
func TestCallerRefusal_MCPHeaderReadPerRequest(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	d := startCallerDeployment(t, env, testkit.SecretsFixture{})
	unknown := testkit.CallerLiteral(testkit.ContractPosterID)

	// check classifies one call's result: "" for admin's page, else the
	// refusal text, or a description of anything else.
	check := func(res *sdk.CallToolResult) string {
		text, ok := mcpSingleText(res)
		switch {
		case !ok:
			return fmt.Sprintf("<%d content blocks>", len(res.Content))
		case res.IsError:
			return text
		case json.Valid([]byte(text)):
			return ""
		}
		return "<non-JSON success " + text + ">"
	}

	t.Run("one session, header changes between calls", func(t *testing.T) {
		s, err := testkit.DialMCPHTTPCaller(ctx, d.srv.MCPURL, unknown)
		if err != nil {
			t.Fatalf("testkit.DialMCPHTTPCaller: %v", err)
		}
		defer func() { _ = s.Close() }()
		steps := []struct {
			name   string
			caller testkit.SurfaceCaller
			want   string
		}{
			{"unknown ID", unknown, core.RefusalCallerNotRecognized},
			{"header cleared", testkit.SurfaceCaller{}, core.RefusalCallerIdentityMissing},
			{"admin", d.admin, ""},
			{"unknown ID again", unknown, core.RefusalCallerNotRecognized},
		}
		for _, st := range steps {
			s.SetCaller(st.caller)
			res, err := s.CallQuery(ctx, browseReq(testkit.SurfaceCaller{}))
			if err != nil {
				t.Fatalf("%s: %v", st.name, err)
			}
			if got := check(res); got != st.want {
				t.Errorf("%s: outcome %q; want %q (\"\" is a page)", st.name, got, st.want)
			}
		}
	})

	t.Run("two concurrent sessions with different headers", func(t *testing.T) {
		sessions := []struct {
			name   string
			caller testkit.SurfaceCaller
			want   string
		}{
			{"admin", d.admin, ""},
			{"unknown ID", unknown, core.RefusalCallerNotRecognized},
		}
		got := make([][]string, len(sessions))
		errs := make([]error, len(sessions))
		var wg sync.WaitGroup
		for i, sess := range sessions {
			s, err := testkit.DialMCPHTTPCaller(ctx, d.srv.MCPURL, sess.caller)
			if err != nil {
				t.Fatalf("%s: testkit.DialMCPHTTPCaller: %v", sess.name, err)
			}
			defer func() { _ = s.Close() }()
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range callerConcurrentRounds {
					res, err := s.CallQuery(ctx, browseReq(testkit.SurfaceCaller{}))
					if err != nil {
						errs[i] = err
						return
					}
					got[i] = append(got[i], check(res))
				}
			}()
		}
		wg.Wait()
		for i, sess := range sessions {
			if errs[i] != nil {
				t.Fatalf("%s session: %v", sess.name, errs[i])
			}
			if len(got[i]) != callerConcurrentRounds {
				t.Errorf("%s session made %d calls; want %d", sess.name, len(got[i]), callerConcurrentRounds)
			}
			for n, g := range got[i] {
				if g != sess.want {
					t.Errorf("%s session call %d: outcome %q; want %q (\"\" is a page)", sess.name, n, g, sess.want)
				}
			}
		}
	})
}

// openModePageShape returns a fresh page's JSON text in the form two
// fresh queries can be compared in: request_id removed (each fresh
// query mints its own), and the cursor replaced by its decoded payload
// without RequestID and ReferenceTime (the minting instant, frozen at
// page 1 from the clock). Everything else is compared as returned.
func openModePageShape(t *testing.T, what, text string) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(text), &m); err != nil {
		t.Fatalf("%s: not a page: %v\n%s", what, err, text)
	}
	id, _ := m["request_id"].(string)
	if !testkit.WellFormedRequestID(id) {
		t.Errorf("%s: request_id %q is not well formed", what, id)
	}
	delete(m, "request_id")
	if c, ok := m["cursor"].(string); ok {
		p, err := core.DecodeCursor(c)
		if err != nil {
			t.Fatalf("%s: decode cursor: %v", what, err)
		}
		p.RequestID, p.ReferenceTime = "", time.Time{}
		m["cursor"] = p
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("%s: marshal: %v", what, err)
	}
	return string(b)
}

// TestCallerRefusal_OpenModeIgnoresDeclaration (SR-17): in open mode, a
// secrets file present, every declaration, the admin secret's included,
// gets the undeclared caller's pages on both surfaces.
func TestCallerRefusal_OpenModeIgnoresDeclaration(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	// Settled: the lexical pages of every declaration on both surfaces
	// are compared exactly, so serve must write nothing meanwhile (b.8f6).
	stateDir := prepareSettledStateDir(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: env, Secrets: &testkit.SecretsFixture{}})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	name := callerVarName(t)
	admin := srv.Secrets.AdminSecret.Reveal()
	declarations := []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"no declaration", testkit.SurfaceCaller{}},
		{"admin via named variable", testkit.CallerEnv(name, admin)},
		{"wrong secret", testkit.CallerLiteral(testkit.NewWrongSecret(t, srv.Secrets.AdminSecret).Reveal())},
		{"placeholder poster ID", testkit.CallerLiteral(testkit.ContractPosterID)},
		{"the literal word admin", testkit.CallerLiteral(callerAdminWord)},
		{"malformed value", testkit.CallerLiteral(callerMalformedValue)},
		{"principal-env naming an unset variable", testkit.CallerEnvUnset(name)},
		{"admin secret in a named variable but no flag", testkit.CallerEnvWithoutFlag(name, admin)},
		{"empty principal and empty header", testkit.CallerLiteral("")},
	}

	k := 2
	fresh := []struct {
		name string
		req  testkit.SurfaceRequest
	}{
		{"browse", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), K: &k}},
		{"lexical", testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: callerQueryText, K: &k}},
	}
	var cursor string
	for _, fr := range fresh {
		t.Run(fr.name, func(t *testing.T) {
			var baseline string
			for _, decl := range declarations {
				req := fr.req
				req.Caller = decl.caller
				cli, res := runQueryBoth(t, ctx, srv, req)
				if cli.ExitCode != 0 || cli.Stderr != "" {
					t.Fatalf("%s: CLI exit %d, stderr %q; want a page and no stderr", decl.name, cli.ExitCode, cli.Stderr)
				}
				text, ok := mcpSingleText(res)
				if res.IsError || !ok {
					t.Fatalf("%s: MCP result is a tool error or not one text block: %q", decl.name, text)
				}
				cliShape := openModePageShape(t, decl.name+" CLI", cli.Stdout)
				mcpShape := openModePageShape(t, decl.name+" MCP", text)
				if baseline == "" {
					baseline = cliShape
					if fr.name == "browse" {
						var p core.Page
						if err := json.Unmarshal([]byte(cli.Stdout), &p); err != nil || p.NextCursor == nil {
							t.Fatalf("baseline browse issued no cursor (err %v)", err)
						}
						cursor = *p.NextCursor
					}
				}
				for surface, shape := range map[string]string{"CLI": cliShape, "MCP": mcpShape} {
					if shape != baseline {
						t.Errorf("%s %s page differs from the undeclared caller's:\n got %s\nwant %s", decl.name, surface, shape, baseline)
					}
				}
			}
		})
	}
	if cursor == "" {
		t.Fatal("no cursor to continue")
	}

	t.Run("cursor continuation", func(t *testing.T) {
		var wantCLI, wantMCP string
		for i, decl := range declarations {
			cli, res := runQueryBoth(t, ctx, srv, testkit.SurfaceRequest{Cursor: cursor, Caller: decl.caller})
			text, ok := mcpSingleText(res)
			if cli.ExitCode != 0 || res.IsError || !ok {
				t.Fatalf("%s: CLI exit %d (stderr %q), MCP is_error %v; want pages", decl.name, cli.ExitCode, cli.Stderr, res.IsError)
			}
			if i == 0 {
				wantCLI, wantMCP = cli.Stdout+cli.Stderr, text
				continue
			}
			if got := cli.Stdout + cli.Stderr; got != wantCLI {
				t.Errorf("%s CLI continuation differs from the undeclared caller's:\n got %s\nwant %s", decl.name, got, wantCLI)
			}
			if text != wantMCP {
				t.Errorf("%s MCP continuation differs from the undeclared caller's:\n got %s\nwant %s", decl.name, text, wantMCP)
			}
		}
	})
}

// TestCallerRefusal_WritesNoInvocationLogRows: caller refusals are not
// invocation-log rejections, and neither is annotate's admin-only
// refusal (b.hat). With the log on, refused queries and annotates on
// both surfaces leave the invocation_log row count unchanged, while a
// control rejection from admin adds one row per surface: --k 0 on the
// CLI (cli_validation) and an out-of-enum mode over MCP (mcp_schema).
func TestCallerRefusal_WritesNoInvocationLogRows(t *testing.T) {
	t.Parallel()
	env := callerRefusalEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), callerRefusalTimeout)
	defer cancel()
	d := startCallerDeployment(t, env, testkit.SecretsFixture{})
	count := func() int {
		t.Helper()
		rows, err := testkit.ReadInvocationLogStateDir(ctx, d.srv.StateDir)
		if err != nil {
			t.Fatalf("testkit.ReadInvocationLogStateDir: %v", err)
		}
		return len(rows)
	}
	wrong := testkit.NewWrongSecret(t, d.srv.Secrets.AdminSecret).Reveal()
	refused := []struct {
		name   string
		caller testkit.SurfaceCaller
		want   string
	}{
		{"no declaration", testkit.SurfaceCaller{}, core.RefusalCallerIdentityMissing},
		{"unknown ID", testkit.CallerLiteral(testkit.ContractPosterID), core.RefusalCallerNotRecognized},
		{"wrong secret", testkit.CallerEnv(d.varName, wrong), core.RefusalCallerNotRecognized},
	}

	before := count()
	for _, r := range refused {
		cli, res := runQueryBoth(t, ctx, d.srv, browseReq(r.caller))
		assertCallerRefusal(t, r.name+" query", cli, res, r.want, "")
		cli, res = runAnnotateBoth(t, ctx, d.srv, testkit.RefusalAnnotate{ItemID: d.target.ID}, r.caller)
		assertCallerRefusal(t, r.name+" annotate", cli, res, core.RefusalAdminCallerRequired, "")
	}
	if after := count(); after != before {
		t.Errorf("caller refusals moved the invocation_log row count from %d to %d; want no rows", before, after)
	}

	// Control: the recorder is live on both surfaces.
	zero := 0
	cli, err := testkit.RunCLIQueryOutcome(ctx, d.srv, testkit.SurfaceRequest{
		Mode: string(coretype.RetrievalModeBrowse), K: &zero, Caller: d.admin,
	})
	if err != nil {
		t.Fatalf("CLI control: %v", err)
	}
	if cli.ExitCode == 0 {
		t.Fatal("CLI control query with --k 0 succeeded; want a rejection")
	}
	if n := count(); n != before+1 {
		t.Errorf("CLI control rejection moved the row count from %d to %d; want one row", before, n)
	}
	res, err := testkit.RunMCPQueryResult(ctx, d.srv, testkit.SurfaceRequest{
		Mode: callerInvalidMode, Text: callerQueryText, Caller: d.admin,
	})
	if err != nil {
		t.Fatalf("MCP control: %v", err)
	}
	if !res.IsError {
		t.Fatal("MCP control query with an out-of-enum mode succeeded; want a rejection")
	}
	if n := count(); n != before+2 {
		t.Errorf("MCP control rejection moved the row count from %d to %d; want one more row", before+1, n)
	}
}
