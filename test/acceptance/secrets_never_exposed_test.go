package acceptance

// The never-exposed sweep (SR-15.2, SR-11.4; Epic 12 AC for the admin
// secret and declared callers). Every secret and every declared value is
// generated at run time; the sweep looks for each raw value with
// testkit.AssertNoSecrets, which reports a location and a match count,
// never a value.
//
// TestSecretsNeverExposed_ServeAndSurfaces runs real serves in a
// connector deployment (Epic 10's connector fixture, fake sidecars, the
// query log on) in three admin-secret states, each with its own
// test-owned secrets file:
//
//   - present (the testkit corpus, so admin reads return items): admin
//     reads (browse, lexical, a cursor continuation) and annotate on both
//     surfaces through the run-time named variable; a wrong secret and a
//     run-time unknown poster ID, as literals and through the variable,
//     refused with "caller not recognized"; the runners' own failure
//     texts for those refusals; one MCP session whose header changes
//     between calls; validation rejections with a caller declared (rows
//     in invocation_log); the both-flags rejection and `serve
//     --principal` / `serve --principal-env` with run-time values; status
//     on both surfaces (CLI JSON and table, with stderr, and MCP) with and
//     without a declaration; the stdio bridge declaring the secret through
//     its variable and an unknown ID as a literal, each against the serve
//     and against a port nothing listens on; then the file chmodded
//     to 0644 (the CLI reads it rejected, serve keeps its start-time
//     copy), and CLI-only runs against five rejected file variants
//     (group bits, other bits, symlink, parse failure, duplicate key)
//     holding another strong secret;
//   - insecure (a short secret) and rejected (a duplicate admin key)
//     serves: the same reads, annotate, rejections and status, every
//     declaration refused.
//
// Swept for every value of the test (all three files' secrets, the wrong
// secret and the unknown ID): every CLI stdout and stderr, every MCP tool
// result (all content and structured content), every runner error text,
// serve's output, serve's argv and environment (/proc), the bridge's
// argv (/proc), every bridge's stderr (the attach line, or the dial
// error of a bridge whose upstream is unreachable) and the unreachable
// bridges' stdout, every file under each state directory (logs, the
// database and its WAL), and every column of every query_log,
// query_results and invocation_log row. A positive control reads each
// secrets file and requires the value there, so the matcher is not
// vacuous. Request headers sent to serve are the declared values, so the
// serve-output sweep covers them.
//
// TestSecretsNeverExposed_Supervisor runs the supervisor from the
// testkit hook binary with every child a supervisorfake fake (never a
// real `recall supervise`, never a real sidecar) and a present secrets
// file in the harness's pinned config home, once through the documented
// start command (respawn loop) and once started directly with the admin
// secret in a run-time named variable of its own environment (an
// operator shell that exported it for --principal-env). Swept: the start
// command's output, the loop's and the supervisor's argv and environment
// (the supervisor's environment only on the start-command path, where
// the variable must not be carried), the loop log, the supervisor's
// output and log, every child log, every child's recorded argv and
// environment (supervisorfake records) and its live /proc argv and
// environment, and every file under the harness's directories except
// the secrets file itself.
//
// Not covered here: the refusal texts and their byte identity
// (caller_refusal_test.go and internal/core), request_id placement and
// refused-row contents (refusal_request_id_placement_test.go), raw_input
// redaction case by case (invocation_log_cli_rows_test.go), the bridge's
// header forwarding (mcp_stdio_test.go), the admin-secret status states
// (status_admin_secret_test.go), and the children's environment
// allowlists (internal/supervise).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// neverExposedTimeout bounds the serve test: three serves and their
	// surface calls.
	neverExposedTimeout = 5 * time.Minute

	// neverExposedRejectionTimeout bounds one flag-rejection run, which
	// must exit before doing anything.
	neverExposedRejectionTimeout = 30 * time.Second

	// neverExposedSupervisorBound bounds each supervisor wait.
	neverExposedSupervisorBound = 30 * time.Second

	// neverExposedVarPrefix starts the run-time named variable
	// --principal-env names (recall has no built-in name).
	neverExposedVarPrefix = "NEVER_EXPOSED_CALLER_"

	// neverExposedUnreachableText is in the bridge's stderr when its
	// upstream dial fails (mcp_stdio_failure_test.go pins the full text).
	neverExposedUnreachableText = "cannot reach the recall MCP surface"

	// neverExposedItemID is the annotate target in the empty
	// deployments: the gate refuses before the item is resolved.
	neverExposedItemID = 1
)

// neverExposedValues are every secret and declared value of one test,
// each generated at run time.
type neverExposedValues struct {
	admin    testkit.TestSecret // the present file's strong admin secret
	insecure testkit.TestSecret // the insecure file's short secret
	rejected testkit.TestSecret // the strong secret inside rejected files
	wrong    testkit.TestSecret // a strong value that is no file's secret
	unknown  testkit.TestSecret // a well-formed poster ID nobody configured
	// callerVar is the variable --principal-env names.
	callerVar string
}

func newNeverExposedValues(t *testing.T) neverExposedValues {
	t.Helper()
	admin := testkit.NewAdminSecret(t)
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return neverExposedValues{
		admin:     admin,
		insecure:  testkit.NewWeakSecret(t, testkit.WeakSecretShort),
		rejected:  testkit.NewWrongSecret(t, admin),
		wrong:     testkit.NewWrongSecret(t, admin),
		unknown:   testkit.NewWeakSecret(t, testkit.WeakSecretPosterID),
		callerVar: neverExposedVarPrefix + strings.ToUpper(hex.EncodeToString(b)),
	}
}

func (v neverExposedValues) all() []testkit.TestSecret {
	return []testkit.TestSecret{v.admin, v.insecure, v.rejected, v.wrong, v.unknown}
}

// neverExposedSweep checks each location for every value and counts the
// locations it checked.
type neverExposedSweep struct {
	values    []testkit.TestSecret
	locations int
}

func (s *neverExposedSweep) bytes(t *testing.T, location string, data []byte) {
	t.Helper()
	testkit.AssertNoSecrets(t, location, data, s.values...)
	s.locations++
}

func (s *neverExposedSweep) text(t *testing.T, location, data string) {
	t.Helper()
	s.bytes(t, location, []byte(data))
}

// json sweeps v's JSON encoding. Every value of the test is URL-safe
// base64 or a poster ID, none of whose characters JSON escapes, so a
// value in v appears verbatim in the encoding.
func (s *neverExposedSweep) json(t *testing.T, location string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: marshal: %v", location, err)
	}
	s.bytes(t, location, b)
}

// runnerErr sweeps a runner's failure text, which must exist.
func (s *neverExposedSweep) runnerErr(t *testing.T, location string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error; want the runner's failure text for a refusal", location)
		return
	}
	s.text(t, location, err.Error())
}

// process sweeps pid's argv and, when environ is set, its environment.
func (s *neverExposedSweep) process(t *testing.T, what string, pid int, environ bool) {
	t.Helper()
	argv, err := testkit.ProcessCmdline(pid)
	if err != nil {
		t.Errorf("read %s argv (pid %d): %v", what, pid, err)
		return
	}
	s.text(t, what+" argv", strings.Join(argv, "\x00"))
	if !environ {
		return
	}
	env, err := testkit.ProcessEnviron(pid)
	if err != nil {
		t.Errorf("read %s environment (pid %d): %v", what, pid, err)
		return
	}
	s.text(t, what+" environment", strings.Join(env, "\x00"))
}

// tree sweeps every regular file under root except the paths in skip
// (compared with os.SameFile). A file removed while the walk runs is
// skipped.
func (s *neverExposedSweep) tree(t *testing.T, what, root string, skip ...string) {
	t.Helper()
	var skipInfo []os.FileInfo
	for _, p := range skip {
		if fi, err := os.Stat(p); err == nil {
			skipInfo = append(skipInfo, fi)
		}
	}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		for _, sk := range skipInfo {
			if os.SameFile(fi, sk) {
				return nil
			}
		}
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		rel, _ := filepath.Rel(root, path)
		s.bytes(t, what+" file "+rel, data)
		return nil
	})
	if err != nil {
		t.Errorf("walk %s: %v", what, err)
	}
}

// columns sweeps every field of row (one typed log row; each field is
// one column) on its own.
func (s *neverExposedSweep) columns(t *testing.T, where string, row any) {
	t.Helper()
	v := reflect.ValueOf(row)
	for i := 0; i < v.NumField(); i++ {
		s.text(t, where+" column "+v.Type().Field(i).Name, fmt.Sprint(v.Field(i).Interface()))
	}
}

// logTables sweeps every column of every query_log, query_results and
// invocation_log row in stateDir and returns the row counts.
func (s *neverExposedSweep) logTables(t *testing.T, ctx context.Context, stateDir string) (queries, refused, results, invocations int) {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, row := range rows {
		s.columns(t, fmt.Sprintf("query_log row %d", row.ID), row)
		if row.Refused {
			refused++
		}
		res, err := testkit.ReadQueryResultsStateDir(ctx, stateDir, row.ID)
		if err != nil {
			t.Fatalf("read query_results of query_log row %d: %v", row.ID, err)
		}
		for i, r := range res {
			s.columns(t, fmt.Sprintf("query_results row %d of query_log row %d", i+1, row.ID), r)
		}
		results += len(res)
	}
	inv, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	for _, row := range inv {
		s.columns(t, fmt.Sprintf("invocation_log row %d", row.ID), row)
	}
	return len(rows), refused, results, len(inv)
}

// invocationRows counts stateDir's invocation_log rows.
func invocationRows(t *testing.T, ctx context.Context, stateDir string) int {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	return len(rows)
}

// positiveControl requires path to hold want: proof that the matcher
// sees the value where it legitimately is.
func positiveControl(t *testing.T, what, path string, want testkit.TestSecret) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", what, err)
	}
	if n := testkit.CountSecretMatches(data, want); n == 0 {
		t.Fatalf("positive control: %s holds no match for its own secret; the sweep would be vacuous", what)
	}
}

// neverExposedResultText is the text content of an MCP tool result.
func neverExposedResultText(res *sdk.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

// neverExposedCaller is one declaration a battery drives.
type neverExposedCaller struct {
	name     string
	caller   testkit.SurfaceCaller
	accepted bool
}

// neverExposedCallers declares every value of v: each through the named
// variable, and the wrong secret and the unknown ID also as literals
// (never an admin secret on argv). Only fileSecret, when admin is
// enabled, is accepted.
func neverExposedCallers(v neverExposedValues, fileSecret testkit.TestSecret, adminEnabled bool) []neverExposedCaller {
	named := []struct {
		name  string
		value testkit.TestSecret
	}{
		{"present file's secret", v.admin},
		{"insecure file's secret", v.insecure},
		{"rejected file's secret", v.rejected},
		{"wrong secret", v.wrong},
		{"unknown ID", v.unknown},
	}
	var out []neverExposedCaller
	for _, n := range named {
		out = append(out, neverExposedCaller{
			name:     n.name + " via named variable",
			caller:   testkit.CallerEnv(v.callerVar, n.value.Reveal()),
			accepted: adminEnabled && n.value.Reveal() == fileSecret.Reveal(),
		})
	}
	return append(out,
		neverExposedCaller{name: "wrong secret literal", caller: testkit.CallerLiteral(v.wrong.Reveal())},
		neverExposedCaller{name: "unknown ID literal", caller: testkit.CallerLiteral(v.unknown.Reveal())},
	)
}

// neverExposedBrowse is the browse request every battery reads: one
// corpus channel, one item per page, so an accepted read has a cursor.
func neverExposedBrowse() testkit.SurfaceRequest {
	return testkit.SurfaceRequest{
		Mode:   string(coretype.RetrievalModeBrowse),
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      ptr(1),
	}
}

// neverExposedLexical is a ranked fresh read (logged with its text).
func neverExposedLexical() testkit.SurfaceRequest {
	return testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: deploymentRefusalQueryText}
}

// checkCLIOutcome sweeps a CLI outcome and checks it was accepted or
// refused with "caller not recognized".
func checkCLIOutcome(t *testing.T, sw *neverExposedSweep, where string, out testkit.CLIOutcome, err error, accepted bool) {
	t.Helper()
	if err != nil {
		sw.text(t, where+" runner error", err.Error())
		t.Fatalf("%s: %v", where, err)
	}
	sw.text(t, where+" stdout", out.Stdout)
	sw.text(t, where+" stderr", out.Stderr)
	switch {
	case accepted && (out.ExitCode != 0 || out.Stdout == ""):
		t.Errorf("%s: exit %d, stdout %d bytes; want accepted (the stderr is swept, not shown)", where, out.ExitCode, len(out.Stdout))
	case !accepted && (out.ExitCode == 0 || !strings.Contains(out.Stderr, core.RefusalCallerNotRecognized)):
		t.Errorf("%s: exit %d; want refused with %q", where, out.ExitCode, core.RefusalCallerNotRecognized)
	}
}

// checkMCPResult sweeps an MCP result and checks it was accepted or
// refused with "caller not recognized".
func checkMCPResult(t *testing.T, sw *neverExposedSweep, where string, res *sdk.CallToolResult, err error, accepted bool) {
	t.Helper()
	if err != nil {
		sw.text(t, where+" runner error", err.Error())
		t.Fatalf("%s: %v", where, err)
	}
	sw.json(t, where+" result", res)
	text := neverExposedResultText(res)
	switch {
	case accepted && res.IsError:
		t.Errorf("%s: tool error; want accepted", where)
	case !accepted && (!res.IsError || !strings.Contains(text, core.RefusalCallerNotRecognized)):
		t.Errorf("%s: is_error %v; want refused with %q", where, res.IsError, core.RefusalCallerNotRecognized)
	}
}

// neverExposedDeployment is one serve under one secrets file.
type neverExposedDeployment struct {
	srv          *testkit.ServeHarness
	fileSecret   testkit.TestSecret
	adminEnabled bool
	adminState   string
	target       testkit.RefusalAnnotate
}

// driveBattery runs every operation of the file comment's battery
// against d on both surfaces and sweeps every output as it comes back.
func driveBattery(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, d neverExposedDeployment) {
	t.Helper()
	srv := d.srv
	callers := neverExposedCallers(v, d.fileSecret, d.adminEnabled)

	for _, c := range callers {
		t.Run("reads and annotate/"+c.name, func(t *testing.T) {
			for _, op := range []struct {
				name string
				req  testkit.SurfaceRequest
			}{{"browse", neverExposedBrowse()}, {"lexical", neverExposedLexical()}} {
				req := op.req
				req.Caller = c.caller
				out, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
				checkCLIOutcome(t, sw, "CLI "+op.name, out, err, c.accepted)
				res, err := testkit.RunMCPQueryResult(ctx, srv, req)
				checkMCPResult(t, sw, "MCP "+op.name, res, err, c.accepted)

				if op.name == "browse" && c.accepted {
					driveContinuations(t, ctx, sw, v, srv, out, c.caller)
				}
			}
			out, err := testkit.RunCLIAnnotateOutcome(ctx, srv, d.target, c.caller)
			checkCLIOutcome(t, sw, "CLI annotate", out, err, c.accepted)
			res, err := testkit.RunMCPAnnotateResult(ctx, srv, d.target, c.caller)
			checkMCPResult(t, sw, "MCP annotate", res, err, c.accepted)

			if !c.accepted {
				// The runners' own failure texts quote the refusal.
				req := neverExposedLexical()
				req.Caller = c.caller
				_, err := testkit.RunCLI(ctx, srv, req)
				sw.runnerErr(t, "RunCLI failure text", err)
				_, err = testkit.RunMCP(ctx, srv, req)
				sw.runnerErr(t, "RunMCP failure text", err)
			}

			// A validation rejection with the caller declared writes an
			// invocation_log row (or is refused at the gate first).
			bad := neverExposedLexical()
			bad.K = ptr(0)
			bad.Caller = c.caller
			out, err = testkit.RunCLIQueryOutcome(ctx, srv, bad)
			if err != nil {
				t.Fatalf("CLI k=0: %v", err)
			}
			sw.text(t, "CLI k=0 stdout", out.Stdout)
			sw.text(t, "CLI k=0 stderr", out.Stderr)
			if out.ExitCode == 0 {
				t.Errorf("CLI k=0 exited 0; want a rejection")
			}
			res, err = testkit.RunMCPQueryResult(ctx, srv, bad)
			if err != nil {
				t.Fatalf("MCP k=0: %v", err)
			}
			sw.json(t, "MCP k=0 result", res)
		})
	}

	t.Run("one session, header changes between calls", func(t *testing.T) {
		admin := testkit.CallerEnv(v.callerVar, d.fileSecret.Reveal())
		session, err := testkit.DialMCPHTTPCaller(ctx, srv.MCPURL, admin)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = session.Close() }()
		for _, step := range []struct {
			name     string
			caller   testkit.SurfaceCaller
			accepted bool
		}{
			{"file secret", admin, d.adminEnabled},
			{"unknown ID", testkit.CallerLiteral(v.unknown.Reveal()), false},
			{"wrong secret", testkit.CallerEnv(v.callerVar, v.wrong.Reveal()), false},
		} {
			session.SetCaller(step.caller)
			res, err := session.CallQuery(ctx, neverExposedLexical())
			checkMCPResult(t, sw, "session call, "+step.name, res, err, step.accepted)
		}
		session.SetCaller(testkit.SurfaceCaller{})
		res, err := session.CallQuery(ctx, neverExposedLexical())
		if err != nil {
			t.Fatalf("session call, header cleared: %v", err)
		}
		sw.json(t, "session call, header cleared", res)
	})

	t.Run("flag rejections with run-time values", func(t *testing.T) {
		// The declaration flags themselves are the subject here, and no
		// runner can carry two declarations or declare on serve, so the
		// argv is built by hand. The secret is only ever in the named
		// variable; the literal is the unknown ID. The free port is
		// never bound: serve refuses before it starts.
		port, err := testkit.PickFreePort()
		if err != nil {
			t.Fatalf("pick port: %v", err)
		}
		// An unknown command fails before --state-dir is parsed, so its
		// invocation_log row resolves the state directory from the
		// environment: pin it to this deployment's, never the default.
		env := append(append([]string(nil), srv.Env...),
			config.StateDirEnvVar+"="+srv.StateDir,
			v.callerVar+"="+d.fileSecret.Reveal())
		rejections := []struct {
			name string
			args []string
		}{
			{"both flags", []string{"--principal", v.unknown.Reveal(), "--principal-env", v.callerVar, "query", "--json", deploymentRefusalQueryText}},
			{"serve --principal", []string{"serve", "--principal", v.unknown.Reveal(), "--mcp-port", strconv.Itoa(port)}},
			{"serve --principal-env", []string{"serve", "--principal-env", v.callerVar, "--mcp-port", strconv.Itoa(port)}},
			// Parse rejections (cobra's error and usage output) with a
			// declared literal.
			{"unknown command", []string{"--principal", v.unknown.Reveal(), "never-exposed-no-such-command"}},
			{"unknown flag", []string{"query", "--principal=" + v.unknown.Reveal(), "--never-exposed-no-such-flag"}},
			{"bad flag value", []string{"--principal-env", v.callerVar, "query", "--k", "not-a-number"}},
		}
		before := invocationRows(t, ctx, srv.StateDir)
		for _, rc := range rejections {
			rctx, cancel := context.WithTimeout(ctx, neverExposedRejectionTimeout)
			code, out, err := testkit.SpawnStandaloneCLI(rctx, srv.StateDir, env, rc.args...)
			cancel()
			if err != nil {
				t.Fatalf("%s: %v", rc.name, err)
			}
			sw.bytes(t, rc.name+" output", out)
			if code == 0 {
				t.Errorf("%s exited 0; want a rejection", rc.name)
			}
		}
		// Each rejection wrote its row here (so the table sweep sees it),
		// not into a state directory resolved elsewhere.
		if got := invocationRows(t, ctx, srv.StateDir) - before; got != len(rejections) {
			t.Errorf("the flag rejections wrote %d invocation_log rows in the state directory; want %d", got, len(rejections))
		}
	})

	t.Run("status on both surfaces", func(t *testing.T) {
		// Each surface on its own: the connector instance's health may
		// change between the two reads, so no field-by-field comparison.
		cliStatus, err := testkit.RunCLIStatus(ctx, srv)
		if err != nil {
			t.Fatalf("CLI status: %v", err)
		}
		assertAdminSecretState(t, testkit.StatusSurfaceCLI, cliStatus, d.adminState)
		mcpStatus, err := testkit.RunMCPStatus(ctx, srv)
		if err != nil {
			t.Fatalf("MCP status: %v", err)
		}
		assertAdminSecretState(t, testkit.StatusSurfaceMCP, mcpStatus, d.adminState)
		for _, c := range []neverExposedCaller{
			{name: "no declaration"},
			{name: "file secret via named variable", caller: testkit.CallerEnv(v.callerVar, d.fileSecret.Reveal())},
			{name: "unknown ID literal", caller: testkit.CallerLiteral(v.unknown.Reveal())},
		} {
			for _, asJSON := range []bool{true, false} {
				out, err := testkit.RunCLIStatusOutputCaller(ctx, srv, asJSON, c.caller)
				if err != nil {
					sw.text(t, "CLI status runner error", err.Error())
					t.Fatalf("CLI status (%s, json %v): %v", c.name, asJSON, err)
				}
				sw.bytes(t, fmt.Sprintf("CLI status (%s, json %v)", c.name, asJSON), out)
			}
			text, err := testkit.RunMCPStatusTextCaller(ctx, srv, c.caller)
			if err != nil {
				sw.text(t, "MCP status runner error", err.Error())
				t.Fatalf("MCP status (%s): %v", c.name, err)
			}
			sw.text(t, "MCP status ("+c.name+")", text)
		}
		for _, args := range [][]string{{"status"}, {"status", "--json"}} {
			code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, args...)
			if err != nil || code != 0 {
				t.Fatalf("recall %s: exit %d, err %v", strings.Join(args, " "), code, err)
			}
			sw.bytes(t, "CLI "+strings.Join(args, " ")+" stdout and stderr", out)
		}
	})
}

// driveContinuations continues an accepted browse page with the same
// caller (accepted) and with the unknown ID (refused).
func driveContinuations(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, srv *testkit.ServeHarness, first testkit.CLIOutcome, caller testkit.SurfaceCaller) {
	t.Helper()
	var page core.Page
	if err := json.Unmarshal([]byte(first.Stdout), &page); err != nil {
		t.Fatalf("decode accepted browse page: %v", err)
	}
	if len(page.Results) == 0 || page.NextCursor == nil || *page.NextCursor == "" {
		t.Fatalf("accepted browse page: %d results, cursor %v; want results and a cursor", len(page.Results), page.NextCursor != nil)
	}
	for _, c := range []neverExposedCaller{
		{name: "continuation, same caller", caller: caller, accepted: true},
		{name: "continuation, unknown ID", caller: testkit.CallerLiteral(v.unknown.Reveal())},
	} {
		req := testkit.SurfaceRequest{Cursor: *page.NextCursor, Caller: c.caller}
		out, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
		checkCLIOutcome(t, sw, "CLI "+c.name, out, err, c.accepted)
		res, err := testkit.RunMCPQueryResult(ctx, srv, req)
		checkMCPResult(t, sw, "MCP "+c.name, res, err, c.accepted)
	}
}

// driveBridge declares through the stdio bridge: the present secret via
// its named variable (accepted) and the unknown ID as a literal
// (refused), each against the serve and against a port nothing listens
// on, where the bridge fails its upstream dial and reports it on stderr.
// Every bridge's stderr is swept, and the reachable bridges' tool
// results. The named-variable bridge's argv must not hold the secret;
// the literal bridge's argv holds the unknown ID by design, and every
// bridge's environment holds the variable by design, so neither is
// swept.
func driveBridge(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, srv *testkit.ServeHarness) {
	t.Helper()
	args := map[string]any{
		"text":   deploymentRefusalQueryText,
		"mode":   string(coretype.RetrievalModeLexical),
		"intent": testkit.DefaultMCPIntent,
	}
	bridges := []struct {
		name     string
		decl     bridgeDeclaration
		accepted bool
		argv     bool
	}{
		{"named variable", declareNamedVar(v.admin.Reveal()), true, true},
		{"unknown ID literal", declareLiteral(v.unknown.Reveal()), false, false},
	}
	for _, b := range bridges {
		stderr := &safeBuffer{}
		bridge := spawnBridgeCapturingStderr(t, srv.StateDir, srv.MCPPort, b.decl, stderr)
		if b.argv {
			sw.process(t, "bridge ("+b.name+")", bridge.Cmd.Process.Pid, false)
		}
		res, err := bridge.Session.CallTool(ctx, &sdk.CallToolParams{Name: testkit.MCPQueryToolName, Arguments: args})
		checkMCPResult(t, sw, "bridge query ("+b.name+")", res, err, b.accepted)
		res, err = bridge.Session.CallTool(ctx, &sdk.CallToolParams{Name: toolStatus, Arguments: map[string]any{}})
		if err != nil {
			t.Fatalf("bridge status (%s): %v", b.name, err)
		}
		sw.json(t, "bridge status ("+b.name+")", res)
		// Close waits for the bridge to exit, so its stderr is complete.
		_ = bridge.Session.Close()
		if stderr.String() == "" {
			t.Errorf("bridge (%s) wrote no stderr; want its attach line, so the stderr sweep is not vacuous", b.name)
		}
		sw.text(t, "bridge stderr ("+b.name+")", stderr.String())
	}
	for _, b := range bridges {
		stdout, stderr := runUnreachableBridge(t, srv.StateDir, b.decl)
		sw.text(t, "unreachable bridge stdout ("+b.name+")", stdout)
		sw.text(t, "unreachable bridge stderr ("+b.name+")", stderr)
	}
}

// runUnreachableBridge runs the bridge with decl against a free port
// nothing listens on, owning its Wait (no SDK), and returns its stdout
// and stderr. It requires the dial-failure outcome: a non-zero exit, an
// empty stdout and the unreachable-surface error on stderr.
func runUnreachableBridge(t *testing.T, stateDir string, decl bridgeDeclaration) (stdout, stderr string) {
	t.Helper()
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}
	port, err := testkit.PickFreePort()
	if err != nil {
		t.Fatalf("testkit.PickFreePort: %v", err)
	}
	var out, errOut bytes.Buffer
	cmd := exec.Command(bin, decl.command(stateDir, port)...)
	cmd.Env = decl.env(serveEnv())
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Start(); err != nil {
		t.Fatalf("start unreachable bridge: %v", err)
	}
	waitErr := ownedWait(t, cmd, unreachableExitDeadline)
	switch {
	case bridgeExitCode(waitErr) == 0:
		t.Errorf("unreachable bridge exited 0; want the dial failure")
	case !strings.Contains(errOut.String(), neverExposedUnreachableText):
		t.Errorf("unreachable bridge stderr (%d bytes) lacks %q; the stderr is swept, not shown", errOut.Len(), neverExposedUnreachableText)
	}
	return out.String(), errOut.String()
}

// sweepDeployment sweeps what one serve left: its output, its argv and
// environment (it must still run), every file under its state directory
// and every log-table column; it returns the table counts.
func sweepDeployment(t *testing.T, ctx context.Context, sw *neverExposedSweep, what string, d neverExposedDeployment) (queries, refused, results, invocations int) {
	t.Helper()
	positiveControl(t, what+" secrets file", d.srv.Secrets.Path, d.fileSecret)
	sw.process(t, what+" serve", d.srv.Cmd.Process.Pid, true)
	sw.text(t, what+" serve output", d.srv.Output.String())
	sw.tree(t, what+" state directory", d.srv.StateDir)
	return sw.logTables(t, ctx, d.srv.StateDir)
}

// startNeverExposedServe starts a connector-deployment serve on stateDir
// with the query log on and the secrets file fixture describes.
func startNeverExposedServe(t *testing.T, env []string, stateDir string, fixture testkit.SecretsFixture) *testkit.ServeHarness {
	t.Helper()
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Secrets:    &fixture,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return srv
}

// TestSecretsNeverExposed_ServeAndSurfaces is the serve and surface
// sweep of the file comment.
func TestSecretsNeverExposed_ServeAndSurfaces(t *testing.T) {
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	ctx, cancel := context.WithTimeout(context.Background(), neverExposedTimeout)
	defer cancel()
	v := newNeverExposedValues(t)
	sw := &neverExposedSweep{values: v.all()}

	t.Run("present", func(t *testing.T) {
		h := testkit.Load(t)
		item := h.Item(testkit.ItemInfraOncallBoot)
		if err := h.Close(); err != nil {
			t.Fatalf("testkit.Handle.Close: %v", err)
		}
		srv := startNeverExposedServe(t, env, h.StateDir, testkit.SecretsFixture{AdminSecret: v.admin})
		d := neverExposedDeployment{
			srv: srv, fileSecret: v.admin, adminEnabled: true,
			adminState: testkit.StatusAdminSecretPresent,
			target:     testkit.RefusalAnnotate{ItemID: item.ID},
		}
		driveBattery(t, ctx, sw, v, d)
		t.Run("stdio bridge", func(t *testing.T) { driveBridge(t, ctx, sw, v, srv) })

		t.Run("file chmodded 0644", func(t *testing.T) {
			if err := os.Chmod(srv.Secrets.Path, chmodRejectedMode); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			st, err := testkit.RunCLIStatus(ctx, srv)
			if err != nil {
				t.Fatalf("CLI status: %v", err)
			}
			assertAdminSecretState(t, testkit.StatusSurfaceCLI, st, testkit.StatusAdminSecretRejected)
			code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, "status")
			if err != nil || code != 0 {
				t.Fatalf("recall status: exit %d, err %v", code, err)
			}
			sw.bytes(t, "CLI status table and stderr, file rejected", out)
			admin := testkit.CallerEnv(v.callerVar, v.admin.Reveal())
			req := neverExposedLexical()
			req.Caller = admin
			cli, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
			checkCLIOutcome(t, sw, "CLI read, file rejected", cli, err, false)
			// Serve read the file once at start; MCP admin still works.
			res, err := testkit.RunMCPQueryResult(ctx, srv, req)
			checkMCPResult(t, sw, "MCP read, file rejected after start", res, err, true)
		})

		t.Run("CLI under rejected files", func(t *testing.T) {
			for _, variant := range []testkit.SecretsVariant{
				testkit.SecretsGroupBits, testkit.SecretsOtherBits, testkit.SecretsSymlink,
				testkit.SecretsParseFailure, testkit.SecretsDuplicateKey,
			} {
				t.Run(variant.String(), func(t *testing.T) {
					w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: variant, AdminSecret: v.rejected})
					positiveControl(t, variant.String()+" secrets file", w.Path, v.rejected)
					cliEnv := append(append([]string(nil), env...), w.Env...)
					cli, err := testkit.NewCLIOnlyHarness(srv.StateDir, cliEnv)
					if err != nil {
						t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
					}
					st, err := testkit.RunCLIStatus(ctx, cli)
					if err != nil {
						t.Fatalf("CLI status: %v", err)
					}
					assertAdminSecretState(t, testkit.StatusSurfaceCLI, st, testkit.StatusAdminSecretRejected)
					for _, args := range [][]string{{"status"}, {"status", "--json"}} {
						code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, cliEnv, args...)
						if err != nil || code != 0 {
							t.Fatalf("recall %s: exit %d, err %v", strings.Join(args, " "), code, err)
						}
						sw.bytes(t, "CLI "+strings.Join(args, " ")+" stdout and stderr", out)
					}
					req := neverExposedLexical()
					req.Caller = testkit.CallerEnv(v.callerVar, v.rejected.Reveal())
					out, err := testkit.RunCLIQueryOutcome(ctx, cli, req)
					checkCLIOutcome(t, sw, "CLI read declaring the rejected file's secret", out, err, false)
					out, err = testkit.RunCLIAnnotateOutcome(ctx, cli, d.target, req.Caller)
					checkCLIOutcome(t, sw, "CLI annotate declaring the rejected file's secret", out, err, false)
				})
			}
		})

		q, r, res, inv := sweepDeployment(t, ctx, sw, "present", d)
		if q == 0 || r == 0 || res == 0 || inv == 0 {
			t.Errorf("present: query_log %d rows (%d refused), query_results %d, invocation_log %d; want each non-zero so the table sweep is not vacuous", q, r, res, inv)
		}
		t.Logf("present: swept query_log %d rows (%d refused), query_results %d rows, invocation_log %d rows", q, r, res, inv)
	})

	for _, sc := range []struct {
		name    string
		fixture testkit.SecretsFixture
		secret  testkit.TestSecret
		state   string
	}{
		{"insecure", testkit.SecretsFixture{AdminSecret: v.insecure}, v.insecure, testkit.StatusAdminSecretInsecure},
		{"rejected duplicate key", testkit.SecretsFixture{Variant: testkit.SecretsDuplicateKey, AdminSecret: v.rejected}, v.rejected, testkit.StatusAdminSecretRejected},
	} {
		t.Run(sc.name, func(t *testing.T) {
			srv := startNeverExposedServe(t, env, t.TempDir(), sc.fixture)
			d := neverExposedDeployment{
				srv: srv, fileSecret: sc.secret, adminState: sc.state,
				target: testkit.RefusalAnnotate{ItemID: neverExposedItemID},
			}
			driveBattery(t, ctx, sw, v, d)
			q, r, _, inv := sweepDeployment(t, ctx, sw, sc.name, d)
			if r == 0 || inv == 0 {
				t.Errorf("%s: %d refused query_log rows, %d invocation_log rows; want both non-zero", sc.name, r, inv)
			}
			t.Logf("%s: swept query_log %d rows (%d refused), invocation_log %d rows", sc.name, q, r, inv)
		})
	}
	t.Logf("swept %d locations for %d run-time values; no value found in any", sw.locations, len(sw.values))
}

// neverExposedSupervisor is a started supervisor: its PID, its output
// so far, and stop (nil when the harness alone reaps it).
type neverExposedSupervisor struct {
	pid    int
	output func() string
	stop   func()
}

// TestSecretsNeverExposed_Supervisor is the supervisor sweep of the file
// comment. Every process is a testkit hook binary or a supervisorfake
// fake in test-owned directories.
func TestSecretsNeverExposed_Supervisor(t *testing.T) {
	v := newNeverExposedValues(t)
	operatorVar := v.callerVar + "=" + v.admin.Reveal()

	cases := []struct {
		name  string
		opts  []testkit.SupervisorHarnessOption
		start func(t *testing.T, h *testkit.SupervisorHarness, sw *neverExposedSweep) neverExposedSupervisor
		// supervisorEnv: the supervisor's environment is swept too (the
		// variable must not reach it); false where the test put it there.
		supervisorEnv bool
	}{
		{
			name: "start command",
			start: func(t *testing.T, h *testkit.SupervisorHarness, sw *neverExposedSweep) neverExposedSupervisor {
				k := testkit.NewRespawnLoopKit(h)
				res := k.RunStartCommand(operatorVar)
				sw.text(t, "start command stdout", res.Stdout)
				sw.text(t, "start command stderr", res.Stderr)
				if res.ExitCode != 0 || res.Loop == nil {
					t.Fatalf("start command exited %d, loop started %v", res.ExitCode, res.Loop != nil)
				}
				k.WaitStarted(res.Loop, neverExposedSupervisorBound)
				sw.process(t, "respawn loop", res.Loop.PID, true)
				return neverExposedSupervisor{pid: k.WaitSupervisorLaunch(0, neverExposedSupervisorBound), output: k.Log}
			},
			supervisorEnv: true,
		},
		{
			name: "direct, variable in its environment",
			opts: []testkit.SupervisorHarnessOption{testkit.WithSupervisorHarnessEnv(operatorVar)},
			start: func(t *testing.T, h *testkit.SupervisorHarness, _ *neverExposedSweep) neverExposedSupervisor {
				p := h.StartSupervisor()
				return neverExposedSupervisor{
					pid:    p.PID,
					output: func() string { return p.Stdout() + p.Stderr() },
					stop: func() {
						if err := p.Signal(syscall.SIGTERM); err != nil {
							t.Fatalf("SIGTERM supervisor: %v", err)
						}
						p.Wait(t, neverExposedSupervisorBound)
					},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.NewSupervisorHarness(t, tc.opts...)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{AdminSecret: v.admin, ConfigHome: h.Config.ConfigHome})
			if got, ok := h.LookupEnv(config.ConfigHomeEnvVar); !ok || got != w.ConfigHome {
				t.Fatalf("the harness's %s is not the secrets file's config home", config.ConfigHomeEnvVar)
			}
			positiveControl(t, "supervisor secrets file", w.Path, v.admin)
			sw := &neverExposedSweep{values: v.all()}

			sup := tc.start(t, h, sw)
			st := h.WaitAllRunning(neverExposedSupervisorBound)
			sw.process(t, "supervisor", sup.pid, tc.supervisorEnv)
			for _, child := range supervise.SupervisedChildren() {
				pid := st.Children[child].PID
				rec := h.FakeRecordOf(child, pid)
				sw.text(t, child+" recorded argv", strings.Join(rec.Args, "\x00"))
				sw.text(t, child+" recorded environment", strings.Join(rec.Env, "\x00"))
				sw.process(t, child+" (live)", pid, true)
			}
			// Stop the test's own supervisor so its shutdown output is
			// swept too; the harness and the kit reap everything else.
			if sup.stop != nil {
				sup.stop()
			}
			sw.text(t, "supervisor output", sup.output())
			sw.text(t, "supervisor log", h.SupervisorLog())
			for _, child := range supervise.SupervisedChildren() {
				sw.text(t, child+" log", h.ChildLog(child))
			}
			sw.tree(t, "harness root", h.Root, w.Path)
			sw.tree(t, "config fixture root", h.ConfigRoot, w.Path)
			t.Logf("swept %d supervisor locations; no value found in any", sw.locations)
		})
	}
}
