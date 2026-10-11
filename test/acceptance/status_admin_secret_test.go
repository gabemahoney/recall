package acceptance

// Status shows the admin secret's state on both surfaces (Epic 12 AC 5;
// SR-15.1, SR-11.2, SR-14.2, SR-18.3), over a real serve in a connector
// deployment (one JSONL instance, Epic 10's connector fixture) against
// fake sidecars only, with the secrets file written by testkit through
// ServeOptions.Secrets.
//
// Covered here, one serve per scenario:
//
//   - absent (no secrets file), rejected (the file has group bits, or
//     other bits), insecure (a generated short admin secret) and present
//     (a generated strong one): CLI `recall status --json` and MCP
//     recall_status agree field for field and both show the expected
//     admin_secret state (with the testkit admin_secret key set, and the
//     undeclared caller's block reading missing with no conversation
//     row, and no Topic block or line); the CLI table shows
//     "admin secret: <state>";
//   - for rejected and insecure, serve's output carries its fixed
//     message once ("recall serve: <message>": the file's path and
//     problem, or the insecure text) and the CLI's stderr carries it
//     once ("recall: <message>"); absent and present print neither;
//   - after chmod 0644 on a present file, the CLI (which reads the file
//     per invocation) shows rejected with the fixed message, while
//     recall_status keeps the state serve read once at start;
//   - no status output (CLI JSON, CLI table and stderr, MCP text) and no
//     serve output holds the generated secret.
//
// Not covered here: the load checks and the strength rule case by case
// (internal/config), the status rendering and key sets
// (cmd/recall/status_test.go), which commands read the file and
// open-mode byte identity (cmd/recall's secrets-readers test), and
// config-error states: serve refuses to start under one, so only the
// CLI reports the admin secret there (cmd/recall's secrets-readers
// test).

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// adminSecretStatusTimeout bounds the whole test: one serve per
	// scenario, each waiting for its instance's first cycle.
	adminSecretStatusTimeout = 4 * time.Minute

	// cliMessagePrefix and serveMessagePrefix lead the fixed message
	// line on the CLI's and serve's stderr.
	cliMessagePrefix   = "recall: "
	serveMessagePrefix = "recall serve: "

	// chmodRejectedMode is the AC 5 permission change: 0644 adds group
	// and other read bits.
	chmodRejectedMode = 0o644
)

// adminSecretStatusCase is one scenario: the secrets file serve starts
// with, the state both surfaces must show and, for rejected, the load
// problem the fixed message names.
type adminSecretStatusCase struct {
	name    string
	fixture testkit.SecretsFixture
	want    string
	problem config.SecretsFileProblem
}

// TestStatusAdminSecret_EachStateOnBothSurfaces runs one serve per
// admin-secret state and checks both surfaces, the table, the fixed
// messages and the absence of the secret; the present scenario then
// chmods its file to 0644.
func TestStatusAdminSecret_EachStateOnBothSurfaces(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), adminSecretStatusTimeout)
	defer cancel()
	source := testkit.WriteJSONLSource(t, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))

	cases := []adminSecretStatusCase{
		{name: "absent", fixture: testkit.SecretsFixture{Variant: testkit.SecretsAbsent}, want: testkit.StatusAdminSecretAbsent},
		{
			name:    "rejected_group_bits",
			fixture: testkit.SecretsFixture{Variant: testkit.SecretsGroupBits},
			want:    testkit.StatusAdminSecretRejected,
			problem: config.SecretsFileGroupOrOtherAccess,
		},
		{
			name:    "rejected_other_bits",
			fixture: testkit.SecretsFixture{Variant: testkit.SecretsOtherBits},
			want:    testkit.StatusAdminSecretRejected,
			problem: config.SecretsFileGroupOrOtherAccess,
		},
		{
			name:    "insecure_short_secret",
			fixture: testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretShort)},
			want:    testkit.StatusAdminSecretInsecure,
		},
		{name: "present", fixture: testkit.SecretsFixture{}, want: testkit.StatusAdminSecretPresent},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := testkit.StartServe(t, testkit.ServeOptions{
				StateDir:   t.TempDir(),
				Env:        env,
				Connectors: ptr(testkit.ConnectorsSingle(source)),
				Visibility: ptr(testkit.VisibilityEmpty()),
				Secrets:    &tc.fixture,
			})
			if err != nil {
				t.Fatalf("testkit.StartServe: %v", err)
			}
			w := srv.Secrets
			// Quiescent from here: at the default cycle_interval the next
			// cycle is minutes away, so both surfaces read the same health.
			waitConnectorStates(t, ctx, srv, map[string]string{testkit.ConnectorsInstanceWork: testkit.ConnectorStateOK})

			msg := adminSecretMessage(tc, w)
			assertAdminSecretStatus(t, ctx, srv, tc.want, msg)
			assertMessageLines(t, "serve output", srv.Output.String(), serveMessagePrefix, msg, w)
			testkit.AssertNoSecrets(t, "serve output", []byte(srv.Output.String()), w.AdminSecret)

			if tc.want != testkit.StatusAdminSecretPresent {
				return
			}
			t.Run("chmod_0644_cli_shows_rejected", func(t *testing.T) {
				if err := os.Chmod(w.Path, chmodRejectedMode); err != nil {
					t.Fatalf("chmod %o: %v", chmodRejectedMode, err)
				}
				rejected := (&config.SecretsFileError{Path: w.Path, Problem: config.SecretsFileGroupOrOtherAccess}).Error()
				cli, err := testkit.RunCLIStatus(ctx, srv)
				if err != nil {
					t.Fatalf("recall status --json: %v", err)
				}
				assertAdminSecretState(t, testkit.StatusSurfaceCLI, cli, testkit.StatusAdminSecretRejected)
				assertCLITable(t, ctx, srv, testkit.StatusAdminSecretRejected, rejected)
				// Serve read the file once at start; its state stays.
				mcp, err := testkit.RunMCPStatus(ctx, srv)
				if err != nil {
					t.Fatalf("recall_status: %v", err)
				}
				assertAdminSecretState(t, testkit.StatusSurfaceMCP, mcp, testkit.StatusAdminSecretPresent)
				t.Logf("after chmod %o: cli %s, mcp %s (serve read the file at start)",
					chmodRejectedMode, adminSecretStateOf(cli), adminSecretStateOf(mcp))
			})
		})
	}
}

// adminSecretMessage is the fixed message the scenario's file must
// produce: the load error's text for rejected, the insecure text for
// insecure, and "" for absent and present.
func adminSecretMessage(tc adminSecretStatusCase, w *testkit.WrittenSecrets) string {
	switch tc.want {
	case testkit.StatusAdminSecretRejected:
		return (&config.SecretsFileError{Path: w.Path, Problem: tc.problem}).Error()
	case testkit.StatusAdminSecretInsecure:
		return config.AdminSecretInsecureMessage
	default:
		return ""
	}
}

// assertAdminSecretStatus reads status on both surfaces (field-equal
// through testkit.Status), checks each shows want, checks the CLI table
// and stderr, and checks no raw output holds the secret.
func assertAdminSecretStatus(t *testing.T, ctx context.Context, srv *testkit.ServeHarness, want, msg string) {
	t.Helper()
	statuses, err := testkit.Status(ctx, srv)
	if err != nil {
		t.Fatalf("cross-surface status: %v", err)
	}
	for surface, st := range statuses {
		if st.Mode.String() != testkit.StatusModeEnforced {
			t.Errorf("%s: mode = %q; want %q", surface, st.Mode, testkit.StatusModeEnforced)
		}
		assertAdminSecretState(t, surface, st, want)
		// Undeclared, in every admin-secret state: the caller block reads
		// missing and no conversation row is shown (SR-14.2).
		if st.Caller == nil || st.Caller.State.String() != testkit.StatusCallerMissing || len(st.Conversations) != 0 {
			t.Errorf("%s: %s %+v with %d rows; want state %q and no row", surface, testkit.StatusFieldCaller, st.Caller, len(st.Conversations), testkit.StatusCallerMissing)
		}
		// Nor does an undeclared caller get a Topic block, whatever the
		// admin secret's state (SR-12).
		if st.Topics != nil {
			t.Errorf("%s: %s %+v; want none for an undeclared caller", surface, testkit.StatusFieldTopics, st.Topics)
		}
	}
	t.Logf("cli and mcp agree: admin_secret %s", adminSecretStateOf(statuses[testkit.StatusSurfaceCLI]))

	cliJSON, err := testkit.RunCLIStatusOutput(ctx, srv, true)
	if err != nil {
		t.Fatalf("recall status --json: %v", err)
	}
	testkit.AssertNoSecrets(t, "CLI status --json", cliJSON, srv.Secrets.AdminSecret)
	assertJSONKeys(t, "CLI status --json", cliJSON, "", testkit.StatusKeysWith(testkit.StatusTopLevelKeysEveryCaller, testkit.StatusFieldConnectors))
	assertJSONKeys(t, "CLI status --json", cliJSON, testkit.StatusFieldAdminSecret, testkit.AdminSecretKeys)
	mcpText, err := testkit.RunMCPStatusText(ctx, srv)
	if err != nil {
		t.Fatalf("recall_status: %v", err)
	}
	testkit.AssertNoSecrets(t, "MCP recall_status", []byte(mcpText), srv.Secrets.AdminSecret)
	assertCLITable(t, ctx, srv, want, msg)
}

// assertCLITable runs `recall status` (table) and checks its combined
// stdout and stderr: the "admin secret: <want>" line, the fixed message
// line when msg is set and no message otherwise, and no secret.
func assertCLITable(t *testing.T, ctx context.Context, srv *testkit.ServeHarness, want, msg string) {
	t.Helper()
	code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, "status")
	if err != nil || code != 0 {
		t.Fatalf("recall status: exit %d, err %v\n%s", code, err, out)
	}
	testkit.AssertNoSecrets(t, "CLI status table and stderr", out, srv.Secrets.AdminSecret)
	line := testkit.StatusTableAdminSecretPrefix + want
	if n := countLines(string(out), line); n != 1 {
		t.Errorf("CLI table has %d %q line(s); want 1:\n%s", n, line, out)
	}
	assertMessageLines(t, "CLI stderr", string(out), cliMessagePrefix, msg, srv.Secrets)
	if strings.Contains(string(out), testkit.StatusTableTopicsPrefix) {
		t.Errorf("CLI table for an undeclared caller carries a topics line:\n%s", out)
	}
	t.Logf("cli table: %q", line)
}

// assertMessageLines checks output carries prefix+msg as exactly one
// line when msg is set, and neither fixed message for w's file when it
// is not.
func assertMessageLines(t *testing.T, where, output, prefix, msg string, w *testkit.WrittenSecrets) {
	t.Helper()
	if msg != "" {
		if n := countLines(output, prefix+msg); n != 1 {
			t.Errorf("%s has %d %q line(s); want 1:\n%s", where, n, prefix+msg, output)
		} else {
			t.Logf("%s: %q", where, prefix+msg)
		}
		return
	}
	// A rejected message names the file's path, quoted.
	for _, forbidden := range []string{strconv.Quote(w.Path), config.AdminSecretInsecureMessage} {
		if strings.Contains(output, forbidden) {
			t.Errorf("%s carries %q; want no admin-secret message:\n%s", where, forbidden, output)
		}
	}
}

// assertAdminSecretState fails unless st carries the admin-secret block
// with state want.
func assertAdminSecretState(t *testing.T, surface string, st availability.Status, want string) {
	t.Helper()
	if got := adminSecretStateOf(st); got != want {
		t.Errorf("%s: %s.%s = %s; want %q", surface, testkit.StatusFieldAdminSecret, testkit.AdminSecretFieldState, got, want)
	}
}

// adminSecretStateOf returns st's admin-secret state, or "<no block>".
func adminSecretStateOf(st availability.Status) string {
	if st.AdminSecret == nil {
		return "<no block>"
	}
	return st.AdminSecret.State.String()
}

// countLines counts the lines of output equal to line.
func countLines(output, line string) int {
	n := 0
	for _, l := range strings.Split(output, "\n") {
		if l == line {
			n++
		}
	}
	return n
}
