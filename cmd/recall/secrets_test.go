package main

// Tests: `recall secrets check-exposure` (secrets.go), the operator's
// count-only secrets-exposure check, end to end through Execute in
// process.
//
// Hermetic by construction: every run is under isolate (its pins of HOME,
// XDG_CONFIG_HOME, XDG_STATE_HOME, XDG_DATA_HOME and an empty
// RECALL_SECRETS_FILE), with RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT
// on TestMain's testkit.ClosedSidecarEndpoint pin, so the in-process CLI
// status never reaches a live sidecar. Every secrets file is written by
// testkit (WriteSecretsFile, or StartServe's ServeOptions.Secrets) into a
// test-owned config home and selected with WrittenSecrets.Setenv; every
// supervisor.yaml is a testkit fixture whose serve.mcp_port is a test
// serve's port or a closed one; the control directory is a test-owned
// XDG_STATE_HOME. Every secret is generated at run time and reaches a
// declaration only through its environment or the MCP request body of a
// test serve. The pasted-key/alias regression intentionally submits a
// secret as Topic input through the CLI. Every run's stdout and stderr are
// checked with testkit.AssertNoSecrets, and a report is shown in a
// failure message only when it holds no secret.
//
// Covered here:
//   - the report: exactly 23 lines, one per documented location in the
//     documented order, "<location>: <count>" or "<location>: not
//     searched (<reason>)", nothing else on stdout and nothing on stderr;
//     exit 0 only when every location was searched with a count of 0;
//   - a secrets file that is absent (default location and override),
//     rejected (each testkit variant, and a file inside the state
//     directory), holds no value, or cannot be located: the one fixed
//     message, exit 1, no report and nothing written;
//   - a state directory that cannot be resolved (no --state-dir, no
//     RECALL_STATE_DIR, no supervisor.yaml, HOME and XDG_DATA_HOME
//     unset): one stderr line ending "; nothing searched", exit 1, empty
//     stdout;
//   - an MCP port that answers 302 to a second loopback server: both MCP
//     status locations not searched (MCP unreachable), the admin run's
//     declaration reaches only the configured port and the second server
//     receives nothing, exit 1;
//   - the CLI status producer ("CLI status, as admin") is scoped to its
//     declaration: identical output for the undeclared and the admin
//     declaration in open mode and with no database, admin's rows and
//     lag against the undeclared caller's service-level health in a
//     connector deployment;
//   - nothing running: every location not searched with its reason (no
//     log directory, no database, no supervisor config or nothing on the
//     MCP port, admin not enabled for an insecure secret, no control
//     record, no supervisor state), never 0, exit 1; serve.state_dir from
//     supervisor.yaml is the searched state directory when --state-dir is
//     not given; a state directory with a database is read without being
//     changed;
//   - a supervised deployment (testkit's supervisor harness with its
//     fakes under a real respawn loop, plus a test serve for the MCP
//     status and the database): clean, every location 0 and exit 0;
//     planted (the secret in the loop's environment, two copies in a
//     rotated serve log, one MCP query whose text is the secret, served
//     or refused on a probe that missed serve's deadline), exactly
//     the respawn loop and supervisor environments, the serve log and
//     query_log non-zero with their counts, and exit 1; the check adds no
//     invocation_log row; serve's MCP tool list has no exposure tool.
//   - Topic CLI calls with logging on: a secret pasted as a key and as
//     an alias is counted only in topic_query_log, including mixed JSON
//     and HTML-sensitive characters; no command or report echoes it;
//   - help names every log table in report order.
//
// Not here: the per-location search rules and their reasons
// (internal/exposure), the matcher (internal/config secretsmatch_test.go),
// the declaring HTTP client's host scoping and redirect refusal
// (principalclient_test.go),
// the refusal of --principal / --principal-env (principal_flags_test.go)
// and the root usage block (rejection_byte_identity_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/exposure"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// exposureReportLines is the documented report length.
const exposureReportLines = 23

// documentedExposureLocations are the report's locations in their
// documented order, spelled as the operator reads them.
var documentedExposureLocations = []string{
	"supervisor log", "serve log", "embedder log", "chunker log", "respawn loop log",
	"query_log", "query_results", "topic_query_log", "invocation_log",
	"CLI status, undeclared", "CLI status, as admin", "MCP status, undeclared", "MCP status, as admin",
	"respawn loop arguments", "respawn loop environment",
	"supervisor arguments", "supervisor environment",
	"serve arguments", "serve environment",
	"embedder arguments", "embedder environment",
	"chunker arguments", "chunker environment",
}

// exposureBound bounds each supervisor and serve wait.
const exposureBound = 60 * time.Second

// exposurePlantedVar is the variable the planted deployment's loop
// environment carries the secret in (no RECALL_ prefix: recall gives it
// no meaning).
const exposurePlantedVar = "EXPOSURE_TEST_PLANTED"

// exposureRun is one check-exposure run.
type exposureRun struct {
	code           int
	stdout, stderr string
}

// runExposureCheck runs `recall [--state-dir stateDir] secrets
// check-exposure` in process, bounded, and fails the test if its output
// holds any of secrets.
func runExposureCheck(t *testing.T, stateDir string, secrets ...testkit.TestSecret) exposureRun {
	t.Helper()
	var args []string
	if stateDir != "" {
		args = append(args, "--state-dir", stateDir)
	}
	code, stdout, stderr := runBounded(t, append(args, "secrets", "check-exposure")...)
	testkit.AssertNoSecrets(t, "check-exposure stdout", []byte(stdout), secrets...)
	testkit.AssertNoSecrets(t, "check-exposure stderr", []byte(stderr), secrets...)
	return exposureRun{code, stdout, stderr}
}

// shown returns text for a failure message, or a fixed note when it
// holds a secret (AssertNoSecrets has already failed the test then).
func shown(text string, secrets ...testkit.TestSecret) string {
	if testkit.CountSecretMatches([]byte(text), secrets...) > 0 {
		return "<withheld: holds a secret>"
	}
	return text
}

// wantReport is the expected report: every location's line is "0"
// unless over gives its text after "<location>: ".
func wantReport(over map[string]string) string {
	var b strings.Builder
	for _, loc := range documentedExposureLocations {
		v, ok := over[loc]
		if !ok {
			v = "0"
		}
		b.WriteString(loc + ": " + v + "\n")
	}
	return b.String()
}

// notSearchedText is a not-searched line's text after "<location>: ".
func notSearchedText(reason string) string { return "not searched (" + reason + ")" }

// assertExposureRun checks a run that produced a report.
func assertExposureRun(t *testing.T, got exposureRun, wantCode int, want string, secrets ...testkit.TestSecret) {
	t.Helper()
	if n := strings.Count(got.stdout, "\n"); n != exposureReportLines || !strings.HasSuffix(got.stdout, "\n") {
		t.Errorf("report has %d lines, want exactly %d:\n%s", n, exposureReportLines, shown(got.stdout, secrets...))
	}
	if got.stdout != want {
		t.Errorf("report:\n%s\nwant:\n%s", shown(got.stdout, secrets...), want)
	}
	if got.stderr != "" {
		t.Errorf("stderr = %q, want empty", shown(got.stderr, secrets...))
	}
	if got.code != wantCode {
		t.Errorf("exit code %d, want %d", got.code, wantCode)
	}
}

// TestSecretsCheckExposure_DocumentedLocations: the report's locations
// are the documented 23, in order.
func TestSecretsCheckExposure_DocumentedLocations(t *testing.T) {
	got := exposure.Locations()
	if len(got) != exposureReportLines || len(documentedExposureLocations) != exposureReportLines {
		t.Fatalf("%d locations, %d documented; want %d", len(got), len(documentedExposureLocations), exposureReportLines)
	}
	for i, loc := range got {
		if string(loc) != documentedExposureLocations[i] {
			t.Errorf("location %d is %q, documented %q", i, loc, documentedExposureLocations[i])
		}
	}
}

// TestSecretsCheckExposure_Help: every searched table is named in report order.
func TestSecretsCheckExposure_Help(t *testing.T) {
	isolate(t)
	code, out, errout := runBounded(t, "secrets", "check-exposure", "--help")
	if code != 0 || errout != "" {
		t.Fatalf("help: exit %d, stderr %q", code, errout)
	}
	// Find table names as words: topic_query_log also contains query_log.
	words := strings.FieldsFunc(out, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r == '_')
	})
	last := -1
	for _, table := range core.LogTables() {
		i := slices.Index(words, table)
		if i <= last {
			t.Fatalf("help omits or misorders table %q", table)
		}
		last = i
	}
}

// TestSecretsCheckExposure_TopicInputs: submit secrets to real one-shot
// Topic commands, then find their submitted bytes in the companion only.
func TestSecretsCheckExposure_TopicInputs(t *testing.T) {
	// Build before isolate changes HOME, keeping the Go cache test-owned.
	if _, err := testkit.EnsureRecallBinary(); err != nil {
		t.Fatalf("build recall: %v", err)
	}
	for _, tc := range []struct {
		name   string
		secret func(testing.TB) testkit.TestSecret
	}{
		{"URL-safe secret", testkit.NewAdminSecret},
		{"mixed JSON and HTML characters", testkit.NewJSONEscapingSecret},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			s := tc.secret(t)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{
				Tokens: []testkit.SecretsToken{{Key: testkit.SecretsTokenKey, Value: s}},
			})
			w.Setenv(t)
			f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
			if err != nil || f == nil {
				t.Fatal("load test secrets for output checks")
			}
			matcher := f.Matcher()
			dir := prepareTopicStateSeedTT(t, deployEnforcedTT, false)
			env := append(append([]string{}, w.Env...), config.QueryLogEnvVar+"="+config.QueryLogOn)
			h, err := testkit.NewCLIOnlyHarness(dir, env)
			if err != nil {
				t.Fatal("prepare isolated CLI harness")
			}
			// Both calls find no Topic, so their successful replies contain
			// no key/alias data, while the query log retains submitted input.
			requests := []testkit.TopicRequest{
				{Op: testkit.TopicOpGet, Key: testkit.TopicKeyArg(s.Reveal())},
				testkit.TopicAliasReq(testkit.TopicOpAliasAdd, testkit.TopicKeyPlaceholder, s.Reveal()),
			}
			for _, req := range requests {
				ctx, cancel := context.WithTimeout(context.Background(), exposureBound)
				got, err := testkit.RunCLITopic(ctx, h, req, testkit.CallerLiteral(testkit.RosterBotFresh.Poster))
				cancel()
				testkit.AssertNoSecrets(t, "Topic stdout", got.Output, s, w.AdminSecret)
				testkit.AssertNoSecrets(t, "Topic stderr", []byte(got.ErrorText), s, w.AdminSecret)
				if n := matcher.Count(got.Output) + matcher.Count([]byte(got.ErrorText)); n != 0 {
					t.Fatalf("Topic output holds %d raw or JSON-encoded secret matches", n)
				}
				if err != nil || got.ExitCode != 0 || got.ErrorText != "" {
					t.Fatalf("Topic %s: run error %v, exit %d, stderr bytes %d", req.Op, err != nil, got.ExitCode, len(got.ErrorText))
				}
			}
			rows := logRowsTQ(t, dir)
			if len(rows) != len(requests) {
				t.Fatalf("query-log pairs = %d, want %d", len(rows), len(requests))
			}
			key := testkit.DecodeTopicLogParams(t, rows[0])
			alias := testkit.DecodeTopicLogParams(t, rows[1])
			if key.Key == nil || *key.Key != s.Reveal() || alias.Aliases == nil ||
				len(*alias.Aliases) != 1 || (*alias.Aliases)[0] != s.Reveal() {
				t.Fatal("companion rows did not retain the submitted key and alias")
			}
			got := runExposureCheck(t, dir, s, w.AdminSecret)
			if n := matcher.Count([]byte(got.stdout)) + matcher.Count([]byte(got.stderr)); n != 0 {
				t.Fatalf("exposure report holds %d raw or JSON-encoded secret matches", n)
			}
			assertExposureRun(t, got, 1, nothingRunningReport(map[string]string{
				"query_log": "0", "query_results": "0", "topic_query_log": strconv.Itoa(len(requests)), "invocation_log": "0",
				"CLI status, undeclared": "0", "CLI status, as admin": "0",
			}), s, w.AdminSecret)
			if after := logRowsTQ(t, dir); len(after) != len(rows) {
				t.Errorf("check added query-log pairs: %d before, %d after", len(rows), len(after))
			}
		})
	}
}

// dirEntries lists the paths under root ("" for a missing root).
func dirEntries(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.Walk(root, func(path string, _ os.FileInfo, err error) error {
		if err != nil {
			if os.IsNotExist(err) && path == root {
				return nil
			}
			return err
		}
		out = append(out, path)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return out
}

// TestSecretsCheckExposure_UnusableSecretsFile: a secrets file the check
// cannot search with stops it before any search with one fixed message.
func TestSecretsCheckExposure_UnusableSecretsFile(t *testing.T) {
	// loaderRejection is the loader's own refusal for w, as the check
	// reports it.
	loaderRejection := func(t *testing.T, w *testkit.WrittenSecrets, stateDir string) string {
		t.Helper()
		_, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{StateDir: stateDir})
		if err == nil {
			t.Fatalf("precondition: the loader accepts the %s file", w.Variant)
		}
		if !strings.Contains(err.Error(), w.Path) {
			t.Fatalf("precondition: the loader's refusal does not name the path")
		}
		return err.Error() + nothingSearchedSuffix
	}
	type setup func(t *testing.T, stateDir string) (msg string, secret testkit.TestSecret)
	fixture := func(fx testkit.SecretsFixture, msg func(t *testing.T, w *testkit.WrittenSecrets, stateDir string) string) setup {
		return func(t *testing.T, stateDir string) (string, testkit.TestSecret) {
			w := testkit.WriteSecretsFile(t, fx)
			w.Setenv(t)
			return msg(t, w, stateDir), w.AdminSecret
		}
	}
	missing := func(t *testing.T, w *testkit.WrittenSecrets, _ string) string {
		return fmt.Sprintf(secretsFileMissingFormat+nothingSearchedSuffix, w.Path)
	}

	cases := []struct {
		name  string
		setup setup
	}{
		{"absent at the default location", fixture(testkit.SecretsFixture{Variant: testkit.SecretsAbsent}, missing)},
		{"absent at the override", fixture(testkit.SecretsFixture{Variant: testkit.SecretsAbsent, AtOverride: true}, missing)},
		{"no value: empty admin", fixture(testkit.SecretsFixture{Variant: testkit.SecretsEmptyAdmin}, func(t *testing.T, w *testkit.WrittenSecrets, _ string) string {
			return fmt.Sprintf(secretsFileNoValuesFormat+nothingSearchedSuffix, w.Path)
		})},
		{"rejected: inside the state directory", func(t *testing.T, stateDir string) (string, testkit.TestSecret) {
			// The searched state directory is the config home itself, so
			// the file lies inside it.
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: stateDir})
			w.Setenv(t)
			return loaderRejection(t, w, stateDir), w.AdminSecret
		}},
		{"location cannot be resolved", func(t *testing.T, _ string) (string, testkit.TestSecret) {
			t.Setenv(config.SecretsFileEnvVar, "")
			t.Setenv(config.ConfigHomeEnvVar, "")
			t.Setenv("HOME", "")
			return secretsPathUnresolvedText + nothingSearchedSuffix, testkit.TestSecret{}
		}},
	}
	for _, v := range []testkit.SecretsVariant{
		testkit.SecretsGroupBits, testkit.SecretsOtherBits, testkit.SecretsDirectory,
		testkit.SecretsSymlink, testkit.SecretsParseFailure, testkit.SecretsDuplicateKey,
	} {
		cases = append(cases, struct {
			name  string
			setup setup
		}{"rejected: " + v.String(), fixture(testkit.SecretsFixture{Variant: v}, loaderRejection)})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "state")
			if err := os.Mkdir(stateDir, 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			msg, secret := tc.setup(t, stateDir)
			before := dirEntries(t, stateDir)

			got := runExposureCheck(t, stateDir, secret)
			if want := "recall: " + msg + "\n"; got.stderr != want {
				t.Errorf("stderr = %q\nwant     %q", shown(got.stderr, secret), shown(want, secret))
			}
			if got.stdout != "" {
				t.Errorf("stdout = %q, want empty: nothing is searched", shown(got.stdout, secret))
			}
			if got.code != 1 {
				t.Errorf("exit code %d, want 1", got.code)
			}
			if after := dirEntries(t, stateDir); strings.Join(after, "\n") != strings.Join(before, "\n") {
				t.Errorf("the state directory changed: %v, was %v", after, before)
			}
		})
	}
}

// nothingRunningReport is the report for a deployment where nothing
// runs and nothing exists but what over adds.
func nothingRunningReport(over map[string]string) string {
	base := map[string]string{
		"supervisor log":           notSearchedText(exposure.ReasonNoLogDir),
		"serve log":                notSearchedText(exposure.ReasonNoLogDir),
		"embedder log":             notSearchedText(exposure.ReasonNoLogDir),
		"chunker log":              notSearchedText(exposure.ReasonNoLogDir),
		"respawn loop log":         notSearchedText(exposure.ReasonNoLogDir),
		"query_log":                notSearchedText(exposure.ReasonNoDatabase),
		"query_results":            notSearchedText(exposure.ReasonNoDatabase),
		"topic_query_log":          notSearchedText(exposure.ReasonNoDatabase),
		"invocation_log":           notSearchedText(exposure.ReasonNoDatabase),
		"CLI status, undeclared":   notSearchedText(exposure.ReasonNoDatabase),
		"CLI status, as admin":     notSearchedText(exposure.ReasonNoDatabase),
		"MCP status, undeclared":   notSearchedText(exposure.ReasonNoSupervisorConfig),
		"MCP status, as admin":     notSearchedText(exposure.ReasonNoSupervisorConfig),
		"respawn loop arguments":   notSearchedText(exposure.ReasonNoSupervisorForLoop),
		"respawn loop environment": notSearchedText(exposure.ReasonNoSupervisorForLoop),
		"supervisor arguments":     notSearchedText(exposure.ReasonNoControlRecord),
		"supervisor environment":   notSearchedText(exposure.ReasonNoControlRecord),
	}
	for _, child := range []string{"serve", "embedder", "chunker"} {
		base[child+" arguments"] = notSearchedText(exposure.ReasonNoSupervisorState)
		base[child+" environment"] = notSearchedText(exposure.ReasonNoSupervisorState)
	}
	for k, v := range over {
		base[k] = v
	}
	return wantReport(base)
}

// fileSnapshot maps every regular file under root to its content,
// leaving out SQLite's -wal and -shm companions (a read-only open may
// create them empty; see internal/store exposure.go).
func fileSnapshot(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, p := range dirEntries(t, root) {
		if strings.HasSuffix(p, "-wal") || strings.HasSuffix(p, "-shm") {
			continue
		}
		fi, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat %s: %v", p, err)
		}
		if !fi.Mode().IsRegular() {
			out[p] = fi.Mode().Type().String()
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		out[p] = string(data)
	}
	return out
}

// TestSecretsCheckExposure_NothingRunning: with no supervisor, no serve
// and (unless a case adds one) no database, every location is "not
// searched" with its reason, never 0, and the check exits 1 having
// written nothing.
func TestSecretsCheckExposure_NothingRunning(t *testing.T) {
	cases := []struct {
		name string
		// setup prepares the deployment and returns the --state-dir
		// argument ("" for none), the directory the check must leave as
		// it was, the secrets to look for, and the expected report.
		setup func(t *testing.T) (flag, untouched string, secrets []testkit.TestSecret, want string)
	}{
		{
			name: "no supervisor config, empty state directory",
			setup: func(t *testing.T) (string, string, []testkit.TestSecret, string) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
				w.Setenv(t)
				stateDir := t.TempDir()
				return stateDir, stateDir, []testkit.TestSecret{w.AdminSecret}, nothingRunningReport(nil)
			},
		},
		{
			name: "insecure admin secret: the admin status runs need admin",
			setup: func(t *testing.T) (string, string, []testkit.TestSecret, string) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretShort)})
				w.Setenv(t)
				stateDir := t.TempDir()
				return stateDir, stateDir, []testkit.TestSecret{w.AdminSecret}, nothingRunningReport(map[string]string{
					"CLI status, as admin": notSearchedText(exposure.ReasonAdminNotEnabled),
					"MCP status, as admin": notSearchedText(exposure.ReasonAdminNotEnabled),
				})
			},
		},
		{
			name: "only a key recall does not use: searched, admin not enabled",
			setup: func(t *testing.T) (string, string, []testkit.TestSecret, string) {
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsNoAdminKey})
				w.Setenv(t)
				stateDir := t.TempDir()
				return stateDir, stateDir, []testkit.TestSecret{w.AdminSecret}, nothingRunningReport(map[string]string{
					"CLI status, as admin": notSearchedText(exposure.ReasonAdminNotEnabled),
					"MCP status, as admin": notSearchedText(exposure.ReasonAdminNotEnabled),
				})
			},
		},
		{
			name: "supervisor config: its state_dir is searched, nothing answers its MCP port",
			setup: func(t *testing.T) (string, string, []testkit.TestSecret, string) {
				cfg := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMinimal, testkit.WithSupervisorMCPPort(testkit.ReserveClosedPort(t)))
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: cfg.ConfigHome})
				w.Setenv(t)
				if cfg.StateDir == "" {
					t.Fatalf("precondition: the minimal supervisor config names no state_dir")
				}
				// One copy in a rotated serve log of the default log
				// directory inside serve.state_dir: found only if that
				// state directory is the one searched.
				logs := filepath.Join(cfg.StateDir, config.DefaultSupervisorLogDirName)
				if err := os.MkdirAll(logs, 0o755); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
				if err := os.WriteFile(filepath.Join(logs, "serve.log.3"), []byte("x "+w.AdminSecret.Reveal()+"\n"), 0o644); err != nil {
					t.Fatalf("write log: %v", err)
				}
				return "", cfg.StateDir, []testkit.TestSecret{w.AdminSecret}, nothingRunningReport(map[string]string{
					"supervisor log":         "0",
					"serve log":              "1",
					"embedder log":           "0",
					"chunker log":            "0",
					"MCP status, undeclared": notSearchedText(exposure.ReasonMCPUnreachable),
					"MCP status, as admin":   notSearchedText(exposure.ReasonMCPUnreachable),
				})
			},
		},
		{
			name: "a database: searched and left unchanged",
			setup: func(t *testing.T) (string, string, []testkit.TestSecret, string) {
				stateDir := t.TempDir()
				// `recall status` creates and migrates the database.
				if code, _, stderr := run(t, "--state-dir", stateDir, "status"); code != 0 {
					t.Fatalf("seed database with recall status: exit %d, stderr %q", code, stderr)
				}
				w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
				w.Setenv(t)
				return stateDir, stateDir, []testkit.TestSecret{w.AdminSecret}, nothingRunningReport(map[string]string{
					"query_log":              "0",
					"query_results":          "0",
					"topic_query_log":        "0",
					"invocation_log":         "0",
					"CLI status, undeclared": "0",
					"CLI status, as admin":   "0",
				})
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			flag, untouched, secrets, want := tc.setup(t)
			before := fileSnapshot(t, untouched)
			got := runExposureCheck(t, flag, secrets...)
			assertExposureRun(t, got, 1, want, secrets...)
			after := fileSnapshot(t, untouched)
			if len(after) != len(before) {
				t.Errorf("the check changed the set of files in %s: %d, was %d", untouched, len(after), len(before))
			}
			for p, data := range before {
				if after[p] != data {
					t.Errorf("the check changed %s", p)
				}
			}
		})
	}
}

// TestSecretsCheckExposure_UnresolvableStateDir: with no --state-dir, no
// RECALL_STATE_DIR, no supervisor.yaml, and neither XDG_DATA_HOME nor
// HOME to derive the default from, the check stops with one stderr line
// ending "; nothing searched", prints no report and exits 1. A usable
// secrets file is in place, so the state directory is what stops it.
func TestSecretsCheckExposure_UnresolvableStateDir(t *testing.T) {
	isolate(t)
	// XDG_CONFIG_HOME is the secrets fixture's scratch config home: no
	// supervisor.yaml there.
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	t.Setenv(config.StateDirEnvVar, "")
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("HOME", "")
	if _, err := os.Stat(config.SupervisorConfigPathIn(w.ConfigHome)); !os.IsNotExist(err) {
		t.Fatalf("precondition: a supervisor.yaml exists in the scratch config home (stat: %v)", err)
	}
	resolveErr := func() error { _, err := config.StateDirPath(""); return err }()
	if resolveErr == nil {
		t.Fatalf("precondition: the state directory still resolves")
	}

	got := runExposureCheck(t, "", w.AdminSecret)
	if want := "recall: " + resolveErr.Error() + nothingSearchedSuffix + "\n"; got.stderr != want {
		t.Errorf("stderr = %q\nwant     %q", shown(got.stderr, w.AdminSecret), want)
	}
	if !strings.HasSuffix(got.stderr, "; nothing searched\n") || strings.Count(got.stderr, "\n") != 1 {
		t.Errorf("stderr is not one line ending %q: %q", "; nothing searched", shown(got.stderr, w.AdminSecret))
	}
	if got.stdout != "" {
		t.Errorf("stdout = %q, want empty: nothing is searched", shown(got.stdout, w.AdminSecret))
	}
	if got.code != 1 {
		t.Errorf("exit code %d, want 1", got.code)
	}
}

// TestSecretsCheckExposure_MCPRedirectNotFollowed: supervisor.yaml's
// serve.mcp_port is a loopback server that answers every request with a
// 302 to a second loopback server. Both MCP status runs report MCP
// unreachable, the check exits 1, the admin run's declaration reaches
// only the configured port, and the second server receives no request.
func TestSecretsCheckExposure_MCPRedirectNotFollowed(t *testing.T) {
	isolate(t)
	first, _, firstSeen, secondSeen := startRedirectPair(t)
	port, err := strconv.Atoi(first.URL[strings.LastIndex(first.URL, ":")+1:])
	if err != nil {
		t.Fatalf("redirecting server port from %q: %v", first.URL, err)
	}
	if port == DefaultMCPPort {
		t.Fatalf("precondition: the redirecting server holds the default MCP port")
	}
	cfg := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMinimal, testkit.WithSupervisorMCPPort(port))
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: cfg.ConfigHome})
	w.Setenv(t)
	admin := w.AdminSecret

	got := runExposureCheck(t, "", admin)
	assertExposureRun(t, got, 1, nothingRunningReport(map[string]string{
		"MCP status, undeclared": notSearchedText(exposure.ReasonMCPUnreachable),
		"MCP status, as admin":   notSearchedText(exposure.ReasonMCPUnreachable),
	}), admin)

	// Both runs reached the configured port: at least one request with no
	// declaration (undeclared) and at least one carrying exactly the admin
	// secret (as admin); nothing else.
	n, seen := firstSeen.snapshot()
	var bare, declared int
	for i, p := range seen {
		switch {
		case len(p) == 0:
			bare++
		case len(p) == 1 && p[0] == admin.Reveal():
			declared++
		default:
			t.Errorf("configured-port request %d carries %d %s value(s), none the admin secret alone", i, len(p), mcp.PrincipalHeader)
		}
	}
	if n == 0 || bare == 0 || declared == 0 {
		t.Errorf("configured port saw %d request(s): %d undeclared, %d as admin; want both runs to reach it", n, bare, declared)
	}
	if n, _ := secondSeen.snapshot(); n != 0 {
		t.Errorf("the redirect target received %d request(s); want none (no redirect is followed)", n)
	}
}

// TestCLIStatusOutput_ScopedToDeclaration: the CLI status producer
// scopes the status to the run's declaration exactly as `recall status`
// does (SR-14.2). Where status is not caller-scoped (open mode, and no
// database at all) the undeclared and the admin runs give identical
// output. In a connector deployment the "as admin" run is admin's
// status (the caller block reads admin, every included conversation has
// a row with its lag, in the table and in --json) and the undeclared run
// is service-level health only (caller missing, no row, no conversation
// reference anywhere). No output holds the secret.
func TestCLIStatusOutput_ScopedToDeclaration(t *testing.T) {
	isolate(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	admin := w.AdminSecret
	ctx := context.Background()

	seeded := t.TempDir()
	// `recall status` creates and migrates the database.
	if code, _, stderr := run(t, "--state-dir", seeded, "status"); code != 0 {
		t.Fatalf("seed database with recall status: exit %d, stderr %q", code, stderr)
	}
	for _, tc := range []struct {
		name     string
		stateDir string
		wantOut  bool
	}{
		{"open mode", seeded, true},
		{"no database", t.TempDir(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			undeclared := cliStatusOutput(ctx, tc.stateDir, core.CallerDeclaration{})
			asAdmin := cliStatusOutput(ctx, tc.stateDir, core.DeclareCaller(admin.Reveal()))
			testkit.AssertNoSecrets(t, "CLI status, undeclared", undeclared.Output, admin)
			testkit.AssertNoSecrets(t, "CLI status, as admin", asAdmin.Output, admin)
			if (len(undeclared.Output) > 0) != tc.wantOut {
				t.Fatalf("undeclared run: %d output bytes, reason %q; want output %v", len(undeclared.Output), undeclared.Reason, tc.wantOut)
			}
			if undeclared.Reason != asAdmin.Reason {
				t.Errorf("reason undeclared %q, as admin %q; want identical", undeclared.Reason, asAdmin.Reason)
			}
			if !bytes.Equal(undeclared.Output, asAdmin.Output) {
				t.Errorf("output differs by declaration:\n--- undeclared ---\n%s\n--- as admin ---\n%s",
					shown(string(undeclared.Output), admin), shown(string(asAdmin.Output), admin))
			}
		})
	}

	t.Run("connector deployment", func(t *testing.T) {
		// The JSONL main fixture loaded in process, served by no one: a
		// connector deployment (its instance disabled) whose included
		// conversations are the fixture's.
		h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
		if err := h.Close(); err != nil {
			t.Fatalf("testkit.Handle.Close: %v", err)
		}
		testkit.ConnectorsSingleDisabled(h.JSONL.Path).Write(t, h.StateDir)
		testkit.VisibilityEnforced().Write(t, h.StateDir)
		refs := []string{
			testkit.JSONLConversationRef(testkit.JSONLChannelOne), testkit.JSONLConversationRef(testkit.JSONLChannelTwo),
			testkit.JSONLConversationRef(testkit.JSONLNoBotConversation), testkit.JSONLConversationRef(testkit.JSONLDM),
		}

		asAdmin := cliStatusOutput(ctx, h.StateDir, core.DeclareCaller(admin.Reveal()))
		testkit.AssertNoSecrets(t, "CLI status, as admin", asAdmin.Output, admin)
		st := exposureStatusJSON(t, "as admin", asAdmin, admin)
		if st.Caller == nil || st.Caller.State.String() != testkit.StatusCallerAdmin {
			t.Errorf("as admin: %s = %+v, want state %q", testkit.StatusFieldCaller, st.Caller, testkit.StatusCallerAdmin)
		}
		var got []string
		for _, r := range st.Conversations {
			got = append(got, r.Ref)
			if r.Lag == nil {
				t.Errorf("as admin: row %s has no %s; admin rows carry it", r.Ref, testkit.ConversationFieldLag)
			}
		}
		if slices.Sort(refs); !slices.Equal(got, refs) {
			t.Errorf("as admin: rows %v, want every included conversation %v", got, refs)
		}
		// The table rendering: admin's caller line, then the conversation
		// table with its LAG column.
		lines := strings.Split(string(asAdmin.Output), "\n")
		header := append(slices.Clone(testkit.ConversationTableColumns), testkit.ConversationTableLagColumn)
		i := slices.Index(lines, testkit.StatusTableCallerPrefix+testkit.StatusCallerAdmin)
		if i < 0 || i+1 >= len(lines) || !slices.Equal(strings.Fields(lines[i+1]), header) {
			t.Errorf("as admin: table lacks the %q line followed by the header %v:\n%s",
				testkit.StatusTableCallerPrefix+testkit.StatusCallerAdmin, header, shown(string(asAdmin.Output), admin))
		}

		undeclared := cliStatusOutput(ctx, h.StateDir, core.CallerDeclaration{})
		testkit.AssertNoSecrets(t, "CLI status, undeclared", undeclared.Output, admin)
		st = exposureStatusJSON(t, "undeclared", undeclared, admin)
		if st.Caller == nil || st.Caller.State.String() != testkit.StatusCallerMissing || len(st.Conversations) != 0 {
			t.Errorf("undeclared: %s %+v with %d rows, want state %q and no row", testkit.StatusFieldCaller, st.Caller, len(st.Conversations), testkit.StatusCallerMissing)
		}
		for _, ref := range refs {
			if bytes.Contains(undeclared.Output, []byte(ref)) {
				t.Errorf("undeclared: output names conversation %s:\n%s", ref, undeclared.Output)
			}
		}
	})
}

// exposureStatusJSON decodes the --json rendering from a CLI status
// output (the table, then the JSON object, then any stderr line).
func exposureStatusJSON(t *testing.T, run string, out exposure.StatusOutput, secrets ...testkit.TestSecret) availability.Status {
	t.Helper()
	i := bytes.Index(out.Output, []byte("\n{\n"))
	if i < 0 {
		t.Fatalf("%s: no --json object in the CLI status output (reason %q):\n%s", run, out.Reason, shown(string(out.Output), secrets...))
	}
	var st availability.Status
	if err := json.NewDecoder(bytes.NewReader(out.Output[i+1:])).Decode(&st); err != nil {
		t.Fatalf("%s: decode the --json object: %v", run, err)
	}
	return st
}

// exposureDeployment is a supervised deployment for the check: testkit's
// supervisor harness running its fakes under a real respawn loop, a test
// serve on the port of a second supervisor.yaml (the check's), and the
// check's environment pointing at both.
type exposureDeployment struct {
	h     *testkit.SupervisorHarness
	srv   *testkit.ServeHarness
	admin testkit.TestSecret
}

// startExposureDeployment starts the deployment; loopEnv is added to the
// respawn loop's environment (the supervisor inherits it).
func startExposureDeployment(t *testing.T, admin testkit.TestSecret, loopEnv ...string) exposureDeployment {
	t.Helper()
	// Build the binaries before isolate() moves HOME: `go build` under a
	// temp HOME would fill it with a read-only module cache.
	if _, err := testkit.EnsureSupervisorFakeBinaries(); err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	if _, err := testkit.EnsureRecallBinary(); err != nil {
		t.Fatalf("build recall: %v", err)
	}
	isolate(t)

	h := testkit.NewSupervisorHarness(t)
	k := testkit.NewRespawnLoopKit(h)
	loop := k.StartLoop(testkit.RespawnLoopTiming{}, loopEnv...)
	k.WaitStarted(loop, exposureBound)
	k.WaitSupervisorLaunch(0, exposureBound)
	h.WaitAllRunning(exposureBound)
	if _, err := os.Stat(filepath.Join(h.ControlDir, "control.json")); err != nil {
		t.Fatalf("the supervisor wrote no control record: %v", err)
	}

	// Pinned, so StartServe cannot relaunch on another port: pick it from
	// the serve band, where no :0 listener or outgoing connection takes it.
	port, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("pick serve port: %v", err)
	}
	cfg := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMinimal, testkit.WithSupervisorMCPPort(port))
	// The serve's sidecar endpoints stay on StartServe's closed pin.
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:         t.TempDir(),
		MCPPort:          port,
		Secrets:          &testkit.SecretsFixture{AdminSecret: admin, ConfigHome: cfg.ConfigHome},
		ReadinessTimeout: exposureBound,
	})
	if err != nil {
		t.Fatalf("start serve: %v", err)
	}

	// The check reads the serve's secrets file and supervisor.yaml, and
	// the harness's control directory.
	srv.Secrets.Setenv(t)
	t.Setenv(config.StateHomeEnvVar, h.StateHome)
	if got, err := config.SupervisorControlDir(); err != nil || got != h.ControlDir {
		t.Fatalf("control dir resolves to %q (%v), want the harness's %q", got, err, h.ControlDir)
	}
	return exposureDeployment{h: h, srv: srv, admin: admin}
}

// invocationLogRows counts stateDir's invocation_log rows.
func invocationLogRows(t *testing.T, stateDir string) int {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	return len(rows)
}

// TestSecretsCheckExposure_SupervisedDeployment: a clean supervised
// deployment reports every location 0 and exits 0; with secrets planted
// in the loop's environment, a rotated serve log and query_log, exactly
// those locations (and the supervisor's environment, which inherits the
// loop's) are non-zero, with their counts, and the check exits 1.
func TestSecretsCheckExposure_SupervisedDeployment(t *testing.T) {
	t.Run("clean", func(t *testing.T) {
		admin := testkit.NewAdminSecret(t)
		d := startExposureDeployment(t, admin)
		got := runExposureCheck(t, d.srv.StateDir, admin)
		assertExposureRun(t, got, 0, wantReport(nil), admin)
		if n := invocationLogRows(t, d.srv.StateDir); n != 0 {
			t.Errorf("invocation_log holds %d rows after the check, want 0", n)
		}
		assertNoExposureTool(t, d.srv)
	})
	t.Run("planted", func(t *testing.T) {
		admin := testkit.NewAdminSecret(t)
		d := startExposureDeployment(t, admin, exposurePlantedVar+"="+admin.Reveal())

		// Two copies in a rotated serve log in the supervisor's log_dir.
		rotated := filepath.Join(d.h.LogDir, "serve.log.1")
		planted := "a " + admin.Reveal() + "\nb " + admin.Reveal() + "\n"
		if err := os.WriteFile(rotated, []byte(planted), 0o644); err != nil {
			t.Fatalf("plant rotated serve log: %v", err)
		}
		// One query_log row: an MCP query whose text is the secret. Serve
		// keeps its own 500ms probe deadline (product behaviour), so on a
		// loaded host its database or embedder probe can miss it and serve
		// refuses the query with that probe's reason. A refused fresh query
		// still writes its one query_log row, text included (core.QueryPage),
		// so that refusal plants the row too; a retry would plant a second.
		// Any other failure stops the test, and the report below checks the
		// row is there.
		ctx, cancel := context.WithTimeout(context.Background(), exposureBound)
		defer cancel()
		res, err := testkit.RunMCPQueryResult(ctx, d.srv, testkit.SurfaceRequest{Text: admin.Reveal(), Mode: string(coretype.RetrievalModeLexical)})
		if err != nil {
			t.Fatalf("plant the query_log row: the MCP query failed (error withheld: it may echo the query)")
		}
		if res.IsError {
			reason, ok := probeRefusalReason(resultText(res))
			if !ok {
				t.Fatalf("plant the query_log row: the MCP query failed, not on a probe refusal (text withheld: it may echo the query)")
			}
			t.Logf("plant the query_log row: serve refused the query with %q; the refused row carries its text", reason)
		}

		got := runExposureCheck(t, d.srv.StateDir, admin)
		assertExposureRun(t, got, 1, wantReport(map[string]string{
			"serve log":                "2",
			"query_log":                "1",
			"respawn loop environment": "1",
			"supervisor environment":   "1",
		}), admin)
		if n := invocationLogRows(t, d.srv.StateDir); n != 0 {
			t.Errorf("invocation_log holds %d rows after the check, want 0", n)
		}
	})
}

// probeRefusalReason returns the reason line of text, a refused
// recall_query's tool text ("<reason>\nrequest_id: <id>"), and whether
// it is a reason serve's query gate refuses with when a probe it reads
// (the database or the embedder) is down: the bare reason, or its
// FormatTimeoutReason form on serve's per-probe deadline. A real serve
// keeps availability.DefaultProbeTimeout, and a probe that misses it can
// report either form.
func probeRefusalReason(text string) (string, bool) {
	reason, _, _ := strings.Cut(text, "\n")
	for _, r := range []string{availability.ReasonDatabaseUnavailable, availability.ReasonEmbedderDown} {
		if reason == r || reason == availability.FormatTimeoutReason(r, availability.DefaultProbeTimeout) {
			return reason, true
		}
	}
	return "", false
}

// assertNoExposureTool lists serve's MCP tools and fails if one is the
// exposure check: it is CLI-only.
func assertNoExposureTool(t *testing.T, srv *testkit.ServeHarness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), exposureBound)
	defer cancel()
	client := sdk.NewClient(&sdk.Implementation{Name: "secrets-test", Version: "1"}, nil)
	session, err := client.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: srv.MCPURL}, nil)
	if err != nil {
		t.Fatalf("connect to serve's MCP: %v", err)
	}
	defer func() { _ = session.Close() }()
	res, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(res.Tools) == 0 {
		t.Fatalf("serve advertised no tools")
	}
	for _, tool := range res.Tools {
		name := strings.ToLower(tool.Name)
		if strings.Contains(name, "secret") || strings.Contains(name, "exposure") {
			t.Errorf("MCP tool %q exposes the CLI-only exposure check", tool.Name)
		}
	}
}
