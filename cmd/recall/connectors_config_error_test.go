package main

// CLI behaviour under a connectors.yaml config error, driven in-process through Execute with
// isolateConnectorCLI().
//
// A representative subset of the config-error states (the full set of
// file-level problem kinds is pinned by internal/config's tests):
//
//   - two file-content classes with planted values, one reported at a
//     schema key and line, one at a line alone;
//   - Reader key and removed-key refusals with generated secrets, exact
//     positions and fixed replacement guidance; sharing with a disabled
//     Slack instance;
//   - an instance omitted from the file while the database holds its
//     data (the renamed variant over instance data);
//   - no file while the database holds instance data.
//
// For each state:
//
//   - `recall query` in every mode (browse, lexical, semantic, hybrid,
//     and a continuation with --cursor) exits non-zero, stderr is
//     exactly the one line `recall: <config message>`, stdout is empty,
//     and no planted value appears anywhere; `recall annotate`, admin
//     only and run here with nothing declared, exits non-zero
//     with exactly `recall: admin caller required` and the same empty
//     stdout and no planted value (admin's annotate under a config
//     error gets the config message: test/acceptance);
//   - `recall status`, table and --json, exits 0 and reports the mode
//     `undetermined`, the config problem (file, problem code, key or
//     line or instance, and the same message the refusals show) and the
//     admin secret `absent` (isolate() pins a config home with no
//     secrets file), with the undeclared caller's block `missing`, no
//     conversation row and no Topic block (only admin carries one under a
//     config error, test/acceptance), and with no planted value.
//
// The re-read test proves the per-invocation re-read in both
// directions: fixing the file turns the next query's refusal into
// "caller identity missing", and breaking it again brings the config
// error back.
//
// One test covers a valid connector deployment instead: with the latch
// already set, `recall status` exits 0 and reports the mode enforced
// while another connection holds the write lock.
//
// Out of scope here: the core gate's ordering against the availability
// gate (internal/core), serve's start refusal and the MCP tools
// (test/acceptance), the status render of hand-built statuses
// (status_test.go), and the other admin-secret states and their stderr
// lines under a config error (secrets_readers_test.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// isolateConnectorCLI is isolate plus the env of a connector CLI test:
// status's chunker probe dials a fake llama-server rather than the
// loopback default.
func isolateConnectorCLI(t *testing.T) {
	t.Helper()
	isolate(t)
	t.Setenv(config.LLMEndpointEnvVar, testkit.StartFakeLlamaServer(t).URL)
}

// configErrorQueryText is the query text of the ranked-mode
// invocations; generic, not corpus content.
const configErrorQueryText = "deployment notes"

// configErrorBogusCursor is a --cursor value that does not decode: a
// continuation must still be refused with the config error, because the
// gate runs before the cursor is decoded.
const configErrorBogusCursor = "not-a-cursor"

// configErrorState is one config-error state of a state directory.
type configErrorState struct {
	name string
	// setup prepares the state directory and returns it with the
	// values that must never be echoed.
	setup func(t *testing.T) (stateDir string, planted []string)
	// problem is the problem kind config reports.
	problem config.ConnectorsConfigProblem
	// key is the schema key reported; empty when none applies.
	key string
	// instance is the instance name reported (a name-permanence
	// problem); empty otherwise.
	instance string
	// problemKeys is the expected config_problem key set in --json.
	problemKeys []string
	line        int // zero leaves the existing line-presence assertion in place
	secrets     []testkit.TestSecret
}

// fileContentState writes the invalid fixture f into a fresh state
// directory with no database.
func fileContentState(f testkit.ConnectorsFixture, problemKeys []string) configErrorState {
	return configErrorState{
		name: f.Name,
		setup: func(t *testing.T) (string, []string) {
			dir := t.TempDir()
			f.Write(t, dir)
			return dir, f.Planted
		},
		problem:     f.Problem,
		key:         f.Key,
		problemKeys: problemKeys,
	}
}

func configErrorStates(t *testing.T) []configErrorState {
	secret := testkit.NewSlackBotToken(t)
	readerFixture := testkit.ConnectorsSlack(testkit.SlackReaders(testkit.SecretsTokenKey, secret.Reveal()))
	readerFixture.Name = "slack-reader-token-value"
	readerFixture.Problem = config.ConnectorsConfigMalformedReaderKey
	readerFixture.Key = "instances[0].readers[1]"
	readerFixture.Planted = []string{testkit.SecretsTokenKey, testkit.ConnectorsInstanceWork, secret.Reveal()}
	reader := fileContentState(readerFixture, testkit.ConfigProblemKeysKeyAndLine)
	reader.line, reader.secrets = 4, []testkit.TestSecret{secret}
	removedFixture := testkit.ConnectorsInvalidSlackRemovedKey("token_key", strconv.Quote(secret.Reveal()), config.ConnectorKindSlack)
	removedFixture.Planted = readerFixture.Planted
	removed := fileContentState(removedFixture, testkit.ConfigProblemKeysKeyAndLine)
	removed.line, removed.secrets = 5, []testkit.TestSecret{secret}
	sharedFixture := testkit.ConnectorsInvalidSlackReaders("shared-disabled")
	sharedFixture.Planted = append(sharedFixture.Planted, testkit.SecretsTokenKey, testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome)
	shared := fileContentState(sharedFixture, testkit.ConfigProblemKeysKeyAndLine)
	shared.line = 8
	return []configErrorState{
		fileContentState(testkit.ConnectorsInvalidMalformedDuration(), testkit.ConfigProblemKeysKeyAndLine),
		fileContentState(testkit.ConnectorsInvalidUnknownKey(), testkit.ConfigProblemKeysLineOnly),
		reader,
		removed,
		shared,
		{
			name: "instance-omitted-over-data",
			setup: func(t *testing.T) (string, []string) {
				st := testkit.PrepareConnectorInstanceData(t)
				testkit.ConnectorsRenamed(st.JSONLPath).Write(t, st.StateDir)
				return st.StateDir, []string{testkit.ConnectorsInstanceRenamed, st.JSONLPath}
			},
			problem:     config.ConnectorsConfigInstanceOmitted,
			instance:    testkit.ConnectorsInstanceWork,
			problemKeys: testkit.ConfigProblemKeysInstance,
		},
		{
			name: "missing-over-data",
			setup: func(t *testing.T) (string, []string) {
				st := testkit.PrepareConnectorInstanceData(t)
				return st.StateDir, []string{st.JSONLPath}
			},
			problem:     config.ConnectorsConfigMissingWithInstanceData,
			instance:    testkit.ConnectorsInstanceWork,
			problemKeys: testkit.ConfigProblemKeysInstance,
		},
	}
}

// messageReadInvocations are the refused commands: query in every mode,
// fresh and continued, and annotate. Each runs after
// "--state-dir <dir>". adminOnly marks annotate, which an undeclared
// caller is refused as admin only ahead of the config error.
var messageReadInvocations = []struct {
	name      string
	args      []string
	adminOnly bool
}{
	{"query browse", []string{"query"}, false},
	{"query browse json", []string{"query", "--json"}, false},
	{"query lexical", []string{"query", configErrorQueryText, "--mode", "lexical", "--json"}, false},
	{"query semantic", []string{"query", configErrorQueryText, "--json"}, false},
	{"query hybrid", []string{"query", configErrorQueryText, "--mode", "hybrid"}, false},
	{"query continued", []string{"query", "--cursor", configErrorBogusCursor, "--json"}, false},
	{"annotate", []string{"annotate", "1", "--tag", "reviewed"}, true},
}

// assertNothingPlanted fails when any planted value appears in out.
func assertNothingPlanted(t *testing.T, label, out string, planted []string) {
	t.Helper()
	for _, p := range planted {
		if strings.Contains(out, p) {
			t.Fatalf("%s echoes a planted value (redacted)", label)
		}
	}
}

// statusJSON runs `recall status --json` and returns the decoded status
// and its top-level key map; it fails unless status exits 0.
func statusJSON(t *testing.T, stateDir string, planted []string) (availability.Status, map[string]any) {
	t.Helper()
	code, stdout, stderr := run(t, "--state-dir", stateDir, "status", "--json")
	assertNothingPlanted(t, "status --json stdout", stdout, planted)
	assertNothingPlanted(t, "status --json stderr", stderr, planted)
	if code != 0 {
		t.Fatalf("status --json exit %d, want 0; stderr=%q", code, stderr)
	}
	var st availability.Status
	if err := json.Unmarshal([]byte(stdout), &st); err != nil {
		t.Fatalf("decode status --json: %v\n%s", err, stdout)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(stdout), &m); err != nil {
		t.Fatalf("decode status --json into map: %v\n%s", err, stdout)
	}
	return st, m
}

// sortedKeys returns m's keys, sorted.
func sortedKeys(m map[string]any) []string {
	k := keysOf(m)
	sort.Strings(k)
	return k
}

// sortedCopy returns a sorted copy of s.
func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// TestConnectorsConfigError_CLI runs every refused command and both
// status renders against each config-error state.
func TestConnectorsConfigError_CLI(t *testing.T) {
	for _, sc := range configErrorStates(t) {
		t.Run(sc.name, func(t *testing.T) {
			isolateConnectorCLI(t)
			stateDir, planted := sc.setup(t)
			if len(planted) == 0 {
				t.Fatalf("state %q plants no value to check", sc.name)
			}

			// Status first: it reports the problem whose message every
			// refusal must show.
			st, m := statusJSON(t, stateDir, planted)
			encoded, err := json.Marshal(m)
			if err != nil {
				t.Fatal("cannot marshal status")
			}
			testkit.AssertNoSecrets(t, "status JSON", encoded, sc.secrets...)
			if got, want := sortedKeys(m), sortedCopy(testkit.StatusTopLevelKeysConfigProblemCaller); !reflect.DeepEqual(got, want) {
				t.Fatalf("status --json top-level keys = %v, want %v", got, want)
			}
			// Undeclared under a config error: no Topic block (only admin
			// carries one under a config error), and the caller
			// block reads missing.
			if st.Topics != nil {
				t.Fatalf("status --json carries a Topic block %+v for an undeclared caller", st.Topics)
			}
			if st.Caller == nil || st.Caller.State.String() != testkit.StatusCallerMissing {
				t.Fatalf("status --json %s = %+v, want state %q", testkit.StatusFieldCaller, st.Caller, testkit.StatusCallerMissing)
			}
			// isolate() pins a config home with no secrets file.
			if st.AdminSecret == nil || st.AdminSecret.State.String() != testkit.StatusAdminSecretAbsent {
				t.Fatalf("status --json %s = %+v, want state %q", testkit.StatusFieldAdminSecret, st.AdminSecret, testkit.StatusAdminSecretAbsent)
			}
			if got := st.Mode.String(); got != testkit.StatusModeUndetermined {
				t.Fatalf("status --json %s = %q, want %q", testkit.StatusFieldMode, got, testkit.StatusModeUndetermined)
			}
			cpMap, ok := m[testkit.StatusFieldConfigProblem].(map[string]any)
			if !ok {
				t.Fatalf("status --json %s is %T, want an object", testkit.StatusFieldConfigProblem, m[testkit.StatusFieldConfigProblem])
			}
			if got, want := sortedKeys(cpMap), sortedCopy(sc.problemKeys); !reflect.DeepEqual(got, want) {
				t.Fatalf("status --json %s keys = %v, want %v", testkit.StatusFieldConfigProblem, got, want)
			}
			cp := st.ConfigProblem
			file := config.ConnectorsConfigPath(stateDir)
			if cp.File != file || cp.Problem != sc.problem.Code() || cp.Key != sc.key || cp.Instance != sc.instance {
				t.Fatalf("config problem = %+v, want file %q, problem %q, key %q, instance %q",
					*cp, file, sc.problem.Code(), sc.key, sc.instance)
			}
			if sc.instance == "" && cp.Line <= 0 {
				t.Fatalf("file-content problem has no line: %+v", *cp)
			}
			if sc.line > 0 && cp.Line != sc.line {
				t.Fatalf("config problem line = %d, want %d", cp.Line, sc.line)
			}
			// The message names the file and the problem kind (and the
			// key or instance where one applies).
			msg := cp.Message
			if sc.problem == config.ConnectorsConfigRemovedKey {
				want := fmt.Sprintf("connectors config %q invalid: removed key (key %s, line %d); use readers: conversations follow the readers' membership", file, sc.key, sc.line)
				if msg != want {
					t.Fatalf("removed-key message = %q, want %q", msg, want)
				}
			}
			for _, want := range []string{file, sc.problem.String(), sc.key, sc.instance} {
				if !strings.Contains(msg, want) {
					t.Fatalf("config problem message %q does not name %q", msg, want)
				}
			}

			code, table, stderr := run(t, "--state-dir", stateDir, "status")
			testkit.AssertNoSecrets(t, "status table", []byte(table+stderr), sc.secrets...)
			assertNothingPlanted(t, "status stdout", table, planted)
			assertNothingPlanted(t, "status stderr", stderr, planted)
			if code != 0 {
				t.Fatalf("status exit %d, want 0; stderr=%q", code, stderr)
			}
			lines := strings.Split(table, "\n")
			for _, want := range []string{
				testkit.StatusTableModePrefix + testkit.StatusModeUndetermined,
				testkit.StatusTableConfigProblemPrefix + msg,
				testkit.StatusTableAdminSecretPrefix + testkit.StatusAdminSecretAbsent,
			} {
				found := false
				for _, l := range lines {
					found = found || l == want
				}
				if !found {
					t.Fatalf("status table has no line %q:\n%s", want, table)
				}
			}

			for _, inv := range messageReadInvocations {
				t.Run(inv.name, func(t *testing.T) {
					code, stdout, stderr := run(t, append([]string{"--state-dir", stateDir}, inv.args...)...)
					testkit.AssertNoSecrets(t, "CLI refusal", []byte(stdout+stderr), sc.secrets...)
					assertNothingPlanted(t, "stdout", stdout, planted)
					assertNothingPlanted(t, "stderr", stderr, planted)
					if code == 0 {
						t.Fatalf("exit 0, want non-zero; stdout=%q", stdout)
					}
					want := "recall: " + msg + "\n"
					if inv.adminOnly {
						want = "recall: " + core.RefusalAdminCallerRequired + "\n"
					}
					if stderr != want {
						t.Fatalf("stderr = %q, want exactly %q", stderr, want)
					}
					if stdout != "" {
						t.Fatalf("stdout = %q, want empty", stdout)
					}
				})
			}
		})
	}
}

// TestConnectorsConfigError_ReReadPerInvocation proves one-shot
// commands re-read connectors.yaml on every invocation: each
// step rewrites the file in a state directory holding instance data,
// and the very next query reflects it, in both directions.
func TestConnectorsConfigError_ReReadPerInvocation(t *testing.T) {
	isolateConnectorCLI(t)
	st := testkit.PrepareConnectorInstanceData(t)
	testkit.VisibilityEmpty().Write(t, st.StateDir)
	steps := []struct {
		name    string
		fixture testkit.ConnectorsFixture
		// problem is the config error the query must show; zero means
		// the file is valid and the query is refused for the caller.
		problem config.ConnectorsConfigProblem
	}{
		{"broken file", testkit.ConnectorsInvalidMalformedDuration(), config.ConnectorsConfigMalformedDuration},
		{"fixed", testkit.ConnectorsSingle(st.JSONLPath), 0},
		{"instance renamed", testkit.ConnectorsRenamed(st.JSONLPath), config.ConnectorsConfigInstanceOmitted},
		{"fixed again", testkit.ConnectorsSingle(st.JSONLPath), 0},
		{"file removed", testkit.ConnectorsAbsent(), config.ConnectorsConfigMissingWithInstanceData},
	}
	for _, step := range steps {
		step.fixture.Write(t, st.StateDir)
		code, stdout, stderr := run(t, "--state-dir", st.StateDir, "query", "--json")
		if code == 0 || stdout != "" {
			t.Fatalf("%s: query exit %d stdout %q, want a refusal", step.name, code, stdout)
		}
		if step.problem == 0 {
			if want := "recall: " + core.RefusalCallerIdentityMissing + "\n"; stderr != want {
				t.Fatalf("%s: stderr = %q, want exactly %q", step.name, stderr, want)
			}
			s, _ := statusJSON(t, st.StateDir, nil)
			if s.Mode.String() != testkit.StatusModeEnforced || s.ConfigProblem != nil {
				t.Fatalf("%s: status mode %q config problem %+v, want %q and none", step.name, s.Mode, s.ConfigProblem, testkit.StatusModeEnforced)
			}
			continue
		}
		prefix := "recall: connectors config "
		if !strings.HasPrefix(stderr, prefix) || !strings.Contains(stderr, step.problem.String()) || strings.Count(stderr, "\n") != 1 {
			t.Fatalf("%s: stderr = %q, want one config-error line naming %q", step.name, stderr, step.problem)
		}
	}
}

// TestStatus_LatchedDeploymentUnderHeldWriteLock: in a connector
// deployment whose latch is already set, `recall status` exits 0 and
// reports the mode enforced while another connection holds the write
// lock, as a running serve's writer can (status never
// refuses). The latch keeps its first-set time.
func TestStatus_LatchedDeploymentUnderHeldWriteLock(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := t.TempDir()
	testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl")).Write(t, stateDir)
	testkit.VisibilityEmpty().Write(t, stateDir)
	statusJSON(t, stateDir, nil) // the first invocation sets the latch
	before, err := core.EnforcementLatchStateDir(context.Background(), stateDir)
	if err != nil || !before.Set {
		t.Fatalf("precondition: latch %+v, err %v; want set", before, err)
	}

	testkit.HoldStoreWriteLock(t, stateDir)
	st, _ := statusJSON(t, stateDir, nil)
	if st.Mode.String() != testkit.StatusModeEnforced || st.ConfigProblem != nil {
		t.Fatalf("status mode %q config problem %+v, want %q and none", st.Mode, st.ConfigProblem, testkit.StatusModeEnforced)
	}
	after, err := core.EnforcementLatchStateDir(context.Background(), stateDir)
	if err != nil || after != before {
		t.Fatalf("latch after status = %+v (err %v), want the first-set latch %+v", after, err, before)
	}
}

// Fallback reads require an already-set connector latch, without setting it
// or changing any database, companion or config file themselves.
func TestConnectorCLI_ReadOnlyLatch(t *testing.T) {
	testkit.SkipIfRoot(t)
	for _, latched := range []bool{true, false} {
		t.Run(fmt.Sprintf("latched=%t", latched), func(t *testing.T) {
			isolateConnectorCLI(t)
			h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
			testkit.ConnectorsSingle(h.JSONL.Path).Write(t, h.StateDir)
			testkit.VisibilityEmpty().Write(t, h.StateDir)
			if latched {
				if _, err := h.Store.SetEnforcementLatch(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if latch, err := h.Store.EnforcementLatch(t.Context()); err != nil || latch.Set != latched {
				t.Fatalf("latch precondition: %+v err=%v; want set=%t", latch, err, latched)
			}
			oldClock := statusClock
			statusClock = testkit.NewTestClock(testkit.ContractEpoch)
			t.Cleanup(func() { statusClock = oldClock })
			commands := []struct {
				name string
				args []string
				want string
			}{
				{name: "status", args: []string{"status", "--json"}},
				{name: "public_poster", args: []string{"poster", "get", testkit.JSONLPosterID(testkit.JSONLHuman), "--json"}},
			}
			testkit.PrepareReadOnlyWAL(t, h, false, func() {
				if !latched {
					return // A writable status would set the latch under test.
				}
				for i := range commands {
					args := append([]string{"--state-dir", h.StateDir}, commands[i].args...)
					code, out, diag := run(t, args...)
					if code != 0 || diag != "" {
						t.Fatalf("writable %s: exit=%d stderr=%q", commands[i].name, code, diag)
					}
					commands[i].want = out
				}
			})
			for _, cmd := range commands {
				t.Run(cmd.name, func(t *testing.T) {
					before := testkit.SnapshotDir(t, h.StateDir)
					args := append([]string{"--state-dir", h.StateDir}, cmd.args...)
					code, out, diag := run(t, args...)
					wantCode := 0
					if !latched {
						wantCode = 1
					}
					if code != wantCode || out != cmd.want {
						t.Errorf("read-only %s: exit=%d stdout=%q; want exit=%d stdout=%q", cmd.name, code, out, wantCode, cmd.want)
					}
					if latched {
						if diag != "" {
							t.Errorf("read-only %s: stderr=%q; want empty", cmd.name, diag)
						}
					} else {
						for _, fragment := range []string{"read-only state directory", fmt.Sprintf("%q", h.StateDir), "connector enforcement latch is unset"} {
							if !strings.Contains(diag, fragment) {
								t.Errorf("read-only %s: stderr=%q; want refusal containing %q", cmd.name, diag, fragment)
							}
						}
					}
					if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
						t.Errorf("connector read changed read-only state: %v", diff)
					}
				})
			}
		})
	}
}
