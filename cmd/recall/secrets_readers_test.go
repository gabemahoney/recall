package main

// Which commands read the secrets file, and open-mode byte identity
// (SR-15.1, SR-11.2, SR-17), driven in-process through Execute under
// isolateConnectorCLI() (isolate() plus a fake chunker, so status never
// reaches a live sidecar). Each secrets file is written with
// testkit.WriteSecretsFile into the config home isolate() pinned and
// applied with WrittenSecrets.Setenv, so the run with no file and the run
// with one differ only in the file.
//
// The probe is a file the readers must react to: a rejected-state file
// (group bits, or a parse failure) and an insecure admin secret (every
// testkit.WeakSecretKinds kind). Every outcome is compared with the same
// invocation's outcome with no secrets file, after a warm-up pass (the
// first connector-deployment invocation sets the latch, a first open-mode
// annotate adds what a repeat reports as a no-op), with request_id values
// and printed cursors normalised.
//
//   - Connector deployment (Epic 10's connector fixture over instance
//     data): the readers, `query` (browse, --json, lexical), `annotate`,
//     `status` (table and --json), the membership reads `poster
//     conversations` and `conversation members`, `topic usage`, `topic add`, `topic remove`, `topic delete`, `topic alias-add`, `topic alias-remove`,
//     `topic get`, `topic list`, `topic owners` and `topic search`
//     (table and --json, refused as tier 3 when undeclared), write exactly one line,
//     `recall: <fixed message>`, ahead of their unchanged stderr, so the
//     read comes before the access gate's or the admin gate's refusal
//     (annotate, admin only since b.hat, gets the admin gate's);
//     every reader but status keeps its stdout and exit code. The
//     rejection message names the path and the problem (and the line of
//     a parse failure); the insecure one is
//     config.AdminSecretInsecureMessage, never an echo. The non-readers,
//     `poster list`, `poster get`, `poster lookup` and `mcp-stdio`
//     start-up, give the no-file outcome byte for byte.
//   - Config error (an invalid connectors.yaml): the readers still read
//     the file, the membership reads included. `status` reports every admin-secret state (absent with
//     no file and with no admin key, rejected, insecure, present): in
//     --json the admin_secret block comes right after config_problem, in
//     the table "admin secret: <state>" comes right after the
//     config-problem line, the undeclared caller's block reads
//     `missing`, no Topic block or topics line (an undeclared caller is
//     refused by the Topic classification, SR-12), and stderr is the fixed line for rejected and insecure
//     and empty otherwise. `query` and the membership reads write the
//     fixed line first, then their unchanged config-error refusal, with
//     the refusal's exit code and empty stdout; `annotate` (admin only,
//     b.hat) writes it ahead of its unchanged "admin caller required"
//     refusal; `topic usage`, `topic add` and the three reads (table and --json) write it ahead of
//     their tier-3 refusal.
//   - Open mode (a loaded legacy corpus, no connectors.yaml): with a
//     rejected file (default location and override), an insecure file
//     and a valid one, every command's exit code, stdout and stderr are
//     the no-file run's byte for byte, and no secrets message appears.
//     The membership reads are among them: they resolve a caller only in
//     a connector deployment or under a config error, so in open mode
//     they read nothing.
//
// No output of any run holds a generated secret (testkit.AssertNoSecrets).
// No caller is declared: declarations go through the surface runners,
// and nothing here depends on one.
//
// Not here: the load checks, parse rules, messages and strength table
// (internal/config), the admin-secret status block and table line in a
// connector deployment (status_test.go and the acceptance status test),
// the core predicate that picks the reading deployments
// (internal/core's deployment test), serve's read at start
// and the bridge's environment (test/acceptance), and the supervisor's
// pass-through of the locators (internal/supervise). `recall supervise …`
// is not run here: it takes no state directory and its non-reading is
// the supervisor's tests' concern.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// invocationSR is one command's argv after `--state-dir DIR`.
type invocationSR struct {
	name string
	args []string
}

// runSR runs `recall --state-dir stateDir <args...>` bounded (runBounded,
// so a command that wrongly starts serving fails loud) with every
// request_id masked in both streams and every printed cursor masked in
// stdout: each differs per run, file or no file.
func runSR(t *testing.T, stateDir string, args []string) outcomePF {
	t.Helper()
	code, stdout, stderr := runBounded(t, append([]string{"--state-dir", stateDir}, args...)...)
	stdout = requestIDPF.ReplaceAllString(stdout, "<request-id>")
	stdout = cursorTokenPF.ReplaceAllString(stdout, "${1}"+cursorMaskPF)
	return outcomePF{code, stdout, requestIDPF.ReplaceAllString(stderr, "<request-id>")}
}

// baselineSR runs every invocation three times with no secrets file and
// returns the last outcomes: the first pass is a warm-up that absorbs
// first-run effects (latch set, annotation added). It fails if any
// invocation differs between the second and third passes, so a later
// difference is the file's.
func baselineSR(t *testing.T, stateDir string, invs []invocationSR) map[string]outcomePF {
	t.Helper()
	for _, inv := range invs {
		runSR(t, stateDir, inv.args)
	}
	first := make(map[string]outcomePF, len(invs))
	for _, inv := range invs {
		first[inv.name] = runSR(t, stateDir, inv.args)
	}
	base := make(map[string]outcomePF, len(invs))
	for _, inv := range invs {
		got := runSR(t, stateDir, inv.args)
		if got != first[inv.name] {
			t.Fatalf("test-setup: %s is not stable with no secrets file\nfirst  %+v\nsecond %+v", inv.name, first[inv.name], got)
		}
		base[inv.name] = got
	}
	return base
}

// writeSecretsSR writes f into the config home isolate() pinned and
// applies the pins for the rest of the (sub)test.
func writeSecretsSR(t *testing.T, f testkit.SecretsFixture) *testkit.WrittenSecrets {
	t.Helper()
	f.ConfigHome = os.Getenv(config.ConfigHomeEnvVar)
	if f.ConfigHome == "" {
		t.Fatalf("test-setup: %s is not pinned; call isolate first", config.ConfigHomeEnvVar)
	}
	w := testkit.WriteSecretsFile(t, f)
	w.Setenv(t)
	return w
}

// assertNoSecretsSR fails when either stream of o holds w's secret.
func assertNoSecretsSR(t *testing.T, name string, o outcomePF, w *testkit.WrittenSecrets) {
	t.Helper()
	testkit.AssertNoSecrets(t, name+" stdout", []byte(o.stdout), w.AdminSecret)
	testkit.AssertNoSecrets(t, name+" stderr", []byte(o.stderr), w.AdminSecret)
}

// secretsProbeSR is one secrets file the readers react to, with the
// fixed message they write and the admin-secret state status reports.
type secretsProbeSR struct {
	name    string
	fixture func(t *testing.T) testkit.SecretsFixture
	// message returns the fixed message for the written file.
	message func(w *testkit.WrittenSecrets) string
	// state is the testkit admin-secret state spelling for the file.
	state string
}

// secretsProbesSR are the rejected-state files and one insecure file per
// weak kind.
func secretsProbesSR() []secretsProbeSR {
	probes := []secretsProbeSR{
		{
			name: "rejected/" + testkit.SecretsGroupBits.String(),
			fixture: func(*testing.T) testkit.SecretsFixture {
				return testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}
			},
			message: func(w *testkit.WrittenSecrets) string {
				return (&config.SecretsFileError{Path: w.Path, Problem: config.SecretsFileGroupOrOtherAccess}).Error()
			},
			state: testkit.StatusAdminSecretRejected,
		},
		{
			name: "rejected/" + testkit.SecretsParseFailure.String(),
			fixture: func(*testing.T) testkit.SecretsFixture {
				return testkit.SecretsFixture{Variant: testkit.SecretsParseFailure}
			},
			message: func(w *testkit.WrittenSecrets) string {
				return (&config.SecretsFileError{Path: w.Path, Problem: config.SecretsFileMalformedLine, Line: w.BadLine}).Error()
			},
			state: testkit.StatusAdminSecretRejected,
		},
	}
	for _, kind := range testkit.WeakSecretKinds {
		probes = append(probes, secretsProbeSR{
			name: "insecure/" + kind.String(),
			fixture: func(t *testing.T) testkit.SecretsFixture {
				return testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, kind)}
			},
			message: func(*testkit.WrittenSecrets) string { return config.AdminSecretInsecureMessage },
			state:   testkit.StatusAdminSecretInsecure,
		})
	}
	return probes
}

// topicUsageArgsSR is `topic usage`, a fresh slice each call.
func topicUsageArgsSR() []string { return testkit.TopicCommand(testkit.TopicOpUsage) }

// topicAddArgsSR is `topic add <key> <value>`, a fresh slice each call.
func topicAddArgsSR() []string {
	return append(testkit.TopicCommand(testkit.TopicOpAdd), testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst)
}

// topicRemoveDeleteRowsSR are `topic remove <key> <value>` and `topic delete
// <key>`, table and --json: undeclared, so each is the tier-3 refusal.
func topicRemoveDeleteRowsSR() []invocationSR {
	key, value := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst
	remove := append(testkit.TopicCommand(testkit.TopicOpRemove), key, value)
	del := append(testkit.TopicCommand(testkit.TopicOpDelete), key)
	return []invocationSR{
		{"topic remove", remove},
		{"topic remove json", append(slices.Clone(remove), testkit.TopicJSONFlag)},
		{"topic delete", del},
		{"topic delete json", append(slices.Clone(del), testkit.TopicJSONFlag)},
	}
}

// topicAliasRowsSR are `topic alias-add <key> <alias>` and `topic alias-remove
// <key> <alias>`, table and --json: undeclared, so each is the tier-3 refusal.
func topicAliasRowsSR() []invocationSR {
	key, alias := testkit.TopicAddKeys(1)[0], testkit.TopicAliasWombat
	add := append(testkit.TopicCommand(testkit.TopicOpAliasAdd), key, alias)
	remove := append(testkit.TopicCommand(testkit.TopicOpAliasRemove), key, alias)
	return []invocationSR{
		{"topic alias-add", add},
		{"topic alias-add json", append(slices.Clone(add), testkit.TopicJSONFlag)},
		{"topic alias-remove", remove},
		{"topic alias-remove json", append(slices.Clone(remove), testkit.TopicJSONFlag)},
		{"topic merge", append(testkit.TopicCommand(testkit.TopicOpMerge), key, alias)},
		{"topic merge json", append(testkit.TopicCommand(testkit.TopicOpMerge), key, alias, testkit.TopicJSONFlag)},
	}
}

// topicReadArgsSR is `topic get <key>`, `topic list`, `topic owners` or
// `topic search <text> --mode lexical`, a fresh slice each call.
func topicReadArgsSR(op testkit.TopicOp) []string {
	args := testkit.TopicCommand(op)
	switch op {
	case testkit.TopicOpGet:
		args = append(args, testkit.TopicKeyPlaceholder)
	case testkit.TopicOpSearch:
		args = append(args, testkit.TopicAddValueFirst, testkit.TopicFlag(testkit.TopicParamMode), core.TopicSearchModeLexical)
	}
	return args
}

// topicReadRowsSR are the read commands' rows, table and --json: undeclared,
// so each is the tier-3 refusal.
func topicReadRowsSR() []invocationSR {
	var rows []invocationSR
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
		name := strings.Join(testkit.TopicCommand(op), " ")
		rows = append(rows, invocationSR{name, topicReadArgsSR(op)},
			invocationSR{name + " json", append(topicReadArgsSR(op), testkit.TopicJSONFlag)})
	}
	return rows
}

// annotateTagSR is the tag the annotate invocations attach; generic.
const annotateTagSR = "secrets-readers"

// TestSecretsReaders_ConnectorDeployment: in a connector deployment
// exactly query, annotate, status, poster conversations, conversation
// members, topic usage, topic add, remove and delete and the topic reads react to a rejected or insecure secrets
// file, each with one fixed line ahead of its unchanged output; poster
// list, poster get, poster lookup and mcp-stdio start-up do not.
func TestSecretsReaders_ConnectorDeployment(t *testing.T) {
	isolateConnectorCLI(t)
	st := testkit.PrepareConnectorInstanceData(t)
	testkit.ConnectorsSingle(st.JSONLPath).Write(t, st.StateDir)
	testkit.VisibilityEmpty().Write(t, st.StateDir)
	port := testkit.ReserveClosedPort(t)

	readers := []invocationSR{
		{"query", []string{"query"}},
		{"query json", []string{"query", "--json"}},
		{"query lexical", []string{"query", configErrorQueryText, "--mode", "lexical"}},
		{"annotate", []string{"annotate", "1", "--tag", annotateTagSR}},
		{"status", []string{"status"}},
		{"status json", []string{"status", "--json"}},
		// Undeclared, so both are the caller refusal: --json would add
		// nothing.
		{"poster conversations", []string{"poster", "conversations", testkit.ContractPosterID}},
		{"conversation members", []string{"conversation", "members", testkit.ContractConversationRef}},
		// Undeclared, so tier 3's refusal.
		{"topic usage", topicUsageArgsSR()},
		{"topic usage json", append(topicUsageArgsSR(), testkit.TopicJSONFlag)},
		{"topic add", topicAddArgsSR()},
		{"topic add json", append(topicAddArgsSR(), testkit.TopicJSONFlag)},
	}
	readers = append(readers, topicRemoveDeleteRowsSR()...)
	readers = append(readers, topicAliasRowsSR()...)
	readers = append(readers, topicReadRowsSR()...)
	// statusSR names the readers whose stdout reports the admin-secret
	// state, so it legitimately changes with the file.
	statusSR := map[string]bool{"status": true, "status json": true}
	nonReaders := []invocationSR{
		{"poster list", []string{"poster", "list"}},
		{"poster get", []string{"poster", "get", testkit.ContractPosterID}},
		{"poster lookup", []string{"poster", "lookup", testkit.NameLookupQueryLadder}},
		{"mcp-stdio start-up", []string{"mcp-stdio", "--mcp-port", fmt.Sprint(port)}},
	}
	base := baselineSR(t, st.StateDir, append(append([]invocationSR(nil), readers...), nonReaders...))

	for _, p := range secretsProbesSR() {
		t.Run(p.name, func(t *testing.T) {
			w := writeSecretsSR(t, p.fixture(t))
			line := "recall: " + p.message(w) + "\n"

			for _, inv := range readers {
				got := runSR(t, st.StateDir, inv.args)
				want := base[inv.name]
				if got.code != want.code {
					t.Errorf("%s: exit %d, want the no-file exit %d (stderr %q)", inv.name, got.code, want.code, got.stderr)
				}
				if got.stderr != line+want.stderr {
					t.Errorf("%s: stderr\n got %q\nwant %q", inv.name, got.stderr, line+want.stderr)
				}
				if !statusSR[inv.name] && got.stdout != want.stdout {
					t.Errorf("%s: stdout differs from the no-file run\n got %q\nwant %q", inv.name, got.stdout, want.stdout)
				}
				assertNoSecretsSR(t, inv.name, got, w)
			}
			for _, inv := range nonReaders {
				got := runSR(t, st.StateDir, inv.args)
				if want := base[inv.name]; got != want {
					t.Errorf("%s: outcome differs from the no-file run\n got %+v\nwant %+v", inv.name, got, want)
				}
				assertNoSecretsSR(t, inv.name, got, w)
			}
		})
	}
}

// topLevelKeysInOrderSR is the top-level keys of the JSON object js in
// the order they appear.
func topLevelKeysInOrderSR(t *testing.T, js string) []string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(js))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("status --json does not open an object (token %v, err %v):\n%s", tok, err, js)
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("status --json key: %v\n%s", err, js)
		}
		keys = append(keys, tok.(string))
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatalf("status --json value of %q: %v\n%s", keys[len(keys)-1], err, js)
		}
	}
	return keys
}

// TestSecretsReaders_ConfigError: under a config error query, annotate,
// status and the membership reads still read the secrets file. status
// reports each admin-secret state, its block right after config_problem
// in --json and its line right after the config-problem line in the
// table; query, annotate and the membership reads write the fixed line
// ahead of their unchanged refusal (annotate's: "admin caller
// required").
func TestSecretsReaders_ConfigError(t *testing.T) {
	isolateConnectorCLI(t)
	stateDir := t.TempDir()
	testkit.ConnectorsInvalidUnknownKey().Write(t, stateDir)

	refused := []invocationSR{
		{"query", []string{"query"}},
		{"query json", []string{"query", "--json"}},
		{"query lexical", []string{"query", configErrorQueryText, "--mode", "lexical"}},
		{"poster conversations", []string{"poster", "conversations", testkit.ContractPosterID}},
		{"conversation members", []string{"conversation", "members", testkit.ContractConversationRef, "--json"}},
	}
	// Undeclared, so the Topic tier-3 refusal: a Topic call has no
	// config-error refusal of its own.
	topics := []invocationSR{
		{"topic usage", topicUsageArgsSR()},
		{"topic usage json", append(topicUsageArgsSR(), testkit.TopicJSONFlag)},
		{"topic add", topicAddArgsSR()},
		{"topic add json", append(topicAddArgsSR(), testkit.TopicJSONFlag)},
	}
	topics = append(topics, topicRemoveDeleteRowsSR()...)
	topics = append(topics, topicAliasRowsSR()...)
	topics = append(topics, topicReadRowsSR()...)
	// Undeclared, so the admin gate's refusal rather than the config
	// error's: annotate, admin only (b.hat).
	operators := []invocationSR{
		{"annotate", []string{"annotate", "1", "--tag", annotateTagSR}},
	}
	base := baselineSR(t, stateDir, slices.Concat(refused, topics, operators))
	for _, inv := range refused {
		if b := base[inv.name]; b.code == 0 || b.stdout != "" || !strings.HasPrefix(b.stderr, "recall: connectors config ") || strings.Count(b.stderr, "\n") != 1 {
			t.Fatalf("test-setup: %s with no secrets file is not the one-line config-error refusal: %+v", inv.name, b)
		}
	}
	for _, op := range operators {
		if b := base[op.name]; b.code == 0 || b.stdout != "" || b.stderr != "recall: "+core.RefusalAdminCallerRequired+"\n" {
			t.Fatalf("test-setup: %s with no secrets file is not the admin gate's refusal: %+v", op.name, b)
		}
	}
	for _, inv := range topics {
		if b := base[inv.name]; b.code == 0 || b.stdout != "" || b.stderr != "recall: "+core.ErrTopicCallerIdentityRequired.Error()+"\n" {
			t.Fatalf("test-setup: %s with no secrets file is not the tier-3 refusal: %+v", inv.name, b)
		}
	}
	refused = slices.Concat(refused, topics, operators)

	cases := []secretsProbeSR{
		{
			name:    "absent/" + testkit.SecretsAbsent.String(),
			fixture: func(*testing.T) testkit.SecretsFixture { return testkit.SecretsFixture{Variant: testkit.SecretsAbsent} },
			message: func(*testkit.WrittenSecrets) string { return "" },
			state:   testkit.StatusAdminSecretAbsent,
		},
		{
			name: "absent/" + testkit.SecretsNoAdminKey.String(),
			fixture: func(*testing.T) testkit.SecretsFixture {
				return testkit.SecretsFixture{Variant: testkit.SecretsNoAdminKey}
			},
			message: func(*testkit.WrittenSecrets) string { return "" },
			state:   testkit.StatusAdminSecretAbsent,
		},
		{
			name:    "present",
			fixture: func(*testing.T) testkit.SecretsFixture { return testkit.SecretsFixture{} },
			message: func(*testkit.WrittenSecrets) string { return "" },
			state:   testkit.StatusAdminSecretPresent,
		},
	}
	cases = append(cases, secretsProbesSR()...)

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := writeSecretsSR(t, c.fixture(t))
			line := ""
			if msg := c.message(w); msg != "" {
				line = "recall: " + msg + "\n"
			}

			for _, inv := range refused {
				got := runSR(t, stateDir, inv.args)
				want := base[inv.name]
				if got.code != want.code {
					t.Errorf("%s: exit %d, want the refusal's exit %d (stderr %q)", inv.name, got.code, want.code, got.stderr)
				}
				if got.stderr != line+want.stderr {
					t.Errorf("%s: stderr\n got %q\nwant %q", inv.name, got.stderr, line+want.stderr)
				}
				if got.stdout != "" {
					t.Errorf("%s: stdout = %q, want empty", inv.name, got.stdout)
				}
				assertNoSecretsSR(t, inv.name, got, w)
			}

			js := runSR(t, stateDir, []string{"status", "--json"})
			assertNoSecretsSR(t, "status json", js, w)
			if js.code != 0 || js.stderr != line {
				t.Fatalf("status --json: exit %d stderr %q, want 0 and %q", js.code, js.stderr, line)
			}
			var st availability.Status
			if err := json.Unmarshal([]byte(js.stdout), &st); err != nil {
				t.Fatalf("decode status --json: %v\n%s", err, js.stdout)
			}
			if st.Mode.String() != testkit.StatusModeUndetermined || st.ConfigProblem == nil {
				t.Fatalf("test-setup: status --json mode %q config problem %+v, want %q and a problem", st.Mode, st.ConfigProblem, testkit.StatusModeUndetermined)
			}
			if st.AdminSecret == nil || st.AdminSecret.State.String() != c.state {
				t.Errorf("status --json %s = %+v, want state %q", testkit.StatusFieldAdminSecret, st.AdminSecret, c.state)
			}
			// Undeclared under a config error: the caller block reads
			// missing, and no row is shown (SR-14.2).
			if st.Caller == nil || st.Caller.State.String() != testkit.StatusCallerMissing {
				t.Errorf("status --json %s = %+v, want state %q", testkit.StatusFieldCaller, st.Caller, testkit.StatusCallerMissing)
			}
			// An undeclared caller is refused by the Topic classification:
			// no Topic block, whatever the admin secret's state (SR-12).
			if st.Topics != nil {
				t.Errorf("status --json carries a Topic block %+v for an undeclared caller", st.Topics)
			}
			keys := topLevelKeysInOrderSR(t, js.stdout)
			if got, want := slices.Sorted(slices.Values(keys)), slices.Sorted(slices.Values(testkit.StatusTopLevelKeysConfigProblemCaller)); !reflect.DeepEqual(got, want) {
				t.Errorf("status --json top-level keys = %v, want %v", got, want)
			}
			if i := slices.Index(keys, testkit.StatusFieldConfigProblem); i < 0 || i+1 >= len(keys) || keys[i+1] != testkit.StatusFieldAdminSecret {
				t.Errorf("status --json key order %v: %s does not follow %s", keys, testkit.StatusFieldAdminSecret, testkit.StatusFieldConfigProblem)
			}

			tb := runSR(t, stateDir, []string{"status"})
			assertNoSecretsSR(t, "status", tb, w)
			if tb.code != 0 || tb.stderr != line {
				t.Fatalf("status: exit %d stderr %q, want 0 and %q", tb.code, tb.stderr, line)
			}
			lines := strings.Split(tb.stdout, "\n")
			if strings.Contains(tb.stdout, testkit.StatusTableTopicsPrefix) {
				t.Errorf("status table has a topics line for an undeclared caller:\n%s", tb.stdout)
			}
			i := slices.Index(lines, testkit.StatusTableConfigProblemPrefix+st.ConfigProblem.Message)
			if want := testkit.StatusTableAdminSecretPrefix + c.state; i < 0 || i+1 >= len(lines) || lines[i+1] != want {
				t.Errorf("status table has no %q right after the config-problem line:\n%s", want, tb.stdout)
			}
		})
	}
}

// TestSecretsReaders_OpenModeByteIdentical: in open mode nothing reads
// the secrets file, so every command's outcome is the no-file one byte
// for byte, whatever file is present and wherever it lies.
func TestSecretsReaders_OpenModeByteIdentical(t *testing.T) {
	isolateConnectorCLI(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)
	if _, err := os.Stat(config.ConnectorsConfigPath(h.StateDir)); !os.IsNotExist(err) {
		t.Fatalf("test-setup: open-mode corpus has a connectors.yaml (stat err %v)", err)
	}
	port := testkit.ReserveClosedPort(t)

	invs := []invocationSR{
		{"query browse", []string{"query", "--k", "3"}},
		{"query browse json", []string{"query", "--k", "3", "--json"}},
		{"query semantic", []string{"query", testkit.ConceptQueryCostSurprise, "--k", "3"}},
		{"query semantic json", []string{"query", testkit.ConceptQueryCostSurprise, "--k", "3", "--json"}},
		{"annotate", []string{"annotate", "1", "--tag", annotateTagSR}},
		{"status", []string{"status"}},
		{"status json", []string{"status", "--json"}},
		{"poster list", []string{"poster", "list"}},
		{"poster get", []string{"poster", "get", testkit.ContractPosterID}},
		{"poster lookup", []string{"poster", "lookup", testkit.NameLookupQueryLadder}},
		{"poster conversations", []string{"poster", "conversations", testkit.ContractPosterID}},
		{"poster conversations json", []string{"poster", "conversations", testkit.ContractPosterID, "--json"}},
		{"conversation members", []string{"conversation", "members", testkit.ContractConversationRef}},
		{"conversation members json", []string{"conversation", "members", testkit.ContractConversationRef, "--json"}},
		{"topic usage", topicUsageArgsSR()},
		{"topic usage json", append(topicUsageArgsSR(), testkit.TopicJSONFlag)},
		{"topic add", topicAddArgsSR()},
		{"topic add json", append(topicAddArgsSR(), testkit.TopicJSONFlag)},
		{"topic get", topicReadArgsSR(testkit.TopicOpGet)},
		{"topic list", topicReadArgsSR(testkit.TopicOpList)},
		{"topic owners", topicReadArgsSR(testkit.TopicOpOwners)},
		{"topic search", topicReadArgsSR(testkit.TopicOpSearch)},
		{"mcp-stdio start-up", []string{"mcp-stdio", "--mcp-port", fmt.Sprint(port)}},
	}
	invs = append(invs, topicRemoveDeleteRowsSR()...)
	invs = append(invs, topicAliasRowsSR()...)
	base := baselineSR(t, h.StateDir, invs)

	files := []struct {
		name    string
		fixture func(t *testing.T) testkit.SecretsFixture
	}{
		{"rejected", func(*testing.T) testkit.SecretsFixture {
			return testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}
		}},
		{"rejected at override", func(*testing.T) testkit.SecretsFixture {
			return testkit.SecretsFixture{Variant: testkit.SecretsGroupBits, AtOverride: true}
		}},
		{"insecure", func(t *testing.T) testkit.SecretsFixture {
			return testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretShort)}
		}},
		{"valid", func(*testing.T) testkit.SecretsFixture { return testkit.SecretsFixture{} }},
	}
	for _, f := range files {
		t.Run(f.name, func(t *testing.T) {
			w := writeSecretsSR(t, f.fixture(t))
			if _, err := os.Lstat(w.Path); err != nil {
				t.Fatalf("test-setup: no secrets file at %s: %v", filepath.Base(w.Path), err)
			}
			for _, inv := range invs {
				got := runSR(t, h.StateDir, inv.args)
				if want := base[inv.name]; got != want {
					t.Errorf("%s: outcome differs from the no-file run\n got %+v\nwant %+v", inv.name, got, want)
				}
				for _, msg := range []string{w.Path, config.AdminSecretInsecureMessage} {
					if strings.Contains(got.stdout+got.stderr, msg) {
						t.Errorf("%s: output carries a secrets message (%q)", inv.name, msg)
					}
				}
				assertNoSecretsSR(t, inv.name, got, w)
			}
		})
	}
}
