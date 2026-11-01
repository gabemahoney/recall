package main

// No command other than `recall serve` and the Topic commands reads
// topics.yaml (the Topic commands are the exception, pinned in
// topic_order_test.go). Every other command group names
// behaves identically with no
// topics.yaml, with one that cannot be read and with ones whose content
// is invalid, and leaves the file as it was. Sprint-demo item 1 is the
// status table row: `recall status` answers exactly as before beside an
// invalid file.
//
// # What is exercised
//
// One in-process invocation per command group (Execute under isolate,
// both sidecar endpoints on TestMain's closed pin, stdin at EOF, each run
// bounded by runBounded's deadline), over two state directories at fixed
// paths that every topics.yaml state rebuilds from scratch, so each
// state's runs start from the same data and print the same paths:
//
//   - open mode: one corpus channel loaded by testkit.Load;
//   - a connector deployment: testkit.PreparePosterFilterState, with its
//     connectors.yaml and enforced visibility.yaml, fresh membership and a
//     secrets file holding the run-time admin secret.
//
// The topics.yaml states come from the testkit fixture family, written
// with the fixture's own Write: absent (the baseline), unreadable (a
// directory), and two content-invalid files (a non-positive cap and the
// sum rule). Each row's exit code, stdout and stderr must equal the
// baseline's (a query's --json without its request_id, which is new on
// every call). Status runs as --json in open mode and in the connector
// deployment, as admin and as an accepted caller, and is compared with
// testkit.CheckStatusEquivalence and checked against the testkit top-level
// key sets. Status uses one fixed clock after fixture preparation, so its
// now-relative values stay constant across states despite scheduling delays;
// the open-mode status table is compared byte for byte.
//
// The rows that must start no process and dial nothing:
//
//   - mcp-stdio runs with stdin at EOF on a port nothing listens on: the
//     bridge serves stdio at once and exits at EOF without a tool call,
//     so it dials nothing (runBridgeAtEOF);
//   - supervise runs `supervise run` with no supervisor.yaml under
//     isolate's config home: it refuses with one line before it takes the
//     lock, so nothing is launched;
//   - secrets runs `secrets check-exposure` with RECALL_SECRETS_FILE
//     naming a file that does not exist: it stops with one message before
//     searching anything (with a file present it would call the MCP
//     status tool on a port);
//   - install runs `install visibility-config`, which reads and writes
//     only the state directory.
//
// The connector deployment holds Topic data (the accepted caller's two
// values under one Topic, seeded through core add before every state), so
// the status rows' Topic blocks are non-zero: an owner's figures for the
// accepted caller and admin's totals. They are compared with the rest of
// the status, equal with the file absent, unreadable and invalid (status
// never reads topics.yaml).
//
// Declarations are argv built here, because the in-process seam has no
// surface runner; the admin secret reaches the CLI only through
// `--principal-env`, and no output holds it (testkit.AssertNoSecrets).
//
// Out of scope: serve's own gate (serve_startup_failure_test.go), the
// loader (internal/config) and the one-shot Topic CLI load, which reads
// topics.yaml on every call (topic_order_test.go).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// Generic, test-owned values; none is corpus or fixture content.
const (
	// adminVarOC and callerVarOC are the variables --principal-env names
	// for the admin secret and the accepted caller's poster ID.
	adminVarOC  = "RECALL_TEST_TOPICS_OC_ADMIN"
	callerVarOC = "RECALL_TEST_TOPICS_OC_CALLER"
	// annotateTagOC is the tag the annotate row attaches.
	annotateTagOC = "topics-other-commands"
	// requestIDKeyOC is the --json key of a query's per-call request ID.
	requestIDKeyOC = "request_id"
)

// topicsStatesOC are the topics.yaml states, the baseline first.
func topicsStatesOC() []testkit.TopicsConfigFixture {
	return []testkit.TopicsConfigFixture{
		testkit.TopicsConfigAbsent(),
		testkit.TopicsConfigInvalidUnreadable(),
		testkit.TopicsConfigCE15NonPositive(),
		testkit.TopicsConfigCE15OneByteOver(),
	}
}

// deploymentOC names the state directory a row runs over.
type deploymentOC int

const (
	openOC deploymentOC = iota
	connectorOC
)

// rowOC is one invocation.
type rowOC struct {
	name string
	dep  deploymentOC
	// args builds the argv. stateDir is the row's state directory.
	args func(stateDir string) []string
	// env, when set, is applied with t.Setenv for this row only.
	env map[string]string
	// bridge runs the argv with os.Stdout captured (runBridgeAtEOF).
	bridge bool
	// statusKeys, when set, marks a `status --json` row: its output is
	// compared as a status, and its top-level keys must be these.
	statusKeys []string
	// caller is the caller state the baseline status must report
	// (testkit.StatusCaller*); empty in open mode, which has no caller
	// block.
	caller string
	// topics is the Topic block form the baseline status must carry:
	// "owner" or "admin", empty for none (open mode).
	topics string
	// requestID marks a `query --json` row: its stdout is compared
	// without the request_id, which is new on every call.
	requestID bool
}

// outcomeOC is one row's result.
type outcomeOC struct {
	code           int
	stdout, stderr string
}

// withStateDirOC prefixes argv with --state-dir stateDir.
func withStateDirOC(argv ...string) func(string) []string {
	return func(stateDir string) []string { return append([]string{"--state-dir", stateDir}, argv...) }
}

// declareOC returns the --principal-env declaration naming name.
func declareOC(name string) []string { return []string{"--" + principalEnvFlagName, name} }

// rowsOC are the invocations, one or more per command group.
// Rows that write (annotate, install) come after the reads they could
// affect; every state runs them in this order.
func rowsOC(t *testing.T, st testkit.PosterFilterState, mcpPort int, noSecretsFile string) []rowOC {
	t.Helper()
	itemID := strconv.FormatInt(st.ItemIDs(t, testkit.PosterFilterMessages[:1])[0], 10)
	admin, caller := declareOC(adminVarOC), declareOC(callerVarOC)
	asAdmin := func(argv ...string) func(string) []string { return withStateDirOC(append(argv, admin...)...) }
	return []rowOC{
		{name: "status open mode as admin", dep: openOC,
			args: withStateDirOC(append([]string{"status", "--json"}, admin...)...), statusKeys: testkit.StatusTopLevelKeysOpenMode},
		{name: "status open mode as accepted caller", dep: openOC,
			args: withStateDirOC(append([]string{"status", "--json"}, caller...)...), statusKeys: testkit.StatusTopLevelKeysOpenMode},
		{name: "status open mode table", dep: openOC, args: withStateDirOC("status")},
		{name: "status connector deployment as admin", dep: connectorOC,
			args:       withStateDirOC(append([]string{"status", "--json"}, admin...)...),
			statusKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysAdminTopics, testkit.StatusFieldConnectors), caller: testkit.StatusCallerAdmin, topics: "admin"},
		{name: "status connector deployment as accepted caller", dep: connectorOC,
			args:       withStateDirOC(append([]string{"status", "--json"}, caller...)...),
			statusKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysOwner, testkit.StatusFieldConnectors), caller: testkit.StatusCallerAccepted, topics: "owner"},
		{name: "query open mode", dep: openOC, args: withStateDirOC("query", "--json"), requestID: true},
		{name: "query connector deployment as accepted caller", dep: connectorOC,
			args: withStateDirOC(append([]string{"query", testkit.PosterFilterTokenAll, "--mode", "lexical", "--json"}, caller...)...), requestID: true},
		{name: "poster list", dep: connectorOC, args: asAdmin("poster", "list")},
		{name: "poster get", dep: connectorOC, args: asAdmin("poster", "get", testkit.PosterFilterRenamedBotID)},
		{name: "poster lookup", dep: connectorOC, args: asAdmin("poster", "lookup", testkit.PosterFilterSharedName)},
		{name: "poster conversations", dep: connectorOC, args: asAdmin("poster", "conversations", testkit.PosterFilterCallerOneID)},
		{name: "conversation members", dep: connectorOC,
			args: asAdmin("conversation", "members", testkit.JSONLConversationRef(testkit.PosterFilterConvOne))},
		{name: "annotate", dep: connectorOC, args: asAdmin("annotate", itemID, "--tag", annotateTagOC)},
		{name: "mcp-stdio", dep: openOC, bridge: true,
			args: withStateDirOC("mcp-stdio", "--mcp-port", strconv.Itoa(mcpPort))},
		{name: "supervise run", dep: openOC, args: func(string) []string { return []string{"supervise", "run"} }},
		{name: "secrets check-exposure", dep: connectorOC, args: withStateDirOC("secrets", "check-exposure"),
			env: map[string]string{config.SecretsFileEnvVar: noSecretsFile}},
		{name: "install visibility-config", dep: openOC, args: withStateDirOC(installGroupCmdName, installVisibilityCmdName)},
	}
}

// commandGroupsOC are the command groups other than serve, by the
// first word of their argv; `conversation` is the membership read beside
// `poster conversations`. The `ingest` group went with the legacy Slack
// tail.
var commandGroupsOC = []string{
	"status", "query", "annotate", "poster", "conversation",
	"mcp-stdio", "supervise", "secrets", installGroupCmdName,
}

// assertGroupsCoveredOC fails the setup unless every command group has a
// row and the status rows cover open mode and a connector deployment.
func assertGroupsCoveredOC(t *testing.T, rows []rowOC) {
	t.Helper()
	covered := map[string]bool{}
	statusDeps := map[deploymentOC]bool{}
	for _, r := range rows {
		argv := r.args("")
		if len(argv) > 1 && argv[0] == "--state-dir" {
			argv = argv[2:]
		}
		covered[argv[0]] = true
		if r.statusKeys != nil {
			statusDeps[r.dep] = true
		}
	}
	for _, g := range commandGroupsOC {
		if !covered[g] {
			t.Fatalf("test-setup: no row runs the %q command group", g)
		}
	}
	if !statusDeps[openOC] || !statusDeps[connectorOC] {
		t.Fatalf("test-setup: status rows cover open mode %v, a connector deployment %v; want both", statusDeps[openOC], statusDeps[connectorOC])
	}
}

// topicsFileOC is what a topics.yaml path holds, to show it untouched.
type topicsFileOC struct {
	exists bool
	mode   fs.FileMode
	inode  uint64
	data   string
}

// readTopicsFileOC reads what stateDir's topics.yaml path holds without
// following a symlink.
func readTopicsFileOC(t *testing.T, stateDir string) topicsFileOC {
	t.Helper()
	path := config.TopicsConfigPath(stateDir)
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return topicsFileOC{}
	}
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	f := topicsFileOC{exists: true, mode: info.Mode()}
	if sys, ok := info.Sys().(*syscall.Stat_t); ok {
		f.inode = sys.Ino
	}
	if info.Mode().IsRegular() {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		f.data = string(b)
	} else if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err != nil {
			t.Fatalf("read directory %s: %v", path, err)
		}
		for _, e := range entries {
			f.data += e.Name() + "\n"
		}
	}
	return f
}

// prepareOC prepares the two template state directories once: open
// mode (one corpus channel) and the connector deployment (with its
// connectors.yaml and visibility.yaml). It returns their paths and the
// connector deployment's fixture state.
func prepareOC(t *testing.T, adminSecret testkit.TestSecret) (openTpl, connTpl string, st testkit.PosterFilterState) {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("test-setup: fake concept table: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
	})
	if err := h.Close(); err != nil {
		t.Fatalf("test-setup: close store: %v", err)
	}
	st = testkit.PreparePosterFilterState(t)
	st.Connectors.Write(t, st.StateDir)
	st.Visibility.Write(t, st.StateDir)
	dep, err := core.ResolveTopicDeploymentStateDir(context.Background(), st.StateDir)
	if err != nil {
		t.Fatalf("test-setup: resolve the connector deployment: %v", err)
	}
	dep.AdminSecret = config.ClassifyAdminSecret(adminSecret.Reveal())
	testkit.SeedTopicsThroughCoreStateDir(t, st.StateDir, dep, adminSecret.Reveal(), testkit.PosterFilterCallerOneID,
		[]testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)}})
	return h.StateDir, st.StateDir, st
}

// copyTreeOC replaces dst with a copy of the directory src (directories
// and regular files only, modes kept).
func copyTreeOC(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.RemoveAll(dst); err != nil {
		t.Fatalf("test-setup: remove %s: %v", dst, err)
	}
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		switch {
		case d.IsDir():
			return os.Mkdir(target, info.Mode().Perm())
		case info.Mode().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			return os.WriteFile(target, b, info.Mode().Perm())
		}
		return fmt.Errorf("%s is neither a directory nor a regular file", p)
	})
	if err != nil {
		t.Fatalf("test-setup: copy %s to %s: %v", src, dst, err)
	}
}

// withoutRequestIDOC returns a query's --json output without its
// request_id, which is new on every call, failing t unless the output
// carries one.
func withoutRequestIDOC(t *testing.T, label, stdout string) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(stdout), &m); err != nil {
		t.Fatalf("%s: decode query --json: %v\n%s", label, err, stdout)
	}
	if id, _ := m[requestIDKeyOC].(string); id == "" {
		t.Fatalf("%s: query --json has no %s:\n%s", label, requestIDKeyOC, stdout)
	}
	delete(m, requestIDKeyOC)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("%s: encode query --json: %v", label, err)
	}
	return string(b)
}

// statusOC decodes a `status --json` outcome and its top-level keys.
func statusOC(t *testing.T, label string, o outcomeOC) (availability.Status, []string) {
	t.Helper()
	var s availability.Status
	if err := json.Unmarshal([]byte(o.stdout), &s); err != nil {
		t.Fatalf("%s: decode status --json: %v\n%s", label, err, o.stdout)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(o.stdout), &m); err != nil {
		t.Fatalf("%s: decode status --json into map: %v\n%s", label, err, o.stdout)
	}
	return s, sortedKeys(m)
}

// callerStateOC is s's caller state, empty when s has no caller block.
func callerStateOC(s availability.Status) string {
	if s.Caller == nil {
		return ""
	}
	return s.Caller.State.String()
}

// TestTopicsConfig_OtherCommandsIgnoreIt: every command group other than
// serve gives the same exit code, stdout and stderr with an absent, an
// unreadable and a content-invalid topics.yaml, and leaves the file as
// it was.
//
// Serial: it sets the environment with t.Setenv, and the mcp-stdio row
// swaps os.Stdin and os.Stdout; the status rows share a fixed statusClock.
func TestTopicsConfig_OtherCommandsIgnoreIt(t *testing.T) {
	isolate(t)
	w := writeSecretsSR(t, testkit.SecretsFixture{})
	t.Setenv(adminVarOC, w.AdminSecret.Reveal())
	t.Setenv(callerVarOC, testkit.PosterFilterCallerOneID)

	openTpl, connTpl, st := prepareOC(t, w.AdminSecret)
	// Hold status ages constant across states, regardless of scheduling delays.
	// Offset from wall time to catch disconnected clock wiring without a sleep;
	// one hour stays within the fixture's 24-hour membership freshness window.
	previousClock := statusClock
	now := time.Now().Add(time.Hour)
	statusClock = testkit.NewTestClock(now)
	t.Cleanup(func() { statusClock = previousClock })
	base := t.TempDir()
	openDir, connDir := filepath.Join(base, "open"), filepath.Join(base, "connector")
	rows := rowsOC(t, st, testkit.ReserveClosedPort(t), filepath.Join(base, "no-secrets-file"))
	assertGroupsCoveredOC(t, rows)

	states := topicsStatesOC()
	// outcomes[state][row]
	outcomes := make([][]outcomeOC, len(states))
	for i, f := range states {
		t.Run(f.Name, func(t *testing.T) {
			copyTreeOC(t, openTpl, openDir)
			copyTreeOC(t, connTpl, connDir)
			dirs := map[deploymentOC]string{openOC: openDir, connectorOC: connDir}
			before := map[deploymentOC]topicsFileOC{}
			for dep, dir := range dirs {
				f.Write(t, dir)
				before[dep] = readTopicsFileOC(t, dir)
				if before[dep].exists == f.Absent {
					t.Fatalf("test-setup: topics.yaml exists %v under %s, want %v", before[dep].exists, dir, !f.Absent)
				}
			}
			outcomes[i] = make([]outcomeOC, len(rows))
			for j, r := range rows {
				t.Run(r.name, func(t *testing.T) {
					for name, value := range r.env {
						t.Setenv(name, value)
					}
					args := r.args(dirs[r.dep])
					var o outcomeOC
					if r.bridge {
						b := runBridgeAtEOF(t, args...)
						o = outcomeOC{b.code, b.stdout, b.stderr}
					} else {
						o.code, o.stdout, o.stderr = runBounded(t, args...)
					}
					testkit.AssertNoSecrets(t, "stdout", []byte(o.stdout), w.AdminSecret)
					testkit.AssertNoSecrets(t, "stderr", []byte(o.stderr), w.AdminSecret)
					outcomes[i][j] = o
				})
			}
			for dep, dir := range dirs {
				if after := readTopicsFileOC(t, dir); after != before[dep] {
					t.Errorf("topics.yaml under %s changed: before %+v, after %+v", dir, before[dep], after)
				}
			}
		})
	}
	if t.Failed() {
		return
	}

	baseline := outcomes[0]
	for j, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.statusKeys != nil {
				if baseline[j].code != 0 {
					t.Fatalf("test-setup: baseline status exit %d, stderr %q", baseline[j].code, baseline[j].stderr)
				}
				s, keys := statusOC(t, states[0].Name, baseline[j])
				if want := sortedCopy(r.statusKeys); !reflect.DeepEqual(keys, want) {
					t.Fatalf("test-setup: baseline status top-level keys = %v, want %v", keys, want)
				}
				if got := callerStateOC(s); got != r.caller {
					t.Fatalf("test-setup: baseline status caller state %q, want %q", got, r.caller)
				}
				if r.dep == connectorOC && len(s.Conversations) == 0 {
					t.Fatal("status has no conversations, want the fixture's fresh memberships")
				}
				for _, c := range s.Conversations {
					if c.Snapshot.LastSuccessfulAt == nil || c.Snapshot.AgeSeconds == nil {
						t.Fatalf("conversation %s: missing successful snapshot timestamp or age", c.Ref)
					}
					if want := int64(now.Sub(*c.Snapshot.LastSuccessfulAt) / time.Second); *c.Snapshot.AgeSeconds != want {
						t.Errorf("conversation %s: snapshot age %d, want %d at the fixed status clock", c.Ref, *c.Snapshot.AgeSeconds, want)
					}
				}
				switch tb := s.Topics; r.topics {
				case "owner":
					if tb == nil || tb.Owner == nil || tb.Owner.TopicsUsed != 1 || tb.Owner.ValuesUsed != 2 || tb.Owner.BytesUsed == 0 || tb.Owner.NotYetSearchable != 2 {
						t.Fatalf("test-setup: baseline owner status Topic block %+v, want the seeded Topic's non-zero figures", tb)
					}
				case "admin":
					if tb == nil || tb.Admin == nil || tb.Admin.Pending != 2 || tb.Admin.Failed != 0 {
						t.Fatalf("test-setup: baseline admin status Topic block %+v, want the seeded values pending", tb)
					}
				default:
					if tb != nil {
						t.Fatalf("test-setup: baseline status carries a Topic block %+v, want none", tb)
					}
				}
			}
			for i, f := range states[1:] {
				got := outcomes[i+1][j]
				want := baseline[j]
				if r.requestID {
					got.stdout = withoutRequestIDOC(t, f.Name, got.stdout)
					want.stdout = withoutRequestIDOC(t, states[0].Name, want.stdout)
				}
				if r.statusKeys == nil {
					if got != want {
						t.Errorf("with topics.yaml %s: exit %d, stdout %q, stderr %q\nwant the %s run's exit %d, stdout %q, stderr %q",
							f.Name, got.code, got.stdout, got.stderr, states[0].Name, want.code, want.stdout, want.stderr)
					}
					continue
				}
				if got.code != baseline[j].code || got.stderr != baseline[j].stderr {
					t.Errorf("with topics.yaml %s: exit %d, stderr %q; want the %s run's exit %d, stderr %q",
						f.Name, got.code, got.stderr, states[0].Name, baseline[j].code, baseline[j].stderr)
					continue
				}
				bs, _ := statusOC(t, states[0].Name, baseline[j])
				gs, keys := statusOC(t, f.Name, got)
				if want := sortedCopy(r.statusKeys); !reflect.DeepEqual(keys, want) {
					t.Errorf("with topics.yaml %s: status top-level keys = %v, want %v", f.Name, keys, want)
				}
				if err := testkit.CheckStatusEquivalence(map[string]availability.Status{states[0].Name: bs, f.Name: gs}); err != nil {
					t.Errorf("with topics.yaml %s: status differs from the %s run: %v", f.Name, states[0].Name, err)
				}
			}
		})
	}
}
