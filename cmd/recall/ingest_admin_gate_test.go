package main

// The admin gate on `recall ingest …` (SR-12.6, Epic 14 AC 3), driven
// in-process through Execute under isolate().
//
// Every state directory holds legacy Slack items (two in the forget
// target conversation, one in a control conversation) with chunks,
// annotations on the target items and a legacy backfill HWM file. The
// connector states add instance data from an in-process JSONL connector
// cycle (testkit.Load with Options.JSONL); the last config-error state
// holds legacy data only. The config files come from the testkit
// connectors and visibility builders. A valid secrets file
// (testkit.WriteSecretsFile) holds the run-time admin secret, so the
// gate always has an admin to compare with.
//
// Covered:
//
//   - caller by state: in a connector deployment (enforced with the
//     latch set or not yet set, disabled, visibility.yaml missing) and
//     under a config error (invalid connectors.yaml, invalid
//     visibility.yaml, a cross-file invalid pair, connectors.yaml
//     missing over instance data, and an invalid file in a state
//     directory whose latch was never set), `recall ingest slack forget`
//     run by an undeclared caller, an unknown poster ID, the AC 3
//     placeholder poster, a wrong admin secret or an accepted bot (by
//     `--principal` and by `--principal-env`) exits non-zero with stderr
//     exactly `recall: admin caller required`, empty stdout and the
//     persisted state unchanged: item, chunk, annotation and
//     invocation-log row counts, the legacy HWM file and the latch.
//     Admin proceeds: the forget runs and removes the target items;
//   - the command-tree walk: every runnable command under `ingest` in
//     the wired tree (no hardcoded list) refuses every non-admin caller
//     in an enforced deployment, changing nothing;
//   - open mode: every caller declaration, admin included, is accepted
//     and ignored; the forget's outcome and the state it leaves are the
//     undeclared run's.
//
// Declarations are argv built here, because the in-process seam has no
// surface runner. The admin secret reaches the CLI only through
// `--principal-env`; a wrong secret is a run-time value passed with
// `--principal`. No output holds either (testkit.AssertNoSecrets).
//
// Not here: the secrets file's message lines ahead of the refusal and open-mode byte
// identity with and without a secrets file (secrets_readers_test.go),
// the flag surface in open mode on an empty state directory
// (principal_flags_test.go), the cli_parse class of a missing positional
// (rejection_classify_test.go), the no-PersistentPreRun rule
// (persistentprerun_guard_test.go), installAdminGate over a synthetic
// tree (admingate_test.go), the core rule by deployment kind
// (internal/core/operator_test.go), and admin forget acting on legacy
// items only (test/acceptance/slack_forget_test.go).

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Generic, test-owned values; none is corpus or JSONL fixture content.
const (
	// adminVarIG and botVarIG are the variables --principal-env names
	// for the admin secret and the accepted bot's poster ID.
	adminVarIG = "RECALL_TEST_INGEST_GATE_ADMIN"
	botVarIG   = "RECALL_TEST_INGEST_GATE_BOT"
	// legacyTagIG is the tag annotated on the target legacy items.
	legacyTagIG = "ingest-gate"
)

// refusalIG is the gate's whole stderr for a refused caller.
const refusalIG = "recall: " + core.RefusalAdminCallerRequired + "\n"

// legacyEpochIG is the first legacy item's timestamp.
var legacyEpochIG = time.Date(2027, 4, 1, 9, 0, 0, 0, time.UTC)

// legacyItemIG is one seeded legacy Slack item.
type legacyItemIG struct{ scope, externalID, text string }

// legacyItemsIG are the seeded legacy items: two in the forget target
// (testkit.ContractConversationNative), one in a control conversation.
var legacyItemsIG = []legacyItemIG{
	{testkit.ContractConversationNative, "ingest-gate-legacy-1", "ingest gate legacy message one"},
	{testkit.ContractConversationNative, "ingest-gate-legacy-2", "ingest gate legacy message two"},
	{testkit.ContractConversationNativeOther, "ingest-gate-legacy-3", "ingest gate legacy control message"},
}

// legacyTargetIG is how many seeded legacy items the forget target holds.
const legacyTargetIG = 2

// seedIG prepares a state directory holding the legacy items, their
// chunks and annotations and a legacy HWM file. With instanceData it
// also holds JSONL instance data and returns the JSONL source path;
// without it the rest is one corpus channel. With latch it sets the
// enforcement latch by resolving the deployment once with a valid
// connectors.yaml (which the caller then replaces).
func seedIG(t *testing.T, instanceData, latch bool) (stateDir, jsonlPath string) {
	t.Helper()
	ctx := context.Background()
	stateDir = t.TempDir()
	chunker := &testkit.ChunkerOptions{Kind: testkit.LLMFake, FakeOptions: testkit.StandupSummaryFakeOptions()}
	var h *testkit.Handle
	if instanceData {
		h = testkit.Load(t, testkit.Options{
			StateDir: stateDir,
			JSONL:    &testkit.JSONLOptions{Instance: testkit.ConnectorsInstanceWork},
			Chunker:  chunker,
		})
		jsonlPath = h.JSONL.Path
	} else {
		ct, err := testkit.NewFakeConceptTable()
		if err != nil {
			t.Fatalf("test-setup: fake concept table: %v", err)
		}
		h = testkit.Load(t, testkit.Options{
			StateDir: stateDir,
			Channels: []string{testkit.ChannelRecallStandup},
			Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
			Chunker:  chunker,
		})
	}
	for i, it := range legacyItemsIG {
		if err := h.Sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source:     slack.Source,
			ExternalID: it.externalID,
			Scope:      it.scope,
			Timestamp:  legacyEpochIG.Add(time.Duration(i) * 3 * time.Minute),
			Author:     testkit.ContractPosterNative,
			Text:       it.text,
		}}); err != nil {
			t.Fatalf("test-setup: emit legacy item: %v", err)
		}
	}
	testkit.DrainChunkQueue(t, h)
	for _, it := range legacyItemsIG[:legacyTargetIG] {
		if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
			Ref:  core.ItemRefByExternal(slack.Source, it.externalID),
			Tags: []string{legacyTagIG},
		}, testkit.OpenVisibility); err != nil {
			t.Fatalf("test-setup: annotate legacy item: %v", err)
		}
	}
	marks, err := backfill.LoadMarks(filepath.Join(stateDir, backfill.StagingDirName))
	if err != nil {
		t.Fatalf("test-setup: load HWM marks: %v", err)
	}
	for i, scope := range []string{testkit.ContractConversationNative, testkit.ContractConversationNativeOther} {
		if err := marks.Set(scope, legacyEpochIG.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatalf("test-setup: set HWM mark: %v", err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatalf("test-setup: close store: %v", err)
	}
	if latch {
		testkit.ConnectorsSingle(jsonlPath).Write(t, stateDir)
		testkit.VisibilityEnforced().Write(t, stateDir)
		if _, err := core.ResolveDeploymentStateDir(ctx, stateDir); err != nil {
			t.Fatalf("test-setup: resolve deployment to set the latch: %v", err)
		}
	}
	return stateDir, jsonlPath
}

// persistedIG is the state a refused call must leave unchanged.
type persistedIG struct {
	items, chunks, annotations, invocationRows int
	hwm                                        string
	latch                                      bool
}

// readPersistedIG reads stateDir's persisted state read-only.
func readPersistedIG(t *testing.T, stateDir string) persistedIG {
	t.Helper()
	ctx := context.Background()
	s, err := store.OpenReadOnly(stateDir)
	if err != nil {
		t.Fatalf("open store read-only: %v", err)
	}
	defer func() { _ = s.Close() }()
	var p persistedIG
	for table, dst := range map[string]*int{"items": &p.items, "chunks": &p.chunks, "annotations": &p.annotations} {
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(dst); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
	}
	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read invocation log: %v", err)
	}
	p.invocationRows = len(rows)
	hwm, err := os.ReadFile(filepath.Join(stateDir, backfill.StagingDirName, backfill.HWMFileName))
	if err != nil {
		t.Fatalf("read legacy HWM file: %v", err)
	}
	p.hwm = string(hwm)
	latch, err := core.EnforcementLatchStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read latch: %v", err)
	}
	p.latch = latch.Set
	return p
}

// assertSeededIG fails the test setup unless p holds the seeded legacy
// data.
func assertSeededIG(t *testing.T, p persistedIG) {
	t.Helper()
	if p.items < len(legacyItemsIG) || p.chunks == 0 || p.annotations < legacyTargetIG || p.hwm == "" {
		t.Fatalf("test-setup: seeded state %+v lacks the legacy items, chunks, annotations or HWM file", p)
	}
}

// callerIG is one caller declaration.
type callerIG struct {
	name    string
	admin   bool
	declare []string
}

// callersIG are the callers, admin last: its forget changes the state.
// It sets the variables the --principal-env forms name.
func callersIG(t *testing.T, w *testkit.WrittenSecrets, wrong testkit.TestSecret) []callerIG {
	t.Helper()
	t.Setenv(adminVarIG, w.AdminSecret.Reveal())
	t.Setenv(botVarIG, testkit.RosterBotFresh.Poster)
	literal := func(v string) []string { return []string{"--" + principalFlagName, v} }
	env := func(name string) []string { return []string{"--" + principalEnvFlagName, name} }
	return []callerIG{
		{name: "undeclared"},
		{name: "unknown poster ID", declare: literal(testkit.CallerUnknownPosterID)},
		{name: "AC 3 placeholder poster", declare: literal(testkit.ContractPosterID)},
		{name: "wrong admin secret", declare: literal(wrong.Reveal())},
		{name: "accepted bot by --principal", declare: literal(testkit.RosterBotFresh.Poster)},
		{name: "accepted bot by --principal-env", declare: env(botVarIG)},
		{name: "admin", admin: true, declare: env(adminVarIG)},
	}
}

// secretsIG writes the valid secrets file and returns it with a wrong
// secret.
func secretsIG(t *testing.T) (*testkit.WrittenSecrets, testkit.TestSecret) {
	t.Helper()
	w := writeSecretsSR(t, testkit.SecretsFixture{})
	return w, testkit.NewWrongSecret(t, w.AdminSecret)
}

// forgetIG runs `recall --state-dir stateDir ingest slack forget
// <target> <declare...>`, the AC 3 argv shape.
func forgetIG(t *testing.T, stateDir string, declare []string) (int, string, string) {
	t.Helper()
	args := []string{"--state-dir", stateDir, "ingest", "slack", "forget", testkit.ContractConversationNative}
	return run(t, append(args, declare...)...)
}

// assertRefusedIG checks one refused call: the fixed refusal, nothing on
// stdout, no secret in either stream, and before unchanged.
func assertRefusedIG(t *testing.T, stateDir string, before persistedIG, code int, stdout, stderr string, secrets ...testkit.TestSecret) {
	t.Helper()
	testkit.AssertNoSecrets(t, "stdout", []byte(stdout), secrets...)
	testkit.AssertNoSecrets(t, "stderr", []byte(stderr), secrets...)
	if code == 0 {
		t.Errorf("exit 0, want non-zero")
	}
	if stderr != refusalIG {
		t.Errorf("stderr = %q, want %q", stderr, refusalIG)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want empty", stdout)
	}
	if after := readPersistedIG(t, stateDir); after != before {
		t.Errorf("persisted state changed\nbefore %+v\nafter  %+v", before, after)
	}
}

// stateIG is one deployment state of a seeded state directory.
type stateIG struct {
	name                string
	instanceData, latch bool
	// write writes the state's config files over the seed.
	write func(t *testing.T, stateDir, jsonlPath string)
	// mode is the mode the state resolves to; visibilityMissing is the
	// "visibility config missing" condition.
	mode              string
	visibilityMissing bool
}

// filesIG writes a connectors.yaml and a visibility.yaml.
func filesIG(conn func(jsonlPath string) testkit.ConnectorsFixture, vis testkit.VisibilityFixture) func(*testing.T, string, string) {
	return func(t *testing.T, stateDir, jsonlPath string) {
		conn(jsonlPath).Write(t, stateDir)
		vis.Write(t, stateDir)
	}
}

// constIG adapts a connectors builder that takes no source path.
func constIG(f func() testkit.ConnectorsFixture) func(string) testkit.ConnectorsFixture {
	return func(string) testkit.ConnectorsFixture { return f() }
}

// statesIG are the connector-deployment and config-error states.
func statesIG() []stateIG {
	return []stateIG{
		{name: "enforced", instanceData: true, latch: true, mode: testkit.StatusModeEnforced,
			write: filesIG(testkit.ConnectorsSingle, testkit.VisibilityEnforced())},
		{name: "enforced, latch not yet set", instanceData: true, mode: testkit.StatusModeEnforced,
			write: filesIG(testkit.ConnectorsSingle, testkit.VisibilityEnforced())},
		{name: "disabled", instanceData: true, latch: true, mode: testkit.StatusModeDisabled,
			write: filesIG(testkit.ConnectorsSingle, testkit.VisibilityDisabled())},
		{name: "visibility.yaml missing", instanceData: true, latch: true, mode: testkit.StatusModeEnforced, visibilityMissing: true,
			write: filesIG(testkit.ConnectorsSingle, testkit.VisibilityAbsent())},
		{name: "connectors.yaml invalid", instanceData: true, latch: true, mode: testkit.StatusModeUndetermined,
			write: filesIG(constIG(testkit.ConnectorsInvalidUnknownKey), testkit.VisibilityEnforced())},
		{name: "visibility.yaml invalid", instanceData: true, latch: true, mode: testkit.StatusModeUndetermined,
			write: filesIG(testkit.ConnectorsSingle, testkit.VisibilityInvalidUnknownKey())},
		{name: "cross-file invalid pair", instanceData: true, latch: true, mode: testkit.StatusModeUndetermined,
			write: func(t *testing.T, stateDir, _ string) { testkit.ConfigPairCycleOverMaxAge().Write(t, stateDir) }},
		{name: "connectors.yaml missing over instance data", instanceData: true, mode: testkit.StatusModeUndetermined,
			write: filesIG(constIG(testkit.ConnectorsAbsent), testkit.VisibilityEnforced())},
		{name: "invalid config file, no latch set", mode: testkit.StatusModeUndetermined,
			write: filesIG(constIG(testkit.ConnectorsAbsent), testkit.VisibilityInvalidUnknownKey())},
	}
}

// prepareIG seeds st and writes its config files, failing the setup
// unless the directory resolves to st's mode and latch.
func prepareIG(t *testing.T, st stateIG) string {
	t.Helper()
	stateDir, jsonlPath := seedIG(t, st.instanceData, st.latch)
	st.write(t, stateDir, jsonlPath)
	d, err := core.ResolveDeploymentStateDirReadOnly(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("test-setup: resolve deployment: %v", err)
	}
	if got := d.Mode().String(); got != st.mode || d.VisibilityConfigMissing != st.visibilityMissing {
		t.Fatalf("test-setup: mode %q, visibility config missing %v; want %q, %v", got, d.VisibilityConfigMissing, st.mode, st.visibilityMissing)
	}
	p := readPersistedIG(t, stateDir)
	assertSeededIG(t, p)
	if p.latch != st.latch {
		t.Fatalf("test-setup: latch set %v, want %v", p.latch, st.latch)
	}
	return stateDir
}

// TestIngestAdminGate_CallerByState: in every connector deployment and
// config-error state only admin may run `recall ingest slack forget`;
// every other caller gets "admin caller required" with nothing printed
// on stdout or changed.
func TestIngestAdminGate_CallerByState(t *testing.T) {
	isolate(t)
	w, wrong := secretsIG(t)
	callers := callersIG(t, w, wrong)

	for _, st := range statesIG() {
		t.Run(st.name, func(t *testing.T) {
			stateDir := prepareIG(t, st)
			for _, c := range callers {
				t.Run(c.name, func(t *testing.T) {
					before := readPersistedIG(t, stateDir)
					code, stdout, stderr := forgetIG(t, stateDir, c.declare)
					if !c.admin {
						assertRefusedIG(t, stateDir, before, code, stdout, stderr, w.AdminSecret, wrong)
						return
					}
					testkit.AssertNoSecrets(t, "admin output", []byte(stdout+stderr), w.AdminSecret, wrong)
					if code != 0 || stderr != "" || stdout == "" {
						t.Fatalf("admin forget: exit %d, stdout %q, stderr %q; want 0, a report and no stderr", code, stdout, stderr)
					}
					if after := readPersistedIG(t, stateDir); after.items != before.items-legacyTargetIG {
						t.Errorf("admin forget left %d items, want %d (the target's %d removed)", after.items, before.items-legacyTargetIG, legacyTargetIG)
					}
				})
			}
		})
	}
}

// runnableIngestLeavesIG returns every runnable command under `ingest`
// in the wired command tree.
func runnableIngestLeavesIG(t *testing.T) []*cobra.Command {
	t.Helper()
	root := newRootCmd(nil, nil)
	var ingestCmd *cobra.Command
	for _, c := range root.Commands() {
		if c.Name() == "ingest" {
			ingestCmd = c
		}
	}
	if ingestCmd == nil {
		t.Fatalf("test-setup: the wired tree has no ingest command")
	}
	var leaves []*cobra.Command
	walkCommandTree(ingestCmd, func(c *cobra.Command) {
		if c.Runnable() {
			leaves = append(leaves, c)
		}
	})
	if len(leaves) == 0 {
		t.Fatalf("test-setup: no runnable command under ingest")
	}
	return leaves
}

// leafArgvIG is leaf's argv after the root: its path and the fewest
// positional arguments (each the forget target) its Args accept. It
// fails the setup for a leaf with a required flag, which the walk does
// not know how to fill.
func leafArgvIG(t *testing.T, leaf *cobra.Command) []string {
	t.Helper()
	leaf.Flags().VisitAll(func(f *pflag.Flag) {
		if _, ok := f.Annotations[cobra.BashCompOneRequiredFlag]; ok {
			t.Fatalf("test-setup: %s has required flag --%s; extend leafArgvIG", leaf.CommandPath(), f.Name)
		}
	})
	argv := strings.Fields(leaf.CommandPath())[1:]
	for n := 0; n <= 3; n++ {
		pos := make([]string, n)
		for i := range pos {
			pos[i] = testkit.ContractConversationNative
		}
		if err := leaf.ValidateArgs(pos); err == nil {
			return append(argv, pos...)
		}
	}
	t.Fatalf("test-setup: %s accepts no positional count up to 3", leaf.CommandPath())
	return nil
}

// TestIngestAdminGate_EveryIngestLeafRefusesNonAdmin walks the wired
// tree, so a leaf added under `ingest` later is covered with no change
// here: each refuses every non-admin caller in an enforced deployment.
func TestIngestAdminGate_EveryIngestLeafRefusesNonAdmin(t *testing.T) {
	isolate(t)
	w, wrong := secretsIG(t)
	stateDir := prepareIG(t, statesIG()[0])

	for _, leaf := range runnableIngestLeavesIG(t) {
		argv := leafArgvIG(t, leaf)
		t.Run(leaf.CommandPath(), func(t *testing.T) {
			for _, c := range callersIG(t, w, wrong) {
				if c.admin {
					continue
				}
				t.Run(c.name, func(t *testing.T) {
					before := readPersistedIG(t, stateDir)
					args := append(append([]string{"--state-dir", stateDir}, argv...), c.declare...)
					code, stdout, stderr := run(t, args...)
					assertRefusedIG(t, stateDir, before, code, stdout, stderr, w.AdminSecret, wrong)
				})
			}
		})
	}
}

// TestIngestAdminGate_OpenModeIgnoresCallerFlags: in open mode every
// declaration is accepted and ignored. Each caller forgets in its own
// fresh legacy-only state directory; its outcome and the state it leaves
// are the undeclared caller's.
func TestIngestAdminGate_OpenModeIgnoresCallerFlags(t *testing.T) {
	isolate(t)
	w, wrong := secretsIG(t)
	callers := callersIG(t, w, wrong)

	type resultIG struct {
		code           int
		stdout, stderr string
		before, after  persistedIG
	}
	forgetOpen := func(t *testing.T, declare []string) resultIG {
		t.Helper()
		stateDir, _ := seedIG(t, false, false)
		d, err := core.ResolveDeploymentStateDirReadOnly(context.Background(), stateDir)
		if err != nil || d.Kind != core.DeploymentOpen {
			t.Fatalf("test-setup: deployment kind %v (err %v), want open", d.Kind, err)
		}
		r := resultIG{before: readPersistedIG(t, stateDir)}
		assertSeededIG(t, r.before)
		r.code, r.stdout, r.stderr = forgetIG(t, stateDir, declare)
		r.after = readPersistedIG(t, stateDir)
		return r
	}

	base := forgetOpen(t, nil)
	if base.code != 0 || base.after.items != base.before.items-legacyTargetIG {
		t.Fatalf("test-setup: undeclared open-mode forget: exit %d, items %d -> %d, stderr %q; want 0 and the target's %d removed",
			base.code, base.before.items, base.after.items, base.stderr, legacyTargetIG)
	}
	for _, c := range callers[1:] {
		t.Run(c.name, func(t *testing.T) {
			got := forgetOpen(t, c.declare)
			testkit.AssertNoSecrets(t, "output", []byte(got.stdout+got.stderr), w.AdminSecret, wrong)
			if got != base {
				t.Errorf("outcome differs from the undeclared run\n got %+v\nwant %+v", got, base)
			}
		})
	}
}
