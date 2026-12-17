package testkit

// The visibility matrix harness: a JSONL-only connector
// deployment, with no network, served by the real `recall serve` and
// read through the real CLI and MCP, for the end-to-end visibility
// matrix in test/acceptance/visibility_matrix_test.go.
//
// # Scope
//
// This harness covers the message read paths of the matrix:
// queries in every mode (browse, lexical, semantic, hybrid, both chunk
// legs), fetch, pagination and cursor replay, annotate by internal and by
// external ID, poster reads, status, refusal texts, JSONL scripts
// between queries, stale membership, and restarts after a config file
// changed. It also covers status rows and membership reads
// (the poster runners' PosterOpConversations and PosterOpMembers,
// through Posters, PosterOn and PosterPages, with the expectations of
// membership_expectations.go); it grows here, additively.
//
// # Setup
//
// StartVisibilityMatrix prepares a state directory and starts serve on
// it. The prepared directory is the JSONL main fixture loaded as
// instance JSONLInstance by one in-process cycle, every admin-only
// population added (AllAdminOnlyPopulations), and every queue drained
// with the existing fakes (JSONLHarness.DrainQueues). It is built once
// per test process, under the first caller's testing.TB, and kept in
// memory as file bytes; each deployment writes a copy into its own
// tb.TempDir(), so no directory outlives the test that owns it and no
// deployment re-ingests or re-drains anything.
//
// Every deployment owns, besides its state directory: the JSONL source
// file its connectors.yaml names (in its own tb.TempDir()), a secrets
// file holding a run-time admin secret (WriteSecretsFile, outside the
// state directory), a fake llama-server (StartFakeLlamaServer) for the
// chunker endpoint, and the serve process. The embedder is the fake tier
// sanitisedServeEnv primes. Serve runs ConnectorsSingleCycle at
// ConnectorsServeCycleInterval. Nothing is
// shared between two deployments, so callers run with t.Parallel().
//
// Every child, serve or CLI, gets sanitisedServeEnv plus MatrixDeployment.Env, so no child reads a developer's secrets file, supervisor config
// or state directory. SetEnv adds entries (a down embedder or chunker
// endpoint, say) while serve is stopped.
//
// A status deployment (StartStatusDeployment, status_fixture.go) is a
// MatrixDeployment over a different prepared directory: the status
// fixture's conversation states, its instance disabled so serve runs no
// cycle (Connectors and Start follow that). Everything below applies to it
// unless it says otherwise.
//
// # Membership freshness
//
// The prepared snapshots are stamped by the in-process cycle with the
// JSONL harness's clock, ContractEpoch, so against serve's wall clock
// (core.WallClock) they are older than any membership_max_age:
//
//   - MatrixMembershipFresh (the default): the source file is in place
//     and Start waits for serve's first successful cycle after it
//     started, which re-snapshots every conversation the source declares
//     at wall time. Only JSONLNeverSnapshottedConversation (not in the
//     source) stays never snapshotted.
//   - MatrixMembershipStale: the source file is absent when serve
//     starts, so every cycle fails with source_unavailable and refreshes
//     no successful snapshot: each keeps its ContractEpoch success stamp,
//     stale without any real-time wait. Start waits for this serve's first
//     failed cycle to finish writing membership attempts and health, on
//     every start. The source stays absent for the deployment's life.
//
// # Scenario steps
//
// AppendScript appends JSONL scripts (JSONLScriptJoin, JSONLScriptLeave,
// JSONLScriptRename, JSONLScriptGoingGone, ...) to the source and waits,
// by bounded polling of status, for a successful cycle that started
// after the append (WaitNextCycle); never a fixed sleep.
// AppendMalformedRecord appends a record the connector refuses (one
// whose conversation or message ID contains ':', say) and waits for
// status to report malformed_source at its line; RepairSource rewrites
// the source without every such record and waits for the next
// successful cycle.
//
// # Restarts
//
// Stop, then SetVisibility / SetConnectors (any fixture: absent,
// invalid, replaced; ConnectorsAbsent over the instance data the
// prepared database holds is the missing-connectors.yaml case), then
// Start for a config serve accepts or StartExpectingRefusal for one it
// refuses. The CLI harness (MatrixDeployment.CLI) works with serve
// stopped, so CLI reads, poster reads and status run between the two.
//
// # Callers
//
// Caller maps a CallerRosterEntry to its declaration: a poster ID as
// CallerLiteral, nothing, the run-time admin secret through a
// run-time-named variable (CallerEnv; never on argv), or the run-time
// wrong secret (CallerLiteral, as the roster allows). MatrixRosterGroups
// partitions roster entries into the fewest deployments whose merged
// visibility.yaml gives every entry exactly its own VisibilitySpec, one
// deployment per group.
//
// # Results
//
// Query, FetchOn, Annotate, Posters, Topic and Status run on the CLI always
// and over MCP while serve runs, keyed by StatusSurfaceCLI and StatusSurfaceMCP.
// PosterOn runs a poster request on one named surface, and PosterPages
// walks a paged poster read (a membership read's chain, say) by its
// cursors, page after page on the surfaces given in turn.
// MatrixOutcome keeps the raw CLI outcome and MCP result (unredacted, as
// CLIOutcome is) beside the decoded page or the bare refusal text.
// Harness failures (a child that cannot run, a page that does not
// decode, a wait that times out) fail tb; a refusal is an outcome.
//
// The harness's one distinctive literal (the admin variable's name
// prefix) is registered in the deny-set
// (AllVisibilityMatrixLiterals, see lint_test.go).

import (
	"bytes"
	"cmp"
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
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
)

// Bounds of the harness's waits.
const (
	// MatrixWaitTimeout bounds one wait on status (a cycle, a connector
	// state).
	MatrixWaitTimeout = 45 * time.Second

	// MatrixServeExitTimeout bounds StartExpectingRefusal's wait for
	// serve to exit.
	MatrixServeExitTimeout = 30 * time.Second

	// matrixPollInterval is the pause between two status polls.
	matrixPollInterval = 100 * time.Millisecond

	// matrixMaxPages caps QueryPages when the caller passes no cap.
	matrixMaxPages = 64
)

// matrixCallerVarPrefix is the prefix of the run-time-named variable the
// admin secret is declared through.
const matrixCallerVarPrefix = "RECALL_TEST_MATRIX_CALLER_"

// AllVisibilityMatrixLiterals enumerates the harness's distinctive
// literals for the deny-set.
var AllVisibilityMatrixLiterals = []string{matrixCallerVarPrefix}

// MatrixModes are the four query modes, in the order the matrix crosses
// them.
var MatrixModes = []coretype.RetrievalMode{
	coretype.RetrievalModeBrowse,
	coretype.RetrievalModeLexical,
	coretype.RetrievalModeSemantic,
	coretype.RetrievalModeHybrid,
}

// MatrixMembership is how fresh the membership snapshots are when serve
// starts (see the file comment).
type MatrixMembership int

const (
	// MatrixMembershipFresh: the source is in place; Start waits for
	// serve's first successful cycle, which re-snapshots at wall time.
	MatrixMembershipFresh MatrixMembership = iota
	// MatrixMembershipStale: the source is absent; every snapshot keeps
	// the prepared ContractEpoch stamp and serve cannot refresh it.
	MatrixMembershipStale
)

// String names the freshness, for subtest names.
func (m MatrixMembership) String() string {
	if m == MatrixMembershipStale {
		return "stale"
	}
	return "fresh"
}

// VisibilityMatrixScenario is the visibility.yaml of the scenario
// deployments (join, leave, rename, gone): enforced, the human listed in
// human_callers so the DM is readable by both its members, every other
// key at its default.
func VisibilityMatrixScenario() VisibilityFixture {
	return VisibilityPresent("matrix-scenario", VisibilitySpec{HumanCallers: []string{JSONLPosterID(JSONLHuman)}})
}

// MatrixOptions configures StartVisibilityMatrix. The zero value is a
// fresh deployment under VisibilityMatrixScenario with the query log
// off, serve started.
type MatrixOptions struct {
	// Visibility is the visibility.yaml written before the first start.
	// Nil means VisibilityMatrixScenario.
	Visibility *VisibilityFixture

	// TopicsConfig, when non-nil, is the topics.yaml fixture (see
	// topics_config_fixture.go) written into the state directory before
	// the first start, with NoStart too, replacing whatever is there (an
	// Absent fixture removes it, writing nothing). Nil leaves the state
	// directory's topics.yaml untouched (the prepared directory holds
	// none, so serve runs on every default). Serve reads the file only
	// at start.
	TopicsConfig *TopicsConfigFixture

	// Membership selects fresh or stale snapshots at the first start.
	Membership MatrixMembership

	// QueryLog sets RECALL_QUERY_LOG on for serve and every CLI child;
	// off otherwise.
	QueryLog bool

	// NoStart prepares the deployment without starting serve; call Start
	// or StartExpectingRefusal.
	NoStart bool
}

// MatrixDeployment is one prepared state directory, its owned files and
// its serve. Methods fail tb on harness errors. A deployment is driven
// from one goroutine at a time (its subtests may run in parallel only
// for reads while serve is running: Query, QueryPages, FetchOn, Annotate,
// Posters and Status are safe together; Start, Stop, the setters and source
// changes are not).
type MatrixDeployment struct {
	// StateDir is the deployment's state directory (a tb.TempDir()).
	StateDir string

	// SourcePath is the JSONL source the connectors.yaml names, in its
	// own tb.TempDir(). It is absent in a MatrixMembershipStale
	// deployment.
	SourcePath string

	// Env is what every serve and CLI child gets after
	// sanitisedServeEnv: the fake llama-server endpoint, the query-log
	// switch and the secrets file's pins.
	Env []string

	// Secrets is the secrets file; Secrets.AdminSecret is the run-time
	// admin secret. Declare it only through Admin().
	Secrets *WrittenSecrets

	// Serve is the running serve, nil while stopped.
	Serve *ServeHarness

	// CLI is a harness with no process over StateDir and Env: every CLI
	// runner (RunCLIQueryOutcome, RunCLIRefusal, RunCLIStatusCaller,
	// RunCLIPosterCaller, ...) accepts it, with serve running or not.
	CLI *ServeHarness

	// Items are the prepared JSONL instance's items by external ID (the
	// main fixture's surviving messages and the never-snapshotted
	// conversation's), and AdminOnly the stored items of each admin-only
	// population. The prepared IDs are the deployment's IDs.
	Items     map[string]coretype.Item
	AdminOnly map[AdminOnlyPopulation][]coretype.Item

	tb          testing.TB
	static      bool // a status deployment (StartStatusDeployment): its instance is disabled
	adminVar    string
	wrongSecret TestSecret
	source      []byte // the source file's content while present
	sourceGood  []byte // source without the appended malformed records
	sourceGone  bool
	preparedAt  time.Time // the prepared snapshots' and cycle's stamp
}

// ---------------------------------------------------------------------
// The prepared state directory, built once per process
// ---------------------------------------------------------------------

// matrixTemplate is the prepared state directory, as file bytes.
type matrixTemplate struct {
	files      map[string]matrixFile // by slash path relative to the state dir
	source     []byte
	items      map[string]coretype.Item
	adminOnly  map[AdminOnlyPopulation][]coretype.Item
	preparedAt time.Time
}

type matrixFile struct {
	data []byte
	mode fs.FileMode
}

var (
	matrixTemplateMu  sync.Mutex
	matrixTemplateVal *matrixTemplate
)

// preparedMatrixTemplate returns the process's prepared state
// directory, building it under tb on first use. A failed build fails tb
// and leaves nothing cached, so the next caller builds again.
func preparedMatrixTemplate(tb testing.TB) *matrixTemplate {
	tb.Helper()
	matrixTemplateMu.Lock()
	defer matrixTemplateMu.Unlock()
	if matrixTemplateVal != nil {
		return matrixTemplateVal
	}
	clock := NewTestClock(time.Time{})
	h := Load(tb, Options{
		StateDir:  tb.TempDir(),
		JSONL:     &JSONLOptions{Clock: clock},
		AdminOnly: AllAdminOnlyPopulations,
	})
	h.JSONL.DrainQueues(tb)
	items := h.JSONL.Items(tb)
	adminOnly := make(map[AdminOnlyPopulation][]coretype.Item, len(h.AdminOnly))
	for p, its := range h.AdminOnly {
		adminOnly[p] = append([]coretype.Item(nil), its...)
	}
	source, err := os.ReadFile(h.JSONL.Path)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: read prepared source: %v", err)
	}
	if err := h.Close(); err != nil {
		tb.Fatalf("testkit: visibility matrix: close prepared store: %v", err)
	}
	files, err := readTree(h.StateDir)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: read prepared state directory: %v", err)
	}
	matrixTemplateVal = &matrixTemplate{
		files:      files,
		source:     source,
		items:      items,
		adminOnly:  adminOnly,
		preparedAt: clock.Now(),
	}
	return matrixTemplateVal
}

// readTree reads every regular file under root.
func readTree(root string) (map[string]matrixFile, error) {
	out := map[string]matrixFile{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", p)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = matrixFile{data: data, mode: info.Mode().Perm()}
		return nil
	})
	return out, err
}

// writeTree writes files under root.
func writeTree(root string, files map[string]matrixFile) error {
	for rel, f := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(p, f.data, f.mode); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------
// Deployment
// ---------------------------------------------------------------------

// StartVisibilityMatrix prepares a deployment (see the file comment)
// with opts and, unless opts.NoStart, starts serve and waits for it as
// Start does. Everything it creates is owned by tb.
func StartVisibilityMatrix(tb testing.TB, opts MatrixOptions) *MatrixDeployment {
	tb.Helper()
	d := newMatrixDeployment(tb, preparedMatrixTemplate(tb), opts.QueryLog, opts.Membership == MatrixMembershipStale)
	d.Connectors().Write(tb, d.StateDir)
	vis := VisibilityMatrixScenario()
	if opts.Visibility != nil {
		vis = *opts.Visibility
	}
	vis.Write(tb, d.StateDir)
	if opts.TopicsConfig != nil {
		opts.TopicsConfig.Write(tb, d.StateDir)
	}
	if !opts.NoStart {
		d.Start(tb)
	}
	return d
}

// newMatrixDeployment copies tmpl into a new state directory and gives
// it the files every deployment owns (the source unless sourceGone, the
// secrets file, the fake llama-server, the CLI harness), with the query
// log on when queryLog is set. It writes no config file and starts
// nothing.
func newMatrixDeployment(tb testing.TB, tmpl *matrixTemplate, queryLog, sourceGone bool) *MatrixDeployment {
	tb.Helper()
	d := &MatrixDeployment{}
	stateDir := tb.TempDir()
	if err := writeTree(stateDir, tmpl.files); err != nil {
		tb.Fatalf("testkit: visibility matrix: copy prepared state directory: %v", err)
	}
	llama := StartFakeLlamaServer(tb)
	secrets := WriteSecretsFile(tb, SecretsFixture{})
	queryLogValue := config.QueryLogOff
	if queryLog {
		queryLogValue = config.QueryLogOn
	}
	env := []string{
		config.LLMEndpointEnvVar + "=" + llama.URL,
		config.QueryLogEnvVar + "=" + queryLogValue,
	}
	env = append(env, secrets.Env...)
	if !topicTxLogSet(env) {
		env = append(env, topicTxLogEntry(tb, func() time.Duration { return TopicBatchSpacingForEnv(d.Env) }))
	}
	cli, err := NewCLIOnlyHarness(stateDir, env)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: %v", err)
	}
	*d = MatrixDeployment{
		StateDir:    stateDir,
		SourcePath:  filepath.Join(tb.TempDir(), jsonlSourceFile),
		Env:         env,
		Secrets:     secrets,
		CLI:         cli,
		Items:       make(map[string]coretype.Item, len(tmpl.items)),
		AdminOnly:   make(map[AdminOnlyPopulation][]coretype.Item, len(tmpl.adminOnly)),
		tb:          tb,
		adminVar:    matrixCallerVar(tb),
		wrongSecret: NewWrongSecret(tb, secrets.AdminSecret),
		source:      append([]byte(nil), tmpl.source...),
		sourceGood:  append([]byte(nil), tmpl.source...),
		preparedAt:  tmpl.preparedAt,
	}
	for k, v := range tmpl.items {
		d.Items[k] = v
	}
	for p, its := range tmpl.adminOnly {
		d.AdminOnly[p] = append([]coretype.Item(nil), its...)
	}
	if sourceGone {
		d.sourceGone = true
	} else {
		d.writeSource(tb)
	}
	return d
}

// matrixCallerVar returns a fresh variable name, chosen at run time.
func matrixCallerVar(tb testing.TB) string {
	tb.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		tb.Fatalf("testkit: crypto/rand: %v", err)
	}
	return matrixCallerVarPrefix + strings.ToUpper(hex.EncodeToString(b))
}

// Connectors is the deployment's valid connectors.yaml: one enabled
// jsonl instance ConnectorsInstanceWork over SourcePath at
// ConnectorsServeCycleInterval, or, for a status deployment
// (StartStatusDeployment), that instance disabled. Write it back with
// SetConnectors after a test replaced it.
func (d *MatrixDeployment) Connectors() ConnectorsFixture {
	if d.static {
		return ConnectorsSingleDisabled(d.SourcePath)
	}
	return ConnectorsSingleCycle(d.SourcePath, ConnectorsServeCycleInterval)
}

// SetVisibility writes f as the state directory's visibility.yaml (an
// Absent fixture removes it). Serve reads it only at start: restart for
// it to apply to serve; the CLI reads it on its next invocation.
func (d *MatrixDeployment) SetVisibility(tb testing.TB, f VisibilityFixture) {
	tb.Helper()
	f.Write(tb, d.StateDir)
}

// SetConnectors writes f as the state directory's connectors.yaml (an
// Absent fixture removes it: over the prepared instance data, the
// missing-connectors.yaml case). Like SetVisibility, it applies to serve
// at its next start.
func (d *MatrixDeployment) SetConnectors(tb testing.TB, f ConnectorsFixture) {
	tb.Helper()
	f.Write(tb, d.StateDir)
}

// Start starts serve over the state directory's current files and waits
// for it: with the source in place, for a successful cycle that serve
// completed after this start (so every snapshot the source declares is
// fresh); with the source removed, for this serve's first failed cycle
// to finish its membership-attempt and source_unavailable health writes.
// It fails tb when serve does not become ready (use
// StartExpectingRefusal for a config serve refuses) or the wait times
// out. A status deployment (StartStatusDeployment) runs no cycle, so
// Start waits only for serve to be ready, as StartWithoutWait does.
func (d *MatrixDeployment) Start(tb testing.TB) {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatal("testkit: visibility matrix: Start: serve is already running")
	}
	if d.static {
		d.StartWithoutWait(tb)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), MatrixWaitTimeout+DefaultReadinessTimeout)
	defer cancel()
	var before *time.Time
	if !d.sourceGone {
		before = d.lastCycle(d.cliStatus(tb, ctx))
	}
	d.StartWithoutWait(tb)
	if d.sourceGone {
		d.WaitConnectorState(tb, ctx, string(ingest.ClassSourceUnavailable))
		return
	}
	d.waitStatus(tb, ctx, "a successful cycle after serve started", func(st availability.Status) bool {
		v := d.lastCycle(st)
		return v != nil && v.After(d.preparedAt) && (before == nil || !v.Equal(*before))
	})
}

// prepareUnavailableCycle invalidates persisted readiness while serve is
// stopped, preserving timestamps and all other connector state. The next
// source_unavailable health write must come from the new serve. Runner.abort
// writes health after all membership attempts, so observing that write also
// observes their completion, even across restarts in the same stored second.
func (d *MatrixDeployment) prepareUnavailableCycle(ctx context.Context) (err error) {
	s, err := store.Open(d.StateDir)
	if err != nil {
		return fmt.Errorf("visibility matrix: open store before start: %w", err)
	}
	defer func() {
		err = errors.Join(err, s.Close())
	}()
	// A missing health row also cannot satisfy WaitConnectorState.
	if _, err := s.DB().ExecContext(ctx, "UPDATE connector_health SET state = ? WHERE instance = ?", core.ConnectorStateOK, JSONLInstance); err != nil {
		return fmt.Errorf("visibility matrix: reset health before start: %w", err)
	}
	return nil
}

// StartWithoutWait starts serve and returns once it is ready, without
// waiting for any cycle (for a connectors.yaml whose instance never
// cycles, such as a disabled one).
func (d *MatrixDeployment) StartWithoutWait(tb testing.TB) {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatalf("testkit: visibility matrix: Start: serve is already running")
	}
	srv, err := StartServe(d.tb, d.serveOptions())
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: start serve: %v", err)
	}
	d.Serve = srv
}

// serveOptions keeps stale readiness preparation on every process launch,
// including StartServe's internal port-loss relaunches.
func (d *MatrixDeployment) serveOptions() ServeOptions {
	opts := ServeOptions{StateDir: d.StateDir, Env: d.Env}
	if d.sourceGone && !d.static {
		opts.BeforeLaunch = func() error {
			ctx, cancel := context.WithTimeout(context.Background(), MatrixWaitTimeout)
			defer cancel()
			return d.prepareUnavailableCycle(ctx)
		}
	}
	return opts
}

// Stop stops serve (SIGTERM, bounded). A no-op while stopped.
func (d *MatrixDeployment) Stop(tb testing.TB) {
	tb.Helper()
	if d.Serve == nil {
		return
	}
	srv := d.Serve
	d.Serve = nil
	if err := srv.Close(); err != nil {
		tb.Fatalf("testkit: visibility matrix: stop serve: %v\n--- serve output ---\n%s", err, srv.Output.String())
	}
}

// MatrixServeRefusal is how a serve that refused to start ended.
type MatrixServeRefusal struct {
	// ExitCode is serve's exit code.
	ExitCode int
	// Output is serve's combined stdout and stderr.
	Output string
}

// StartExpectingRefusal runs serve over the state directory's current
// files and waits, up to MatrixServeExitTimeout, for it to exit, as it
// must for an invalid or missing config. It fails tb when serve is
// already running or does not exit in time (it is then killed); the
// exit code, zero included, is the caller's to check.
func (d *MatrixDeployment) StartExpectingRefusal(tb testing.TB) MatrixServeRefusal {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatalf("testkit: visibility matrix: StartExpectingRefusal: serve is running")
	}
	bin, err := EnsureRecallBinary()
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: build recall binary: %v", err)
	}
	port, err := PickServePort()
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: %v", err)
	}
	buf := &SafeBuffer{}
	cmd := exec.Command(bin, "--state-dir", d.StateDir, "serve", "--mcp-port", fmt.Sprintf("%d", port))
	cmd.Env = append(sanitisedServeEnv(), d.Env...)
	RequireSidecarEnv(tb, cmd.Env)
	cmd.Stdout = buf
	cmd.Stderr = buf
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		tb.Fatalf("testkit: visibility matrix: start serve: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else if err != nil {
			tb.Fatalf("testkit: visibility matrix: wait for serve: %v", err)
		}
		return MatrixServeRefusal{ExitCode: code, Output: buf.String()}
	case <-time.After(MatrixServeExitTimeout):
		_ = cmd.Process.Kill()
		<-done
		tb.Fatalf("testkit: visibility matrix: serve did not exit within %s\n--- serve output ---\n%s", MatrixServeExitTimeout, buf.String())
		return MatrixServeRefusal{}
	}
}

// ---------------------------------------------------------------------
// Callers
// ---------------------------------------------------------------------

// Admin declares the deployment's admin secret through its
// run-time-named variable (CallerEnv): never on argv.
func (d *MatrixDeployment) Admin() SurfaceCaller {
	return CallerEnv(d.adminVar, d.Secrets.AdminSecret.Reveal())
}

// WrongSecret declares the deployment's run-time wrong secret, a strong
// value that is not the admin secret, as a literal.
func (d *MatrixDeployment) WrongSecret() SurfaceCaller {
	return CallerLiteral(d.wrongSecret.Reveal())
}

// WrongSecretValue is the wrong secret, for byte-identity and
// never-exposed checks. Never log or format its Reveal.
func (d *MatrixDeployment) WrongSecretValue() TestSecret { return d.wrongSecret }

// PrepareFetch overlays two existing messages only in this stopped deployment.
// The independent expected Items and source edits follow the same bodies; stale
// deployments retain their absent source and old membership stamps.
func (d *MatrixDeployment) PrepareFetch(tb testing.TB) []int64 {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatal("testkit: PrepareFetch requires a stopped deployment")
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), MatrixWaitTimeout)
	defer cancel()
	var ids []int64
	for _, conv := range []string{JSONLChannelOne, JSONLChannelTwo} {
		it := d.ConversationItems(conv)[0]
		if err := s.PropagateEdit(ctx, store.EditPropagation{ItemID: it.ID, NewText: FetchSurfaceLongText()}); err != nil {
			tb.Fatal(err)
		}
		it.Text = FetchSurfaceLongText()
		d.Items[it.ExternalID] = it
		ids = append(ids, it.ID)
		if !d.sourceGone {
			_, native, ok := strings.Cut(it.ExternalID, ":")
			if !ok {
				tb.Fatal("testkit: fetch overlay external ID has no conversation")
			}
			d.AppendScript(tb, ctx, JSONLScript{Records: []JSONLRecord{{Kind: jsonl.KindEdit, Conversation: conv, ID: native, Text: it.Text}}})
		}
	}
	return ids
}

// StartOpenFetchMatrix reuses the ordinary corpus and matrix lifecycle in an
// open deployment (no connector-origin data or enforcement latch).
func StartOpenFetchMatrix(tb testing.TB) (*MatrixDeployment, []int64) {
	tb.Helper()
	h := Load(tb)
	it := h.Item(ItemInfraOncallBoot)
	ctx, cancel := context.WithTimeout(context.Background(), MatrixWaitTimeout)
	defer cancel()
	if err := h.Store.PropagateEdit(ctx, store.EditPropagation{ItemID: it.ID, NewText: FetchSurfaceLongText()}); err != nil {
		tb.Fatal(err)
	}
	it.Text = FetchSurfaceLongText()
	if err := h.Close(); err != nil {
		tb.Fatal(err)
	}
	files, err := readTree(h.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	d := newMatrixDeployment(tb, &matrixTemplate{files: files, items: map[string]coretype.Item{it.ExternalID: it}}, true, true)
	d.static = true
	d.Start(tb)
	return d, []int64{it.ID}
}

// FetchOn uses the existing byte-preserving fetch adapters and caller mapping.
func (d *MatrixDeployment) FetchOn(tb testing.TB, ctx context.Context, surface string, req FetchRequest) FetchResult {
	tb.Helper()
	var r FetchResult
	var err error
	switch surface {
	case StatusSurfaceCLI:
		r, err = RunCLIFetch(ctx, d.CLI, req)
	case StatusSurfaceMCP:
		r, err = RunMCPFetch(ctx, d.running(tb, "fetch"), req)
	default:
		tb.Fatalf("testkit: unknown fetch surface %s", surface)
	}
	if err != nil {
		tb.Fatalf("testkit: fetch runner: %v", err)
	}
	return r
}

// MutateFetch appends a real connector edit/delete and waits for its durable
// propagation, rather than treating completion of the source cycle as a write.
func (d *MatrixDeployment) MutateFetch(tb testing.TB, ctx context.Context, id int64, text *string) {
	tb.Helper()
	var it coretype.Item
	for _, candidate := range d.Items {
		if candidate.ID == id {
			it = candidate
			break
		}
	}
	if it.ID == 0 {
		tb.Fatal("testkit: fetch mutation target missing")
	}
	conv, native, ok := strings.Cut(it.ExternalID, ":")
	if !ok {
		tb.Fatal("testkit: fetch mutation external ID missing")
	}
	r := JSONLRecord{Kind: jsonl.KindDelete, Conversation: conv, ID: native}
	if text != nil {
		r.Kind, r.Text = jsonl.KindEdit, *text
	}
	d.AppendScript(tb, ctx, JSONLScript{Records: []JSONLRecord{r}})
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	d.waitStatus(tb, ctx, "fetch edit/delete propagation", func(availability.Status) bool {
		items, err := s.ItemsByIDs(ctx, []int64{id})
		if err != nil {
			tb.Fatal(err)
		}
		got, exists := items[id]
		if text == nil {
			return !exists
		}
		return exists && got.Text == *text
	})
	if text == nil {
		delete(d.Items, it.ExternalID)
	} else {
		it.Text = *text
		d.Items[it.ExternalID] = it
	}
}

// AddFetchHead inserts a new long message only in this deployment. A separately
// prepared matrix twin has never held its numeric ID, enabling same-ID privacy
// comparisons without fabricating a cursor or changing the shared template.
func (d *MatrixDeployment) AddFetchHead(tb testing.TB, ctx context.Context) int64 {
	tb.Helper()
	native := JSONLScratchMessageID(1)
	d.AppendScript(tb, ctx, JSONLScript{Records: []JSONLRecord{JSONLMessage(JSONLChannelOne, native, JSONLHuman, 90, FetchSurfaceLongText())}})
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	it, err := s.LookupItemByExternalID(ctx, JSONLInstance, JSONLExternalID(JSONLChannelOne, native))
	if err != nil {
		tb.Fatal(err)
	}
	d.Items[it.ExternalID] = it
	return it.ID
}

// Caller is the declaration of roster entry e on this deployment.
func (d *MatrixDeployment) Caller(e CallerRosterEntry) SurfaceCaller {
	switch e.Declares {
	case RosterDeclaresNothing:
		return SurfaceCaller{}
	case RosterDeclaresAdmin:
		return d.Admin()
	case RosterDeclaresWrongSecret:
		return d.WrongSecret()
	}
	return CallerLiteral(e.Poster)
}

// MatrixRosterGroup is roster entries one deployment serves: their
// freshness and the merged visibility.yaml that gives each entry exactly
// its own VisibilitySpec.
type MatrixRosterGroup struct {
	// Name identifies the group, for subtest names.
	Name string
	// Membership is the deployment's freshness: stale for entries that
	// read after their snapshots went stale.
	Membership MatrixMembership
	// Entries are the group's entries, in input order.
	Entries []CallerRosterEntry
	// Visibility is the merged visibility.yaml.
	Visibility VisibilityFixture
}

// Options returns MatrixOptions for the group's deployment.
func (g MatrixRosterGroup) Options() MatrixOptions {
	v := g.Visibility
	return MatrixOptions{Visibility: &v, Membership: g.Membership}
}

// matrixPosterSpec is one poster's part of a VisibilitySpec.
type matrixPosterSpec struct {
	human  bool
	grants []string // conversation references, in entry order
	denies []string
}

func (s matrixPosterSpec) equal(o matrixPosterSpec) bool {
	return s.human == o.human && slices.Equal(s.grants, o.grants) && slices.Equal(s.denies, o.denies)
}

// rosterPosterSpec is e's spec for its poster, from VisibilitySpec.
func rosterPosterSpec(e CallerRosterEntry) matrixPosterSpec {
	spec := e.VisibilitySpec()
	var out matrixPosterSpec
	out.human = len(spec.HumanCallers) > 0
	for _, g := range spec.Grants {
		out.grants = append(out.grants, g.Refs...)
	}
	for _, g := range spec.Denies {
		out.denies = append(out.denies, g.Refs...)
	}
	return out
}

// MatrixRosterGroups partitions entries, first fit in input order, into
// groups one deployment each can serve: entries of one group agree on
// freshness (Stale), and on the human_callers, grants and denies of
// every poster two of them declare. Entries declaring no poster (admin,
// nothing, the wrong secret) fit any fresh group. Every entry gets
// exactly its own VisibilitySpec for its poster, so the roster's
// expectations (VisibleConversations, VisibleTokens, Refusal) hold
// unchanged in its group's deployment.
func MatrixRosterGroups(entries []CallerRosterEntry) []MatrixRosterGroup {
	type group struct {
		stale   bool
		entries []CallerRosterEntry
		posters map[string]matrixPosterSpec
		order   []string
	}
	var groups []*group
	for _, e := range entries {
		var poster string
		var spec matrixPosterSpec
		if e.Declares == RosterDeclaresPoster {
			poster, spec = e.Poster, rosterPosterSpec(e)
		}
		var into *group
		for _, g := range groups {
			if g.stale != e.Stale {
				continue
			}
			if have, ok := g.posters[poster]; poster != "" && ok && !have.equal(spec) {
				continue
			}
			into = g
			break
		}
		if into == nil {
			into = &group{stale: e.Stale, posters: map[string]matrixPosterSpec{}}
			groups = append(groups, into)
		}
		into.entries = append(into.entries, e)
		if _, ok := into.posters[poster]; poster != "" && !ok {
			into.posters[poster] = spec
			into.order = append(into.order, poster)
		}
	}
	out := make([]MatrixRosterGroup, 0, len(groups))
	for i, g := range groups {
		var spec VisibilitySpec
		for _, p := range g.order {
			ps := g.posters[p]
			if ps.human {
				spec.HumanCallers = append(spec.HumanCallers, p)
			}
			if len(ps.grants) > 0 {
				spec.Grants = append(spec.Grants, VisibilityEntry{Poster: p, Refs: ps.grants})
			}
			if len(ps.denies) > 0 {
				spec.Denies = append(spec.Denies, VisibilityEntry{Poster: p, Refs: ps.denies})
			}
		}
		m := MatrixMembershipFresh
		if g.stale {
			m = MatrixMembershipStale
		}
		name := fmt.Sprintf("group %d (%s)", i+1, m)
		out = append(out, MatrixRosterGroup{
			Name:       name,
			Membership: m,
			Entries:    g.entries,
			Visibility: VisibilityPresent("matrix-"+name, spec),
		})
	}
	return out
}

// ---------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------

// MatrixOutcome is one surface's answer to one operation.
type MatrixOutcome struct {
	// Surface is StatusSurfaceCLI or StatusSurfaceMCP.
	Surface string

	// Refused reports a refusal: a non-zero CLI exit or an MCP tool
	// error.
	Refused bool

	// Text is a refusal's bare text: the CLI's last stderr line without
	// CLIRefusalPrefix, or the MCP text. Empty when not refused.
	Text string

	// Page is an accepted query's decoded page; nil otherwise (and for
	// annotate).
	Page *core.Page

	// CLI is the raw CLI outcome (CLI surface only), MCP the raw tool
	// result (MCP surface only). Neither is redacted.
	CLI CLIOutcome
	MCP *sdk.CallToolResult
}

// matrixCLIOutcome turns a raw CLI outcome into a MatrixOutcome,
// decoding the page when decode is set and the CLI exited 0.
func matrixCLIOutcome(tb testing.TB, what string, out CLIOutcome, decode bool, c SurfaceCaller) MatrixOutcome {
	tb.Helper()
	o := MatrixOutcome{Surface: StatusSurfaceCLI, CLI: out, Refused: out.ExitCode != 0}
	if o.Refused {
		lines := strings.Split(strings.TrimRight(out.Stderr, "\n"), "\n")
		o.Text = strings.TrimPrefix(lines[len(lines)-1], CLIRefusalPrefix)
		return o
	}
	if decode {
		var p core.Page
		if err := json.Unmarshal([]byte(out.Stdout), &p); err != nil {
			tb.Fatalf("testkit: visibility matrix: %s (%s): decode CLI page: %v\n--- stdout ---\n%s", what, c, err, c.redact(out.Stdout))
		}
		o.Page = &p
	}
	return o
}

// matrixMCPOutcome turns a raw tool result into a MatrixOutcome.
func matrixMCPOutcome(tb testing.TB, what string, res *sdk.CallToolResult, decode bool, c SurfaceCaller) MatrixOutcome {
	tb.Helper()
	o := MatrixOutcome{Surface: StatusSurfaceMCP, MCP: res, Refused: res.IsError}
	text := mcpTextOf(res)
	if o.Refused {
		o.Text = text
		return o
	}
	if decode {
		var p core.Page
		if err := json.Unmarshal([]byte(text), &p); err != nil {
			tb.Fatalf("testkit: visibility matrix: %s (%s): decode MCP page: %v\n--- text ---\n%s", what, c, err, c.redact(text))
		}
		o.Page = &p
	}
	return o
}

// QueryCLI runs `recall query --json` for req (declaration req.Caller)
// on the CLI, serve running or not.
func (d *MatrixDeployment) QueryCLI(tb testing.TB, ctx context.Context, req SurfaceRequest) MatrixOutcome {
	tb.Helper()
	out, err := RunCLIQueryOutcome(ctx, d.CLI, req)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI query: %v", err)
	}
	return matrixCLIOutcome(tb, "CLI query", out, true, req.Caller)
}

// QueryMCP calls recall_query for req over a fresh session with
// req.Caller's header. It fails tb while serve is stopped.
func (d *MatrixDeployment) QueryMCP(tb testing.TB, ctx context.Context, req SurfaceRequest) MatrixOutcome {
	tb.Helper()
	srv := d.running(tb, "QueryMCP")
	res, err := RunMCPQueryResult(ctx, srv, req)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: MCP query: %v", err)
	}
	return matrixMCPOutcome(tb, "MCP query", res, true, req.Caller)
}

// Query runs req on the CLI and, while serve runs, over MCP.
func (d *MatrixDeployment) Query(tb testing.TB, ctx context.Context, req SurfaceRequest) map[string]MatrixOutcome {
	tb.Helper()
	out := map[string]MatrixOutcome{StatusSurfaceCLI: d.QueryCLI(tb, ctx, req)}
	if d.Serve != nil {
		out[StatusSurfaceMCP] = d.QueryMCP(tb, ctx, req)
	}
	return out
}

// QueryPages runs req on surface (StatusSurfaceCLI or StatusSurfaceMCP)
// and replays each page's cursor with the same declaration until a page
// has no more, carries no cursor, or is refused, or maxPages pages came
// back (zero means 64; reaching the cap with more to come fails tb). It
// returns every outcome, in order.
func (d *MatrixDeployment) QueryPages(tb testing.TB, ctx context.Context, surface string, req SurfaceRequest, maxPages int) []MatrixOutcome {
	tb.Helper()
	if maxPages <= 0 {
		maxPages = matrixMaxPages
	}
	run := d.QueryCLI
	switch surface {
	case StatusSurfaceCLI:
	case StatusSurfaceMCP:
		run = d.QueryMCP
	default:
		tb.Fatalf("testkit: visibility matrix: QueryPages: unknown surface %q", surface)
	}
	var out []MatrixOutcome
	for len(out) < maxPages {
		o := run(tb, ctx, req)
		out = append(out, o)
		if o.Refused || !o.Page.HasMore || o.Page.NextCursor == nil {
			return out
		}
		req = SurfaceRequest{Cursor: *o.Page.NextCursor, Caller: req.Caller}
	}
	tb.Fatalf("testkit: visibility matrix: QueryPages: more than %d pages", maxPages)
	return out
}

// Annotate annotates a (attaching RefusalAnnotateTag) declaring c, on
// the CLI and, while serve runs, over MCP. An accepted annotate writes
// the tag; tags change no visibility.
func (d *MatrixDeployment) Annotate(tb testing.TB, ctx context.Context, a RefusalAnnotate, c SurfaceCaller) map[string]MatrixOutcome {
	tb.Helper()
	cli, err := RunCLIAnnotateOutcome(ctx, d.CLI, a, c)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI annotate: %v", err)
	}
	out := map[string]MatrixOutcome{StatusSurfaceCLI: matrixCLIOutcome(tb, "CLI annotate", cli, false, c)}
	if d.Serve != nil {
		res, err := RunMCPAnnotateResult(ctx, d.Serve, a, c)
		if err != nil {
			tb.Fatalf("testkit: visibility matrix: MCP annotate: %v", err)
		}
		out[StatusSurfaceMCP] = matrixMCPOutcome(tb, "MCP annotate", res, false, c)
	}
	return out
}

// AnnotateByID targets it by internal item ID.
func AnnotateByID(it coretype.Item) RefusalAnnotate { return RefusalAnnotate{ItemID: it.ID} }

// AnnotateByExternalID targets it by (source, external ID).
func AnnotateByExternalID(it coretype.Item) RefusalAnnotate {
	return RefusalAnnotate{Source: it.Source, ExternalID: it.ExternalID}
}

// Posters runs poster request req declaring c on the CLI and, while
// serve runs, over MCP. A rejection is a result (PosterResult.Rejected).
func (d *MatrixDeployment) Posters(tb testing.TB, ctx context.Context, req PosterRequest, c SurfaceCaller) map[string]PosterResult {
	tb.Helper()
	cli, err := RunCLIPosterCaller(ctx, d.CLI, req, c)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI poster %s: %v", req.Op, err)
	}
	out := map[string]PosterResult{StatusSurfaceCLI: cli}
	if d.Serve != nil {
		mcp, err := RunMCPPosterCaller(ctx, d.Serve, req, c)
		if err != nil {
			tb.Fatalf("testkit: visibility matrix: MCP poster %s: %v", req.Op, err)
		}
		out[StatusSurfaceMCP] = mcp
	}
	return out
}

// PosterOn runs poster request req declaring c on surface
// (StatusSurfaceCLI, or StatusSurfaceMCP while serve runs). A rejection
// is a result.
func (d *MatrixDeployment) PosterOn(tb testing.TB, ctx context.Context, surface string, req PosterRequest, c SurfaceCaller) PosterResult {
	tb.Helper()
	var (
		r   PosterResult
		err error
	)
	switch surface {
	case StatusSurfaceCLI:
		r, err = RunCLIPosterCaller(ctx, d.CLI, req, c)
	case StatusSurfaceMCP:
		r, err = RunMCPPosterCaller(ctx, d.running(tb, "PosterOn"), req, c)
	default:
		tb.Fatalf("testkit: visibility matrix: PosterOn: unknown surface %q", surface)
	}
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: %s poster %s: %v", surface, req.Op, err)
	}
	return r
}

// PosterPages runs paged poster request req declaring c and replays each
// page's cursor (with the same declaration, as a continuation of req.Op)
// until a page carries no cursor or is rejected, or matrixMaxPages pages
// came back (reaching the cap with a cursor to come fails tb). Page i
// runs on surfaces[i % len(surfaces)]; no surface means the CLI. It
// returns every result, in order.
func (d *MatrixDeployment) PosterPages(tb testing.TB, ctx context.Context, req PosterRequest, c SurfaceCaller, surfaces ...string) []PosterResult {
	tb.Helper()
	if len(surfaces) == 0 {
		surfaces = []string{StatusSurfaceCLI}
	}
	var out []PosterResult
	for len(out) < matrixMaxPages {
		r := d.PosterOn(tb, ctx, surfaces[len(out)%len(surfaces)], req, c)
		out = append(out, r)
		if r.Rejected() || r.NextCursor() == "" {
			return out
		}
		req = PosterRequest{Op: req.Op, Cursor: r.NextCursor()}
	}
	tb.Fatalf("testkit: visibility matrix: PosterPages: more than %d pages", matrixMaxPages)
	return out
}

// Topic runs Topic request req declaring c on the CLI and, while serve
// runs, over MCP. A rejection is a result (TopicResult.Rejected); the two
// compare with CheckTopicEquivalence.
func (d *MatrixDeployment) Topic(tb testing.TB, ctx context.Context, req TopicRequest, c SurfaceCaller) map[string]TopicResult {
	tb.Helper()
	cli, err := RunCLITopic(ctx, d.CLI, req, c)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI Topic %s: %v", req.Op, err)
	}
	out := map[string]TopicResult{StatusSurfaceCLI: cli}
	if d.Serve != nil {
		mcp, err := RunMCPTopic(ctx, d.Serve, req, c)
		if err != nil {
			tb.Fatalf("testkit: visibility matrix: MCP Topic %s: %v", req.Op, err)
		}
		out[StatusSurfaceMCP] = mcp
	}
	return out
}

// TopicOn runs Topic request req declaring c on surface
// (StatusSurfaceCLI, or StatusSurfaceMCP while serve runs). A rejection is
// a result.
func (d *MatrixDeployment) TopicOn(tb testing.TB, ctx context.Context, surface string, req TopicRequest, c SurfaceCaller) TopicResult {
	tb.Helper()
	var (
		r   TopicResult
		err error
	)
	switch surface {
	case StatusSurfaceCLI:
		r, err = RunCLITopic(ctx, d.CLI, req, c)
	case StatusSurfaceMCP:
		r, err = RunMCPTopic(ctx, d.running(tb, "TopicOn"), req, c)
	default:
		tb.Fatalf("testkit: visibility matrix: TopicOn: unknown surface %q", surface)
	}
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: %s Topic %s: %v", surface, req.Op, err)
	}
	return r
}

// TopicPages runs paged Topic request req (get, list, owners or search) declaring c
// and replays each page's cursor (a request holding only the cursor, with
// the same declaration) until a page carries no cursor or is rejected.
// Reaching maxPages pages with a cursor still to come fails tb; a maxPages
// below 1 means matrixMaxPages. Page i runs on surfaces[i % len(surfaces)];
// no surface means the CLI. Starting a page with a cursor in req resumes the
// chain there. It returns every page's result, in order.
func (d *MatrixDeployment) TopicPages(tb testing.TB, ctx context.Context, req TopicRequest, c SurfaceCaller, maxPages int, surfaces ...string) []TopicResult {
	tb.Helper()
	if len(surfaces) == 0 {
		surfaces = []string{StatusSurfaceCLI}
	}
	if maxPages < 1 {
		maxPages = matrixMaxPages
	}
	var out []TopicResult
	for len(out) < maxPages {
		r := d.TopicOn(tb, ctx, surfaces[len(out)%len(surfaces)], req, c)
		out = append(out, r)
		if r.Rejected() || r.NextCursor() == "" {
			return out
		}
		req = TopicRequest{Op: req.Op, Cursor: TopicCursorArg(r.NextCursor())}
	}
	tb.Fatalf("testkit: visibility matrix: TopicPages: more than %d pages", maxPages)
	return out
}

// SetEnv adds entries to Env, for serve's next start and every CLI child
// from now on (a later entry for a name wins over the harness's own). It
// fails tb while serve runs.
// Batch spacing may change only before the first committed Topic batch;
// restarts keep one interval for the merged transaction record.
func (d *MatrixDeployment) SetEnv(tb testing.TB, entries ...string) {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatalf("testkit: visibility matrix: SetEnv: serve is running")
	}
	env := append(slices.Clone(d.Env), entries...)
	if err := checkTopicLogSpacingChange(d.Env, env); err != nil {
		tb.Fatalf("testkit: visibility matrix: SetEnv: %v", err)
	}
	cli, err := NewCLIOnlyHarness(d.StateDir, env)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: SetEnv: %v", err)
	}
	d.Env = env
	d.CLI = cli
}

// Status reads status declaring c on the CLI (which must exit 0) and,
// while serve runs, over MCP. The two are not compared: at a 1s cycle
// the connector block moves between two reads.
func (d *MatrixDeployment) Status(tb testing.TB, ctx context.Context, c SurfaceCaller) map[string]availability.Status {
	tb.Helper()
	cli, err := RunCLIStatusCaller(ctx, d.CLI, c)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI status: %v", err)
	}
	out := map[string]availability.Status{StatusSurfaceCLI: cli}
	if d.Serve != nil {
		mcp, err := RunMCPStatusCaller(ctx, d.Serve, c)
		if err != nil {
			tb.Fatalf("testkit: visibility matrix: MCP status: %v", err)
		}
		out[StatusSurfaceMCP] = mcp
	}
	return out
}

// ConversationItems returns the prepared items of the JSONL
// conversation native (a main fixture conversation or
// JSONLNeverSnapshottedConversation), sorted by item ID.
func (d *MatrixDeployment) ConversationItems(native string) []coretype.Item {
	var out []coretype.Item
	for ext, it := range d.Items {
		if strings.HasPrefix(ext, native+":") {
			out = append(out, it)
		}
	}
	slices.SortFunc(out, func(a, b coretype.Item) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Tokens returns the roster tokens (AllRosterTokens order, each once)
// of every constituent of every page: a conversation's token for a
// JSONL item, a population's for an admin-only item. A constituent the
// prepared directory does not hold (a message a script appended) is
// looked up in the store by the instance's items; one that maps to no
// token fails tb.
func (d *MatrixDeployment) Tokens(tb testing.TB, pages ...*core.Page) []string {
	tb.Helper()
	byID := map[int64]string{}
	for ext, it := range d.Items {
		conv, _, _ := strings.Cut(ext, ":")
		byID[it.ID] = RosterConversationToken(conv)
	}
	for p, its := range d.AdminOnly {
		for _, it := range its {
			byID[it.ID] = p.Token()
		}
	}
	reread := false
	seen := map[string]bool{}
	for _, p := range pages {
		if p == nil {
			continue
		}
		for _, env := range p.Results {
			for _, c := range env.Constituents {
				tok, ok := byID[c.ItemID]
				if !ok && !reread {
					reread = true
					d.instanceItemTokens(tb, byID)
					tok, ok = byID[c.ItemID]
				}
				if !ok || tok == "" {
					tb.Fatalf("testkit: visibility matrix: Tokens: item %d has no roster token", c.ItemID)
				}
				seen[tok] = true
			}
		}
	}
	var out []string
	for _, tok := range AllRosterTokens() {
		if seen[tok] {
			out = append(out, tok)
		}
	}
	return out
}

// instanceItemTokens adds the token of every stored item of the JSONL
// instance to byID, read through a second store handle (WAL lets it run
// beside serve's).
func (d *MatrixDeployment) instanceItemTokens(tb testing.TB, byID map[int64]string) {
	tb.Helper()
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: open store: %v", err)
	}
	defer func() { _ = s.Close() }()
	items, err := s.ListItems(context.Background(), store.ListFilter{Source: JSONLInstance, Limit: 1 << 30})
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: list items: %v", err)
	}
	for _, it := range items {
		if _, ok := byID[it.ID]; !ok {
			conv, _, _ := strings.Cut(it.ExternalID, ":")
			byID[it.ID] = RosterConversationToken(conv)
		}
	}
}

// running returns the serve harness, failing tb while stopped.
func (d *MatrixDeployment) running(tb testing.TB, what string) *ServeHarness {
	tb.Helper()
	if d.Serve == nil {
		tb.Fatalf("testkit: visibility matrix: %s: serve is not running", what)
	}
	return d.Serve
}

// ---------------------------------------------------------------------
// Source and waits
// ---------------------------------------------------------------------

// writeSource writes the tracked source content to SourcePath.
func (d *MatrixDeployment) writeSource(tb testing.TB) {
	tb.Helper()
	if err := os.WriteFile(d.SourcePath, d.source, 0o600); err != nil {
		tb.Fatalf("testkit: visibility matrix: write source: %v", err)
	}
}

// appendRecords appends recs to the source in one write and returns the
// 1-based line of the first.
func (d *MatrixDeployment) appendRecords(tb testing.TB, recs ...JSONLRecord) int {
	tb.Helper()
	if d.sourceGone {
		tb.Fatalf("testkit: visibility matrix: append: the source is removed")
	}
	line := bytes.Count(d.source, []byte("\n")) + 1
	data := RenderJSONLRecords(recs...)
	f, err := os.OpenFile(d.SourcePath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: append: %v", err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil || cerr != nil {
		tb.Fatalf("testkit: visibility matrix: append: %v", errors.Join(werr, cerr))
	}
	d.source = append(d.source, data...)
	return line
}

// AppendScript appends the scripts' records to the source in one write
// and, while serve runs, waits for a successful cycle that started after
// the append (WaitNextCycle), so the next read sees the change.
func (d *MatrixDeployment) AppendScript(tb testing.TB, ctx context.Context, scripts ...JSONLScript) availability.Status {
	tb.Helper()
	var recs []JSONLRecord
	for _, s := range scripts {
		recs = append(recs, s.Records...)
	}
	d.appendRecords(tb, recs...)
	d.sourceGood = append(d.sourceGood, RenderJSONLRecords(recs...)...)
	if d.Serve == nil {
		return availability.Status{}
	}
	return d.WaitNextCycle(tb, ctx)
}

// AppendMalformedRecord appends rec, a record the connector refuses as
// malformed (a record of JSONLFixtureColonConversation or
// JSONLFixtureColonMessage, say), and, while serve runs, waits for
// status to report the instance malformed_source at its line. It
// returns the line. Every later cycle stops at it until RepairSource.
func (d *MatrixDeployment) AppendMalformedRecord(tb testing.TB, ctx context.Context, rec JSONLRecord) int {
	tb.Helper()
	line := d.appendRecords(tb, rec)
	if d.Serve != nil {
		d.waitStatus(tb, ctx, fmt.Sprintf("instance %s malformed_source at line %d", JSONLInstance, line), func(st availability.Status) bool {
			c, ok := d.connector(st)
			return ok && c.State == string(ingest.ClassMalformedSource) && c.Line == line
		})
	}
	return line
}

// RepairSource rewrites the source file in place with the prepared
// source plus every AppendScript record so far, dropping every record
// AppendMalformedRecord appended, and, while serve runs, waits for the
// next successful cycle (WaitNextCycle). It fails tb in a
// MatrixMembershipStale deployment, which has no source file.
func (d *MatrixDeployment) RepairSource(tb testing.TB, ctx context.Context) {
	tb.Helper()
	if d.sourceGone {
		tb.Fatalf("testkit: visibility matrix: RepairSource: the deployment has no source file")
	}
	d.source = append([]byte(nil), d.sourceGood...)
	d.writeSource(tb)
	if d.Serve != nil {
		d.WaitNextCycle(tb, ctx)
	}
}

// WaitNextCycle waits for a successful cycle of the instance that
// started after this call: it reads the last successful cycle, then
// waits for it to change twice (the first change may come from a cycle
// already running). Serve must be running.
func (d *MatrixDeployment) WaitNextCycle(tb testing.TB, ctx context.Context) availability.Status {
	tb.Helper()
	v0 := d.lastCycle(d.mcpStatus(tb, ctx))
	changed := func(from *time.Time) func(availability.Status) bool {
		return func(st availability.Status) bool {
			v := d.lastCycle(st)
			return v != nil && (from == nil || !v.Equal(*from))
		}
	}
	st := d.waitStatus(tb, ctx, "a successful cycle", changed(v0))
	return d.waitStatus(tb, ctx, "a successful cycle that started after the change", changed(d.lastCycle(st)))
}

// WaitConnectorState waits for status to report the instance in state
// (ConnectorStateOK, or an ingest.ErrorClass such as
// source_unavailable). Serve must be running.
func (d *MatrixDeployment) WaitConnectorState(tb testing.TB, ctx context.Context, state string) availability.Status {
	tb.Helper()
	return d.waitStatus(tb, ctx, fmt.Sprintf("instance %s in state %s", JSONLInstance, state), func(st availability.Status) bool {
		c, ok := d.connector(st)
		return ok && c.State == state
	})
}

// waitStatus polls serve's status (as admin) until ok holds, up to
// MatrixWaitTimeout, and returns the status that satisfied it.
func (d *MatrixDeployment) waitStatus(tb testing.TB, ctx context.Context, what string, ok func(availability.Status) bool) availability.Status {
	tb.Helper()
	deadline := time.Now().Add(MatrixWaitTimeout)
	for {
		st := d.mcpStatus(tb, ctx)
		if ok(st) {
			return st
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			c, _ := d.connector(st)
			tb.Fatalf("testkit: visibility matrix: %s not reached within %s; last connector status %+v\n--- serve output ---\n%s",
				what, MatrixWaitTimeout, c, d.Serve.Output.String())
		}
		time.Sleep(matrixPollInterval)
	}
}

// mcpStatus reads serve's status over MCP as admin.
func (d *MatrixDeployment) mcpStatus(tb testing.TB, ctx context.Context) availability.Status {
	tb.Helper()
	srv := d.running(tb, "status wait")
	st, err := RunMCPStatusCaller(ctx, srv, d.Admin())
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: MCP status: %v", err)
	}
	return st
}

// cliStatus reads status on the CLI as admin.
func (d *MatrixDeployment) cliStatus(tb testing.TB, ctx context.Context) availability.Status {
	tb.Helper()
	st, err := RunCLIStatusCaller(ctx, d.CLI, d.Admin())
	if err != nil {
		tb.Fatalf("testkit: visibility matrix: CLI status: %v", err)
	}
	return st
}

// connector returns the instance's status entry.
func (d *MatrixDeployment) connector(st availability.Status) (availability.ConnectorStatus, bool) {
	for _, c := range st.Connectors {
		if c.Name == JSONLInstance {
			return c, true
		}
	}
	return availability.ConnectorStatus{}, false
}

// lastCycle returns the instance's last successful cycle, or nil.
func (d *MatrixDeployment) lastCycle(st availability.Status) *time.Time {
	c, ok := d.connector(st)
	if !ok {
		return nil
	}
	return c.LastSuccessfulCycleAt
}
