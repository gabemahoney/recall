package testkit

// The JSONL connector harness (SR-18.3): Load with Options.JSONL set
// copies a JSONL fixture into a test-owned temp directory and runs
// connector cycles in-process, through the cycle runner and the real
// core sink, with no serve process. The returned Handle's JSONL field
// drives later cycles: append records or scripts between cycles,
// rewrite, replace or remove the file, restart, and drain the queues
// with the existing fakes (the embed worker, the chunk worker and the
// propagation workers), so the state directory can then be served.
//
// The embedded fixtures under testdata/jsonl/ are checked against
// their specs (jsonl_fixtures.go) in both directions every time one is
// loaded: a fixture file with no spec, a spec with no file, a line with
// no constant record, a constant record with no line, or a failure line
// the parser does not report, fails the load.

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// jsonlFixtureFS embeds the JSONL fixtures. Only *.jsonl files are
// embedded, so a README beside them is neither embedded nor checked.
//
//go:embed testdata/jsonl/*.jsonl
var jsonlFixtureFS embed.FS

// jsonlDir is the embed sub-path of the JSONL fixtures.
const jsonlDir = "testdata/jsonl"

// jsonlSourceFile is the fixture copy's file name in its temp dir.
const jsonlSourceFile = "source.jsonl"

// JSONLDefaultSettings are the cycle settings the harness uses unless
// JSONLOptions.Settings is set: a backfill budget the test clock never
// exhausts (it does not move during a cycle), and the production
// default poster refresh period, so only the first cycle after a start
// is a full poster refresh.
var JSONLDefaultSettings = connector.Settings{
	BackfillBudget:      time.Minute,
	PosterRefreshPeriod: 30 * time.Minute,
}

// JSONLOptions selects the JSONL path of Load (Options.JSONL).
type JSONLOptions struct {
	// Fixture is the fixture copied into the source file. Empty means
	// JSONLFixtureMain.
	Fixture JSONLFixtureName
	// NoFile starts with no source file at all (a missing file); write
	// one later with JSONLHarness.RewriteFixture or RewriteSource.
	NoFile bool
	// Cycles is the number of cycles Load runs. Zero means one.
	Cycles int
	// Instance is the instance name. Empty means JSONLInstance.
	Instance string
	// Clock is the observation clock. Nil means a new TestClock at
	// ContractEpoch.
	Clock *TestClock
	// Settings are the cycle settings. Nil means JSONLDefaultSettings. A
	// zero MembershipMaxAge takes the effective membership_max_age of
	// Options.Visibility, as serve does: its value, or
	// config.DefaultMembershipMaxAge when unset or absent.
	Settings *connector.Settings
	// PageSize is the connector's Fetch page size. Zero means the
	// connector's default.
	PageSize int
}

// JSONLHarness drives the JSONL connector of a Handle loaded with
// Options.JSONL. Its methods fatal via tb on any error.
type JSONLHarness struct {
	h *Handle

	// Path is the source file: the fixture copy, in a test-owned temp
	// directory removed when the test ends.
	Path string
	// InstanceName is the connector instance.
	InstanceName string
	// Clock is the observation clock; cycles in one clock second
	// observe within one second.
	Clock *TestClock
	// Gate is the sink's ingest gate, open unless a test closes it.
	Gate *FakeIngestGate
	// Settings are the runner's cycle settings.
	Settings connector.Settings
	// Core, Connector and Runner are rebuilt by Restart.
	Core      *core.ConnectorCore
	Connector *jsonl.Connector
	Runner    *connector.Runner
	// Reports are every cycle's report since the Handle was loaded, in
	// order, across restarts.
	Reports []connector.CycleReport

	pageSize int
}

// loadJSONL is Load's JSONL path.
func loadJSONL(tb testing.TB, opt Options) *Handle {
	tb.Helper()
	if len(opt.Channels) > 0 || len(opt.IncludeOptionalChannels) > 0 {
		tb.Fatalf("testkit.Load: Options.JSONL loads no corpus; Channels and IncludeOptionalChannels must be unset")
	}
	jo := *opt.JSONL
	if jo.Fixture == "" {
		jo.Fixture = JSONLFixtureMain
	}
	if jo.Instance == "" {
		jo.Instance = JSONLInstance
	}
	if jo.Clock == nil {
		jo.Clock = NewTestClock(time.Time{})
	}
	settings := JSONLDefaultSettings
	if jo.Settings != nil {
		settings = *jo.Settings
	}
	cycles := jo.Cycles
	if cycles == 0 {
		cycles = 1
	}
	if cycles < 0 {
		tb.Fatalf("testkit.Load: JSONLOptions.Cycles must not be negative")
	}
	data := JSONLFixtureBytes(tb, jo.Fixture)

	stateDir := opt.StateDir
	if stateDir == "" {
		stateDir = tb.TempDir()
	}
	writeLoadVisibility(tb, stateDir, opt.Visibility)
	settings = withMembershipMaxAge(settings, stateDir)
	ensureDefaultFakeModelConfig(tb, stateDir)
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.Load: open store at %q: %v", stateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	h := &Handle{Store: s, Sink: core.NewIngestSink(s), StateDir: stateDir}
	j := &JSONLHarness{
		h:            h,
		Path:         filepath.Join(tb.TempDir(), jsonlSourceFile),
		InstanceName: jo.Instance,
		Clock:        jo.Clock,
		Gate:         &FakeIngestGate{},
		Settings:     settings,
		pageSize:     jo.PageSize,
	}
	h.JSONL = j
	if !jo.NoFile {
		j.RewriteSource(tb, data)
	}
	j.build(tb)
	j.Cycles(tb, cycles)
	addAdminOnlyPopulations(tb, h, opt.AdminOnly)

	ctx, cancel := context.WithTimeout(context.Background(), loadIngestTimeout)
	defer cancel()
	h.Items = j.items(tb, ctx)

	// The JSONL path always has an embedder, so DrainQueues works: the
	// deterministic fake unless the caller chose one.
	if opt.Embedder == nil {
		table, err := NewFakeConceptTable()
		if err != nil {
			tb.Fatalf("testkit.Load: build fake concept table: %v", err)
		}
		opt.Embedder = &EmbedderOptions{ConceptTable: table}
	}
	b := buildLoadBackends(tb, ctx, s, opt)
	h.Embedder, h.Worker, h.DrainStats = b.embedder, b.worker, b.stats
	h.LLMClient, h.Resolver = b.llmClient, b.resolver
	return h
}

// build wires the sink's gate, the connector core over the clock, the
// connector over Path and the runner. Called at load and by Restart.
func (j *JSONLHarness) build(tb testing.TB) {
	tb.Helper()
	j.h.Sink.SetIngestAvailability(j.Gate)
	cc, err := core.NewConnectorCore(j.h.Sink, core.WithConnectorClock(j.Clock))
	if err != nil {
		tb.Fatalf("testkit.JSONLHarness: connector core: %v", err)
	}
	conn, err := jsonl.New(j.Path, jsonl.WithPageSize(j.pageSize))
	if err != nil {
		tb.Fatalf("testkit.JSONLHarness: connector: %v", err)
	}
	r, err := connector.NewRunner(cc, j.InstanceName, conn, j.Settings)
	if err != nil {
		tb.Fatalf("testkit.JSONLHarness: runner: %v", err)
	}
	j.Core, j.Connector, j.Runner = cc, conn, r
}

// Instance returns the core handle of the connector instance.
func (j *JSONLHarness) Instance() *core.ConnectorInstance { return j.Runner.Instance() }

// Cycle runs one cycle and returns its report. Failures are recorded in
// health, not returned (connector.Runner.Cycle).
func (j *JSONLHarness) Cycle(tb testing.TB) connector.CycleReport {
	tb.Helper()
	rep := j.Runner.Cycle(context.Background())
	j.Reports = append(j.Reports, rep)
	return rep
}

// Cycles runs n cycles and returns their reports.
func (j *JSONLHarness) Cycles(tb testing.TB, n int) []connector.CycleReport {
	tb.Helper()
	out := make([]connector.CycleReport, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, j.Cycle(tb))
	}
	return out
}

// Append appends records to the source file in one write.
func (j *JSONLHarness) Append(tb testing.TB, recs ...JSONLRecord) {
	tb.Helper()
	f, err := os.OpenFile(j.Path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		tb.Fatalf("testkit.JSONLHarness.Append: open %q: %v", j.Path, err)
	}
	_, werr := f.Write(RenderJSONLRecords(recs...))
	cerr := f.Close()
	if werr != nil || cerr != nil {
		tb.Fatalf("testkit.JSONLHarness.Append: write %q: %v", j.Path, errors.Join(werr, cerr))
	}
}

// AppendScript appends the scripts' records, in order, in one write.
func (j *JSONLHarness) AppendScript(tb testing.TB, scripts ...JSONLScript) {
	tb.Helper()
	var recs []JSONLRecord
	for _, s := range scripts {
		recs = append(recs, s.Records...)
	}
	j.Append(tb, recs...)
}

// RewriteSource overwrites the source file in place (truncate and
// write: the same file, as an editor that saves in place leaves it),
// creating it if absent.
func (j *JSONLHarness) RewriteSource(tb testing.TB, data []byte) {
	tb.Helper()
	if err := os.WriteFile(j.Path, data, 0o600); err != nil {
		tb.Fatalf("testkit.JSONLHarness.RewriteSource: %v", err)
	}
}

// ReplaceSource replaces the source file with a new file renamed over
// it (a different file at the same path).
func (j *JSONLHarness) ReplaceSource(tb testing.TB, data []byte) {
	tb.Helper()
	if err := WriteFileAtomic(j.Path, data, 0o600); err != nil {
		tb.Fatalf("testkit.JSONLHarness.ReplaceSource: %v", err)
	}
}

// RewriteFixture overwrites the source file in place with a fixture.
func (j *JSONLHarness) RewriteFixture(tb testing.TB, name JSONLFixtureName) {
	tb.Helper()
	j.RewriteSource(tb, JSONLFixtureBytes(tb, name))
}

// ReplaceFixture replaces the source file with a new file holding a
// fixture.
func (j *JSONLHarness) ReplaceFixture(tb testing.TB, name JSONLFixtureName) {
	tb.Helper()
	j.ReplaceSource(tb, JSONLFixtureBytes(tb, name))
}

// RemoveSource deletes the source file (a missing file).
func (j *JSONLHarness) RemoveSource(tb testing.TB) {
	tb.Helper()
	if err := os.Remove(j.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		tb.Fatalf("testkit.JSONLHarness.RemoveSource: %v", err)
	}
}

// Restart models a process restart: the store is closed and reopened
// (testkit.Restart), and the connector core, connector and runner are
// rebuilt, so their in-memory state is gone: the next cycle rebuilds
// the connector's view from the whole file and does a full poster
// refresh. The clock, gate and source file are kept.
func (j *JSONLHarness) Restart(tb testing.TB) {
	tb.Helper()
	Restart(tb, j.h)
	j.build(tb)
}

// Item reads a JSONL item by conversation and message ID from the
// store. ok is false when there is none.
func (j *JSONLHarness) Item(tb testing.TB, conversationID, messageID string) (it coretype.Item, ok bool) {
	tb.Helper()
	it, err := j.h.Store.LookupItemByExternalID(context.Background(), j.InstanceName, JSONLExternalID(conversationID, messageID))
	if errors.Is(err, store.ErrNotFound) {
		return coretype.Item{}, false
	}
	if err != nil {
		tb.Fatalf("testkit.JSONLHarness.Item: %v", err)
	}
	return it, true
}

// Items returns every stored item of the instance, by external ID.
func (j *JSONLHarness) Items(tb testing.TB) map[string]coretype.Item {
	tb.Helper()
	return j.items(tb, context.Background())
}

func (j *JSONLHarness) items(tb testing.TB, ctx context.Context) map[string]coretype.Item {
	tb.Helper()
	return instanceItems(tb, ctx, j.h.Store, j.InstanceName)
}

// instanceItems returns every stored item of a connector instance, by
// external ID.
func instanceItems(tb testing.TB, ctx context.Context, s *store.Store, instance string) map[string]coretype.Item {
	tb.Helper()
	list, err := s.ListItems(ctx, store.ListFilter{Source: instance, Limit: 1 << 30})
	if err != nil {
		tb.Fatalf("testkit: list items of instance %q: %v", instance, err)
	}
	out := make(map[string]coretype.Item, len(list))
	for _, it := range list {
		out[it.ExternalID] = it
	}
	return out
}

// DrainQueues drains the pending work the cycles enqueued with the
// existing in-process workers and fakes, never a real sidecar: edit
// and delete propagation, the embed worker over the Handle's embedder
// (the deterministic fake unless Load was given another), then the
// chunk worker (DrainChunkQueue) and the embed worker again.
func (j *JSONLHarness) DrainQueues(tb testing.TB) {
	tb.Helper()
	drainConnectorQueues(tb, j.h)
}

// drainConnectorQueues is a connector harness's DrainQueues over h:
// edit and delete propagation, the embed worker over h.Embedder, the
// chunk worker (DrainChunkQueue), then the embed worker again.
func drainConnectorQueues(tb testing.TB, h *Handle) {
	tb.Helper()
	ctx := context.Background()
	s := h.Store
	ew, err := propagate.NewEditWorker(propagate.Options{Store: s})
	if err != nil {
		tb.Fatalf("testkit: DrainQueues: edit worker: %v", err)
	}
	if _, err := ew.Drain(ctx); err != nil {
		tb.Fatalf("testkit: DrainQueues: edit drain: %v", err)
	}
	dw, err := propagate.NewDeleteWorker(propagate.Options{Store: s})
	if err != nil {
		tb.Fatalf("testkit: DrainQueues: delete worker: %v", err)
	}
	if _, err := dw.Drain(ctx); err != nil {
		tb.Fatalf("testkit: DrainQueues: delete drain: %v", err)
	}
	embed := func() {
		w, err := worker.New(worker.Options{Store: s, Embedder: h.Embedder})
		if err != nil {
			tb.Fatalf("testkit: DrainQueues: embed worker: %v", err)
		}
		if _, err := w.Drain(ctx); err != nil {
			tb.Fatalf("testkit: DrainQueues: embed drain: %v", err)
		}
	}
	embed()
	DrainChunkQueue(tb, h)
	embed()
}

// ---------------------------------------------------------------------
// Fixture bytes and the drift check
// ---------------------------------------------------------------------

// JSONLFixtureBytes returns a fixture's bytes after the drift check
// passes for every JSONL fixture. JSONLFixtureTestingesterCorpus
// returns the first seed-corpus file, which the connector refuses.
func JSONLFixtureBytes(tb testing.TB, name JSONLFixtureName) []byte {
	tb.Helper()
	sub, err := fs.Sub(jsonlFixtureFS, jsonlDir)
	if err != nil {
		tb.Fatalf("testkit: JSONL fixtures: %v", err)
	}
	if err := verifyJSONLFixtures(sub, JSONLFixtureSpecs); err != nil {
		tb.Fatalf("testkit: JSONL fixture drift: %v", err)
	}
	if name == JSONLFixtureTestingesterCorpus {
		data, err := firstCorpusFile()
		if err != nil {
			tb.Fatalf("testkit: testingester corpus: %v", err)
		}
		return data
	}
	data, err := fs.ReadFile(sub, string(name))
	if err != nil {
		tb.Fatalf("testkit: JSONL fixture %q: %v", name, err)
	}
	return data
}

// WriteJSONLSource writes data to a JSONL source file in a test-owned
// temp directory and returns its path: an input for a connector a test
// builds itself.
func WriteJSONLSource(tb testing.TB, data []byte) string {
	tb.Helper()
	p := filepath.Join(tb.TempDir(), jsonlSourceFile)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		tb.Fatalf("testkit.WriteJSONLSource: %v", err)
	}
	return p
}

func firstCorpusFile() ([]byte, error) {
	entries, err := fs.ReadDir(corpusFS, corpusDir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".jsonl") {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return nil, errors.New("no corpus file")
	}
	sort.Strings(names)
	return fs.ReadFile(corpusFS, path.Join(corpusDir, names[0]))
}

// verifyJSONLFixtures is the two-way drift check over the *.jsonl files
// at the root of fsys (other files are ignored): the file set equals
// the spec set, every file line matches its spec's rendering (blank
// lines included), and the parser reports exactly each spec's failure
// line and reason, or none.
func verifyJSONLFixtures(fsys fs.FS, specs []JSONLFixtureSpec) error {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return fmt.Errorf("read JSONL fixture dir: %w", err)
	}
	files := map[string]bool{}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".jsonl") {
			files[e.Name()] = true
		}
	}
	specByName := map[string]JSONLFixtureSpec{}
	for _, s := range specs {
		specByName[string(s.Name)] = s
		if !files[string(s.Name)] {
			return fmt.Errorf("fixture constant %q has no file under %s", s.Name, jsonlDir)
		}
	}
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		spec, ok := specByName[n]
		if !ok {
			return fmt.Errorf("fixture file %q has no fixture constant", n)
		}
		data, err := fs.ReadFile(fsys, n)
		if err != nil {
			return fmt.Errorf("read fixture %q: %w", n, err)
		}
		if err := compareJSONLLines(n, data, spec.Render()); err != nil {
			return err
		}
		if err := checkJSONLFailure(n, data, spec); err != nil {
			return err
		}
	}
	return nil
}

// compareJSONLLines compares a fixture file with its spec's rendering,
// line by line. JSON lines compare as values, so key order and spacing
// in the file do not matter.
func compareJSONLLines(name string, file, want []byte) error {
	got := strings.Split(strings.TrimSuffix(string(file), "\n"), "\n")
	exp := strings.Split(strings.TrimSuffix(string(want), "\n"), "\n")
	for i := 0; i < len(got) || i < len(exp); i++ {
		switch {
		case i >= len(got):
			return fmt.Errorf("fixture %q: constant record %s (line %d) has no fixture line", name, describeJSONLLine(exp[i]), i+1)
		case i >= len(exp):
			return fmt.Errorf("fixture %q: line %d %s has no constant record", name, i+1, describeJSONLLine(got[i]))
		case !sameJSONLLine(got[i], exp[i]):
			return fmt.Errorf("fixture %q: line %d %s does not match its constant record %s", name, i+1, describeJSONLLine(got[i]), describeJSONLLine(exp[i]))
		}
	}
	return nil
}

func sameJSONLLine(a, b string) bool {
	if strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return strings.TrimSpace(a) == strings.TrimSpace(b)
	}
	var va, vb any
	if json.Unmarshal([]byte(a), &va) != nil || json.Unmarshal([]byte(b), &vb) != nil {
		return a == b
	}
	return reflect.DeepEqual(va, vb)
}

// describeJSONLLine names a line by its kind and IDs, for drift errors.
func describeJSONLLine(line string) string {
	if strings.TrimSpace(line) == "" {
		return "(blank)"
	}
	var obj map[string]any
	if json.Unmarshal([]byte(line), &obj) != nil {
		return "(not JSON)"
	}
	var parts []string
	for _, k := range []string{"kind", "conversation", "id"} {
		if v, ok := obj[k]; ok {
			parts = append(parts, fmt.Sprintf("%s=%v", k, v))
		}
	}
	return "(" + strings.Join(parts, " ") + ")"
}

// checkJSONLFailure proves a fixture's declared failure line and
// reason against the parser.
func checkJSONLFailure(name string, data []byte, spec JSONLFixtureSpec) error {
	_, err := jsonl.Parse(bytes.NewReader(data))
	var ce *ingest.Error
	switch {
	case spec.FailLine == 0 && err != nil:
		return fmt.Errorf("fixture %q: parser refuses it (%v), constants declare no failure", name, err)
	case spec.FailLine == 0:
		return nil
	case err == nil:
		return fmt.Errorf("fixture %q: parser accepts it, constants declare a failure at line %d", name, spec.FailLine)
	case !errors.As(err, &ce) || ce.Line != spec.FailLine || ce.Detail != spec.FailReason:
		return fmt.Errorf("fixture %q: parser fails with %v, constants declare line %d (%s)", name, err, spec.FailLine, spec.FailReason)
	}
	return nil
}
