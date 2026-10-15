package acceptance

// The Topic caps and size limits over the real binaries (Topics PRD CE-2,
// CE-3, CE-10, CE-11, CE-22 and, below them, CE-4, CE-6, CE-12 and CE-16;
// Epic 6b): `recall topic add` as a one-shot CLI child and recall_topic_add
// over a real `recall serve`, every refusal compared across the surfaces with
// testkit.CheckTopicEquivalence and then with the catalogue text built from
// core's constructors.
//
// Groups, by top-level test:
//
//   - TestTopicCaps_DefaultTopicCapRefusesTheNextTopic (CE-2).
//   - TestTopicCaps_LoweredTopicCapDeletesNothing (CE-3, including the
//     lowered `max_topics` below the Topics already stored).
//   - TestTopicCaps_ValueCapAtTheCap and TestTopicCaps_StorageCapAtTheCap
//     (CE-10): an add of only present values checks no cap, a new value at
//     the cap is refused, and it works once the cap is raised.
//   - TestTopicCaps_LoweredSizeCaps (CE-11).
//   - TestTopicCaps_ConfigIsReadFromTheFileOnly (CE-22).
//   - TestTopicCaps_PerCallLimitRefusesWithTheTrueTotal and
//     TestTopicCaps_JustUnderThePerCallLimitOnEveryTransport (CE-6).
//   - TestTopicCaps_EmbeddingBoundAfterTheCapsChange (CE-16, value parts).
//   - TestTopicCapsConcurrent_* (CE-4, CE-12): concurrent adds from MCP
//     sessions and CLI processes against a cap, repeated on fresh
//     deployments, asserted per outcome (no timing).
//
// The reads over lowered caps (SR-4.3, SR-9.1, KV-6, CE-26; Epic 7): a read
// never checks a cap, so with every cap lowered below what is stored get and
// list still deliver everything, byte for byte, to the bot and to admin
// naming it, and the list's usage is the usage read's own answer:
// TestTopicCaps_ReadsDeliverEverythingOverLoweredCaps (count and storage caps)
// and TestTopicCaps_ReadsDeliverOverSizeKeysAndValues (the size caps); both
// also run lexical search over the lowered caps, which finds every value
// (CE-3, CE-11; Task t2.f43.6i.uz).
//
// Remove and delete over the caps (Epic 8, Task t2.f43.6i.3j; PRD CE-2, CE-3,
// CE-6, CE-10, CE-11, CE-14): neither operation checks a count, storage or
// size cap, so they work over every lowered cap and free what they remove;
// only the per-call limit applies to a remove.
//
//   - TestTopicCaps_DefaultTopicCapRefusesTheNextTopic also deletes and
//     removes at the cap and creates a new Topic in each freed slot (CE-2).
//   - TestTopicCaps_RemoveAndDeleteOverLoweredCaps (CE-3, CE-10) and
//     TestTopicCaps_RemoveAndDeleteOverSizeCaps (CE-11).
//   - TestTopicCaps_RemoveOverThePerCallLimitChangesNothing and
//     TestTopicCaps_RemoveJustUnderThePerCallLimitOnEveryTransport (CE-6).
//   - TestTopicCapsConcurrent_AddsAndDeletesKeepUsageExact (CE-14).
//
// Aliases over the caps (Epic 10, Task t2.f43.fz.mb; CE-1, CE-2, CE-3, CE-5,
// CE-6, CE-7, CE-9, CE-10, CE-12, CE-13, CE-16 and AM-16), at the end of the
// file: alias add and alias remove as CLI children and over MCP.
//
//   - TestTopicCaps_AliasBytesAreCountedInUsageExactly (CE-9, AM-16).
//   - TestTopicCaps_AliasAddAtTheStorageCap (CE-1, CE-10).
//   - TestTopicCaps_AliasesAtTheTopicCap (CE-2) and
//     TestTopicCaps_AliasesBelowALoweredTopicCap (CE-3).
//   - TestTopicCaps_AliasKeyCapAndInvalidAliasesChangeNothing (CE-5, CE-7,
//     AM-16).
//   - TestTopicCaps_AliasPerCallLimitRefusesWithTheTrueTotal (CE-6).
//   - TestTopicCaps_AliasEmbeddingBoundAfterTheCapsChange (CE-16, alias part).
//   - TestTopicCapsConcurrent_AliasAddsAndAddsNeverPassTheStorageCap (CE-12)
//     and TestTopicCapsConcurrent_LargeValueAndAliasNeverPassTheBound (CE-13).
//
// Every test starts its own deployment and calls t.Parallel().

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// capWantUsage requires the bot's usage to be topics Topics, values values
// and bytes bytes under caps.
func capWantUsage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, caps testkit.TopicsCaps, topics, values, bytes int64) {
	t.Helper()
	want := core.TopicUsageResult{
		TopicsUsed: topics, TopicsLimit: caps.MaxTopics,
		ValuesUsed: values, ValuesLimit: caps.MaxValues,
		BytesUsed: bytes, BytesLimit: caps.MaxStorageBytes,
	}
	if got := kvUsage(t, ctx, d); got != want {
		t.Errorf("usage %+v; want %+v", got, want)
	}
}

// capRefused requires req to be refused on both surfaces with one text, want.
func capRefused(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label string, req testkit.TopicRequest, want *core.TopicError) {
	t.Helper()
	results := d.Topic(t, ctx, req, kvBot(d))
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Errorf("%s: %v", label, err)
	}
	for surface, r := range results {
		if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != want.Error() {
			t.Errorf("%s on %s: text %q, rejected %v, err %v; want the refusal %q", label, surface, text, rejected, err, want.Error())
		}
	}
}

// capRestart stops serve, writes caps to topics.yaml and starts it again.
func capRestart(t *testing.T, d *testkit.MatrixDeployment, caps testkit.TopicsCaps) {
	t.Helper()
	d.Stop(t)
	testkit.TopicsConfigOfCaps(caps).Write(t, d.StateDir)
	d.Start(t)
}

// capSurface alternates the surface by index, so a loop's calls use both.
func capSurface(i int) string {
	if i%2 == 0 {
		return testkit.StatusSurfaceMCP
	}
	return testkit.StatusSurfaceCLI
}

func TestTopicCaps_DefaultTopicCapRefusesTheNextTopic(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	caps := testkit.TopicsConfigDefaults()
	keys := testkit.TopicAddDefaultCapKeys()
	limit := int(caps.MaxTopics)
	value := testkit.TopicAddValueFirst

	var bytes int64
	for i, key := range keys[:limit] {
		kvWantAdd(t, "add "+key, kvAddOn(t, ctx, d, capSurface(i), topicAddReq(key, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		bytes += int64(len(key) + len(value))
	}
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, caps.MaxTopics, bytes)

	// The Topic over the cap is refused with nothing written.
	capRefused(t, ctx, d, "the Topic over the cap", topicAddReq(keys[limit], value), core.TopicCapTopicsError(caps.MaxTopics, caps.MaxTopics))
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, caps.MaxTopics, bytes)

	// At the cap, existing values still report already_present and an
	// existing Topic takes a new value, through its display key and through
	// another form of it.
	kvWantAdd(t, "present value over MCP", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[0], value)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	kvWantAdd(t, "present value over the CLI", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[1], value)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	kvWantAdd(t, "new value, display key", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[2], testkit.TopicAddValueSecond)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "new value, folded key", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(strings.ToUpper(keys[3]), testkit.TopicAddValueSecond)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, caps.MaxTopics+2, bytes+2*int64(len(testkit.TopicAddValueSecond)))

	// Deleting one Topic at the cap frees its slot (CE-2): the next new Topic
	// is created, and the one after is refused again. keys[2] holds two values.
	second := testkit.TopicAddValueSecond
	bytes += 2 * int64(len(second))
	freed := keys[2]
	del := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceMCP, topicDeleteReq(freed))
	if !del.Found || del.ValuesRemoved != 2 {
		t.Errorf("delete at the cap: %+v; want found with 2 values removed", del)
	}
	kvWantGone(t, ctx, d, freed)
	bytes -= int64(len(freed) + len(value) + len(second))
	capWantUsage(t, ctx, d, caps, caps.MaxTopics-1, caps.MaxTopics, bytes)
	extra := testkit.TopicAddKeys(limit + 3)[limit+1:]
	kvWantAdd(t, "a new Topic after the delete", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(extra[0], value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	bytes += int64(len(extra[0]) + len(value))
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, caps.MaxTopics+1, bytes)
	capRefused(t, ctx, d, "the next new Topic after the slot was refilled", topicAddReq(extra[1], value), core.TopicCapTopicsError(caps.MaxTopics, caps.MaxTopics))

	// Removing a Topic's last value deletes it and frees its slot the same way.
	last := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(keys[0], value))
	kvWantRemove(t, "remove the last value at the cap", last, true, true, testkit.TopicOutcomes(core.TopicOutcomeRemoved, 1))
	kvWantAdd(t, "a new Topic after the last-value remove", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(extra[1], value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRefused(t, ctx, d, "the next new Topic after the second slot was refilled", topicAddReq(keys[limit], value), core.TopicCapTopicsError(caps.MaxTopics, caps.MaxTopics))
}

func TestTopicCaps_LoweredTopicCapDeletesNothing(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	lowered := testkit.TopicAddLoweredTopicCap()
	d := kvStart(t, &lowered.Caps)
	keys, value := lowered.Keys, testkit.TopicAddValueFirst
	var bytes int64
	for i, key := range keys[:lowered.Limit] {
		kvWantAdd(t, "add "+key, kvAddOn(t, ctx, d, capSurface(i), topicAddReq(key, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		bytes += int64(len(key) + len(value))
	}
	capRefused(t, ctx, d, "the Topic over the lowered cap", topicAddReq(keys[lowered.Limit], value), core.TopicCapTopicsError(lowered.Limit, lowered.Limit))

	// Lowered below the Topics already stored: nothing is deleted, adds to
	// existing Topics keep working, creating is refused.
	below := lowered.Caps.With(testkit.TopicsConfigKeyMaxTopics, lowered.Limit-1)
	capRestart(t, d, below)
	capWantUsage(t, ctx, d, below, lowered.Limit, lowered.Limit, bytes)
	kvWantAdd(t, "present value", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[0], value)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	kvWantAdd(t, "new value in an existing Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[1], testkit.TopicAddValueSecond)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	bytes += int64(len(testkit.TopicAddValueSecond))
	capRefused(t, ctx, d, "creating over a lowered cap", topicAddReq(keys[lowered.Limit], value), core.TopicCapTopicsError(lowered.Limit, below.MaxTopics))
	capWantUsage(t, ctx, d, below, lowered.Limit, lowered.Limit+1, bytes)

	// Raising the cap lets the Topic be created.
	raised := lowered.Caps.With(testkit.TopicsConfigKeyMaxTopics, lowered.Limit+1)
	capRestart(t, d, raised)
	kvWantAdd(t, "create after raising", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[lowered.Limit], value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "present after raising", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[lowered.Limit], value)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	capWantUsage(t, ctx, d, raised, lowered.Limit+1, lowered.Limit+2, bytes+int64(len(keys[lowered.Limit])+len(value)))
}

// capFixed is the Topic and values of the value and storage cap tests: a key
// holding three values, a fourth value the caps refuse and the bytes the
// three hold with the key.
type capFixed struct {
	key        string
	values     []string
	extra      string
	storedByte int64
}

func capFixedOf(lowered testkit.TopicAddLowered) capFixed {
	f := capFixed{
		key:    lowered.Keys[0],
		values: []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird},
		extra:  string(testkit.TopicAddValueOfSize(9, testkit.TopicStoreValueMinSize)),
	}
	f.storedByte = int64(len(f.key))
	for _, v := range f.values {
		f.storedByte += int64(len(v))
	}
	return f
}

// capHoldsAndRaises fills one Topic exactly to caps, requires the refusal of
// one more value and of a mixed call, then raises the caps to raised and
// requires the same calls to work.
func capHoldsAndRaises(t *testing.T, f capFixed, caps, raised testkit.TopicsCaps, refusal *core.TopicError) {
	t.Helper()
	ctx := topicStepCtx(t)
	d := kvStart(t, &caps)
	kvWantAdd(t, "fill to the cap", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(f.key, f.values...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(f.values)))
	capWantUsage(t, ctx, d, caps, 1, int64(len(f.values)), f.storedByte)

	// Only present values: no cap is checked.
	kvWantAdd(t, "only present values", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(f.key, f.values...)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(f.values)))
	kvWantAdd(t, "only present values over MCP", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(f.key, f.values[1])), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))

	// One new value, alone or among present ones, is refused with nothing
	// written.
	capRefused(t, ctx, d, "a new value at the cap", topicAddReq(f.key, f.extra), refusal)
	capRefused(t, ctx, d, "a mixed call at the cap", topicAddReq(f.key, f.values[0], f.extra), refusal)
	capWantUsage(t, ctx, d, caps, 1, int64(len(f.values)), f.storedByte)

	capRestart(t, d, raised)
	kvWantAdd(t, "mixed call after raising", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(f.key, f.values[0], f.extra)), false, []string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAdded})
	kvWantAdd(t, "repeat after raising", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(f.key, f.extra)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	capWantUsage(t, ctx, d, raised, 1, int64(len(f.values))+1, f.storedByte+int64(len(f.extra)))
}

func TestTopicCaps_ValueCapAtTheCap(t *testing.T) {
	t.Parallel()
	lowered := testkit.TopicAddLoweredValueCap()
	f := capFixedOf(lowered)
	if int64(len(f.values)) != lowered.Limit {
		t.Fatalf("the fixture's %d values do not fill the lowered value cap %d", len(f.values), lowered.Limit)
	}
	capHoldsAndRaises(t, f, lowered.Caps, lowered.Caps.With(testkit.TopicsConfigKeyMaxValues, lowered.Limit+1),
		core.TopicCapValuesError(lowered.Limit, lowered.Limit))
}

func TestTopicCaps_StorageCapAtTheCap(t *testing.T) {
	t.Parallel()
	f := capFixedOf(testkit.TopicAddLoweredValueCap())
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxStorageBytes, f.storedByte)
	capHoldsAndRaises(t, f, caps, caps.With(testkit.TopicsConfigKeyMaxStorageBytes, f.storedByte+int64(len(f.extra))),
		core.TopicCapStorageError(f.storedByte, f.storedByte))
}

func TestTopicCaps_LoweredSizeCaps(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	s := testkit.TopicSizeScenarioOf()
	d := kvStart(t, nil)
	kvWantAdd(t, "create under the default caps", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, s.FirstValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRestart(t, d, s.Caps)

	// The stored value is over the lowered value cap: re-adding it is no
	// write and checks no cap. An existing Topic's key is over the lowered
	// key cap: the key cap applies only to a Topic a call creates.
	kvWantAdd(t, "over-cap stored value", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(s.Key, s.FirstValue)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
	kvWantAdd(t, "new value at the value cap", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, s.FitValue)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRefused(t, ctx, d, "a new value over the value cap", topicAddReq(s.Key, s.FitValue, s.OverValue),
		core.TopicValueTooLargeError(1, s.OverSize, s.Caps.MaxValueBytes))
	capRefused(t, ctx, d, "a new Topic over the key cap", topicAddReq(s.OverKey, s.FitValue),
		core.TopicKeyTooLargeError(s.OverKeySize, s.Caps.MaxKeyBytes))
	kvWantAdd(t, "new Topic at the key cap", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(s.FitKey, s.FitValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	want := int64(len(s.Key) + len(s.FirstValue) + len(s.FitValue) + len(s.FitKey) + len(s.FitValue))
	capWantUsage(t, ctx, d, s.Caps, 2, 3, want)
}

func TestTopicCaps_ConfigIsReadFromTheFileOnly(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	lowered := testkit.TopicAddLoweredTopicCap()
	keys := testkit.TopicAddKeys(int(lowered.Limit) + 2)
	value := testkit.TopicAddValueFirst
	d := kvStart(t, nil)
	for i, key := range keys[:lowered.Limit] {
		kvWantAdd(t, "add "+key, kvAddOn(t, ctx, d, capSurface(i), topicAddReq(key, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	}

	// A cap written while serve runs: the next CLI call enforces it.
	testkit.TopicsConfigOfCaps(lowered.Caps).Write(t, d.StateDir)
	next := keys[lowered.Limit]
	r, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(next, value), kvBot(d))
	if err != nil {
		t.Fatalf("RunCLITopic: %v", err)
	}
	if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != core.TopicCapTopicsError(lowered.Limit, lowered.Limit).Error() {
		t.Errorf("the CLI after the file changed: text %q, rejected %v, err %v; want the Topic cap refusal", text, rejected, err)
	}

	// After a restart both surfaces enforce it.
	capRestart(t, d, lowered.Caps)
	capRefused(t, ctx, d, "both surfaces after the restart", topicAddReq(next, value), core.TopicCapTopicsError(lowered.Limit, lowered.Limit))

	// With the defaults in the file and every spelling of the Topic cap in
	// the environment, neither surface reads the environment.
	d.Stop(t)
	testkit.TopicsConfigOfCaps(testkit.TopicsConfigDefaults()).Write(t, d.StateDir)
	var env []string
	for _, name := range testkit.TopicsConfigEnvNames(testkit.TopicsConfigKeyMaxTopics) {
		env = append(env, name+"="+strconv.FormatInt(lowered.Limit, 10))
	}
	d.SetEnv(t, env...)
	d.Start(t)
	kvWantAdd(t, "create over MCP with the environment set", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(next, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "create over the CLI with the environment set", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[lowered.Limit+1], value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	if got := kvUsage(t, ctx, d); got.TopicsLimit != testkit.TopicsConfigDefaults().MaxTopics {
		t.Errorf("topics_limit %d with the environment set; want the file's %d", got.TopicsLimit, testkit.TopicsConfigDefaults().MaxTopics)
	}
}

// capInputReq is an add of items to key, read by the CLI from file or
// standard input and sent over MCP as array elements.
func capInputReq(key string, mode testkit.TopicInputMode, items [][]byte) testkit.TopicRequest {
	req := topicAddReq(key)
	req.Input = testkit.TopicInput{Mode: mode, Items: testkit.TopicItemStrings(items)}
	return req
}

func TestTopicCaps_PerCallLimitRefusesWithTheTrueTotal(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	cases := testkit.TopicAddCallLimitCases()
	key := testkit.TopicAddKeys(1)[0]

	// Over by one byte, with duplicates counted, and far over: refused on
	// both surfaces with the true total, nothing written.
	capRefused(t, ctx, d, "over by one byte, from a file", capInputReq(key, testkit.TopicInputFile, cases.OverByOne),
		core.TopicValuesOverCallLimitError(cases.OverByOneTotal))
	capRefused(t, ctx, d, "far over, from standard input", capInputReq(key, testkit.TopicInputStdin, cases.FarOver),
		core.TopicValuesOverCallLimitError(cases.FarOverTotal))
	capWantUsage(t, ctx, d, testkit.TopicsConfigDefaults(), 0, 0, 0)

	// Exactly at the limit with duplicates counted is within it.
	kvWantAdd(t, "exactly at the limit", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, capInputReq(key, testkit.TopicInputStdin, cases.Repeated)), true, cases.RepeatedOutcomes)
}

func TestTopicCaps_JustUnderThePerCallLimitOnEveryTransport(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	items := testkit.TopicAddCallLimitCases().EscapeHeavy
	values := testkit.TopicItemStrings(items)
	if encoded := testkit.TopicAddEncodedSize(items); encoded <= core.TopicPerCallLimit {
		t.Fatalf("the escape-heavy values encode to %d bytes; want more than the %d-byte limit so the test shows the limit counts decoded bytes", encoded, core.TopicPerCallLimit)
	}
	keys := testkit.TopicAddKeys(4)
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(testkit.RosterBotFresh.Poster))
	want := testkit.TopicOutcomes(core.TopicOutcomeAdded, len(values))

	kvWantAdd(t, "Streamable HTTP", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[0], values...)), true, want)
	bridged := kvBridgeAdd(t, ctx, bridge.Session, testkit.TopicRawArgsAddBytes(keys[1], values))
	if bridged.Add == nil {
		t.Fatalf("over the mcp-stdio bridge: %+v; want an add result", bridged)
	}
	kvWantAdd(t, "mcp-stdio bridge", *bridged.Add, true, want)
	kvWantAdd(t, "CLI from a file", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, capInputReq(keys[2], testkit.TopicInputFile, items)), true, want)
	kvWantAdd(t, "CLI from standard input", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, capInputReq(keys[3], testkit.TopicInputStdin, items)), true, want)

	var valueBytes, keyBytes int64
	for _, v := range values {
		valueBytes += int64(len(v))
	}
	for _, k := range keys {
		keyBytes += int64(len(k))
	}
	n := int64(len(keys))
	capWantUsage(t, ctx, d, testkit.TopicsConfigDefaults(), n, n*int64(len(values)), keyBytes+n*valueBytes)
}

func TestTopicCaps_EmbeddingBoundAfterTheCapsChange(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	s := testkit.TopicAddBypassScenario()
	d := kvStart(t, &s.CreateCaps)
	val := func(i, size int) string { return string(testkit.TopicAddValueOfSize(i, size)) }
	first, accepted, refused, fit, over := val(0, s.FirstSize), val(1, s.AcceptedSize), val(2, s.RefusedSize), val(3, s.FitSize), val(4, s.OverSize)
	kvWantAdd(t, "create under the first caps", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, first)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	// Under the second caps the value passes its own size cap and not the
	// bound against the long key: refused at tier 7 on both surfaces; a
	// smaller value is accepted, and so is the largest one that fits.
	capRestart(t, d, s.AddCaps)
	capRefused(t, ctx, d, "a value over the bound", topicAddReq(s.Key, refused), core.TopicValueBoundError(0, s.RefusedBound))
	kvWantAdd(t, "a smaller value", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(s.Key, accepted)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "the largest value that fits", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, fit)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRefused(t, ctx, d, "one byte over the largest", topicAddReq(s.Key, accepted, over), core.TopicValueBoundError(1, s.OverBound))
	capWantUsage(t, ctx, d, s.AddCaps, 1, 3, int64(len(s.Key)+len(first)+len(accepted)+len(fit)))
}

// capRaceOutcome is one concurrent call's result.
type capRaceOutcome struct {
	req testkit.TopicRequest
	res testkit.TopicResult
	err error
}

// capRaceRounds is how many times a concurrency scenario runs, each on its
// own deployment.
const capRaceRounds = 3

// capMixedRaceRounds is capRaceRounds for the add-and-delete race, whose
// interleavings are the likeliest to expose a usage miscount.
const capMixedRaceRounds = 10

// capRace runs every request of s at once, alternating Streamable HTTP
// sessions and CLI processes, and requires each to be a success or the
// scenario's refusal; then it requires the usage to equal what the successes
// stored, within the caps, and every success to be stored and every refusal
// still refused.
func capRace(t *testing.T, s testkit.TopicRaceScenario) {
	t.Helper()
	ctx := topicStepCtx(t)
	d := kvStart(t, &s.Caps)
	bot := kvBot(d)
	out := make([]capRaceOutcome, len(s.Requests))
	var wg sync.WaitGroup
	for i, req := range s.Requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := capRaceOutcome{req: req}
			if i%2 == 0 {
				o.res, o.err = testkit.RunMCPTopic(ctx, d.Serve, req, bot)
			} else {
				o.res, o.err = testkit.RunCLITopic(ctx, d.CLI, req, bot)
			}
			out[i] = o
		}()
	}
	wg.Wait()

	var topics, values, bytes int64
	for i, o := range out {
		if o.err != nil {
			t.Errorf("call %d: %v", i, o.err)
			continue
		}
		if text, rejected, _, err := testkit.TopicCanonical(o.res); err != nil || (rejected && text != s.Refusal.Error()) {
			t.Errorf("call %d: text %q, rejected %v, err %v; want a success or %q", i, text, rejected, err, s.Refusal.Error())
			continue
		}
		if o.res.Rejected() {
			continue
		}
		if o.res.Add == nil || strings.Join(o.res.Add.Outcomes, ",") != strings.Join(testkit.TopicOutcomes(core.TopicOutcomeAdded, len(o.req.Values)), ",") {
			t.Errorf("call %d: result %+v; want every value added", i, o.res.Add)
			continue
		}
		values += int64(len(o.req.Values))
		for _, v := range o.req.Values {
			bytes += int64(len(v))
		}
		if o.res.Add.Created {
			topics++
			bytes += int64(len(*o.req.Key))
		}
	}
	// Every distinct add beyond the cap is refused, so the cap is reached
	// exactly and never passed.
	if topics != s.FitTopics || values != s.FitValues {
		t.Errorf("%d Topics and %d values stored; want %d and %d", topics, values, s.FitTopics, s.FitValues)
	}
	capWantUsage(t, ctx, d, s.Caps, topics, values, bytes)

	// Each success is stored (a repeat finds it present, and no cap is
	// checked) and each refusal left nothing (a repeat is refused again).
	for i, o := range out {
		if o.err != nil {
			continue
		}
		if o.res.Rejected() {
			capRefused(t, ctx, d, "repeat of the refused call "+strconv.Itoa(i), o.req, s.Refusal)
			continue
		}
		kvWantAdd(t, "repeat of call "+strconv.Itoa(i), kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, o.req), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(o.req.Values)))
	}
	capWantUsage(t, ctx, d, s.Caps, topics, values, bytes)
}

func TestTopicCapsConcurrent_TopicCapIsNeverPassed(t *testing.T) {
	t.Parallel()
	for round := range capRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capRace(t, testkit.TopicRaceTopics())
		})
	}
}

func TestTopicCapsConcurrent_ValueCapIsNeverPassed(t *testing.T) {
	t.Parallel()
	for round := range capRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capRace(t, testkit.TopicRaceValues())
		})
	}
}

func TestTopicCapsConcurrent_StorageCapIsNeverPassed(t *testing.T) {
	t.Parallel()
	for round := range capRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capRace(t, testkit.TopicRaceStorage())
		})
	}
}

// capReaders are the two callers that read the bot's Topics: the bot, and
// admin naming the bot as `owner`.
func capReaders(d *testkit.MatrixDeployment) map[string]func(testkit.TopicRequest) (testkit.TopicRequest, testkit.SurfaceCaller) {
	return map[string]func(testkit.TopicRequest) (testkit.TopicRequest, testkit.SurfaceCaller){
		"bot": func(r testkit.TopicRequest) (testkit.TopicRequest, testkit.SurfaceCaller) { return r, kvBot(d) },
		"admin naming the bot": func(r testkit.TopicRequest) (testkit.TopicRequest, testkit.SurfaceCaller) {
			r.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
			return r, d.Admin()
		},
	}
}

// capRequireListUsage requires every page of list's chain to carry want as
// its usage, and the usage read of the same caller to answer the same.
func capRequireListUsage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label string, req testkit.TopicRequest, c testkit.SurfaceCaller, want core.TopicUsageResult) {
	t.Helper()
	for i, p := range kvChain(t, ctx, d, req, c) {
		if p.List == nil || p.List.Usage != want {
			t.Errorf("%s: list page %d usage %+v; want %+v", label, i+1, p.List, want)
		}
	}
	usage := topicUsageReq()
	usage.Owner = req.Owner
	for surface, r := range d.Topic(t, ctx, usage, c) {
		if r.Rejected() || r.Usage == nil || *r.Usage != want {
			t.Errorf("%s: usage on %s: rejected %v (%q), %+v; want %+v", label, surface, r.Rejected(), r.ErrorText, r.Usage, want)
		}
	}
}

// capRequireSearch requires the lexical search of text, across the bot's
// Topics, to find exactly want on both surfaces for the reader as makes it.
func capRequireSearch(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, as func(testkit.TopicRequest) (testkit.TopicRequest, testkit.SurfaceCaller), label, text string, want []testkit.TopicSearchHit) {
	t.Helper()
	req, c := as(tsLexical(text))
	tsRequireHits(t, label, tsSearch(t, ctx, matrixTopicTarget(d), req, c), false, want)
}

func TestTopicCaps_ReadsDeliverEverythingOverLoweredCaps(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	keys := testkit.TopicAddKeys(3)
	first := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	var bytes, values int64
	for i, k := range keys {
		vals := first[:1]
		if i == 0 {
			vals = first
		}
		kvAddOn(t, ctx, d, capSurface(i), topicAddReq(k, vals...))
		bytes += int64(len(k))
		for _, v := range vals {
			bytes += int64(len(v))
		}
		values += int64(len(vals))
	}
	// Every count and storage cap is below what is stored.
	caps := testkit.TopicsConfigDefaults().
		With(testkit.TopicsConfigKeyMaxTopics, int64(len(keys)-1)).
		With(testkit.TopicsConfigKeyMaxValues, values-1).
		With(testkit.TopicsConfigKeyMaxStorageBytes, bytes-1)
	capRestart(t, d, caps)
	want := core.TopicUsageResult{
		TopicsUsed: int64(len(keys)), TopicsLimit: caps.MaxTopics,
		ValuesUsed: values, ValuesLimit: caps.MaxValues,
		BytesUsed: bytes, BytesLimit: caps.MaxStorageBytes,
	}
	wantList := []string{testkit.TopicListItem(keys[0], nil, int64(len(first)))}
	for _, k := range keys[1:] {
		wantList = append(wantList, testkit.TopicListItem(k, nil, 1))
	}
	for name, as := range capReaders(d) {
		t.Run(name, func(t *testing.T) {
			getReq, c := as(kvGetReq(keys[0]))
			kvRequireItems(t, "get", kvChain(t, ctx, d, getReq, c), first)
			listReq, c := as(testkit.TopicRequest{Op: testkit.TopicOpList})
			kvRequireItems(t, "list", kvChain(t, ctx, d, listReq, c), wantList)
			capRequireListUsage(t, ctx, d, "over lowered counts", listReq, c, want)
			// Search checks no cap either (CE-3): every value is found, by its
			// own words and by its Topic's key.
			var onKey []testkit.TopicSearchHit
			for _, v := range first {
				onKey = append(onKey, testkit.TopicSearchHit{DisplayKey: keys[0], Value: v})
			}
			capRequireSearch(t, ctx, d, as, "key of the first Topic", keys[0], onKey)
			capRequireSearch(t, ctx, d, as, "first value", first[0], []testkit.TopicSearchHit{{DisplayKey: keys[0], Value: first[0]}, {DisplayKey: keys[1], Value: first[0]}, {DisplayKey: keys[2], Value: first[0]}})
			for _, v := range first[1:] {
				capRequireSearch(t, ctx, d, as, "value "+v, v, []testkit.TopicSearchHit{{DisplayKey: keys[0], Value: v}})
			}
		})
	}
}

func TestTopicCaps_ReadsDeliverOverSizeKeysAndValues(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	s := testkit.TopicSizeScenarioOf()
	if int64(len(s.Key)) <= s.Caps.MaxKeyBytes || int64(len(s.FirstValue)) <= s.Caps.MaxValueBytes {
		t.Fatalf("premise: the key (%d bytes) and first value (%d bytes) are not over the lowered caps %d and %d", len(s.Key), len(s.FirstValue), s.Caps.MaxKeyBytes, s.Caps.MaxValueBytes)
	}
	d := kvStart(t, nil)
	kvWantAdd(t, "create under the default caps", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, s.FirstValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRestart(t, d, s.Caps)
	want := core.TopicUsageResult{
		TopicsUsed: 1, TopicsLimit: s.Caps.MaxTopics,
		ValuesUsed: 1, ValuesLimit: s.Caps.MaxValues,
		BytesUsed: int64(len(s.Key) + len(s.FirstValue)), BytesLimit: s.Caps.MaxStorageBytes,
	}
	for name, as := range capReaders(d) {
		t.Run(name, func(t *testing.T) {
			getReq, c := as(kvGetReq(s.Key))
			pages := kvChain(t, ctx, d, getReq, c)
			kvRequireItems(t, "get", pages, []string{s.FirstValue})
			if g := pages[0].Get; g == nil || g.DisplayKey != s.Key {
				t.Errorf("get: %+v; want the over-size key %q byte for byte", g, s.Key)
			}
			listReq, c := as(testkit.TopicRequest{Op: testkit.TopicOpList})
			kvRequireItems(t, "list", kvChain(t, ctx, d, listReq, c), []string{testkit.TopicListItem(s.Key, nil, 1)})
			capRequireListUsage(t, ctx, d, "over lowered sizes", listReq, c, want)
			// Search checks no size cap either (CE-11): the over-size value is
			// found by its own text and by the over-size key's.
			hit := []testkit.TopicSearchHit{{DisplayKey: s.Key, Value: s.FirstValue}}
			capRequireSearch(t, ctx, d, as, "over-size value", s.FirstValue, hit)
			capRequireSearch(t, ctx, d, as, "over-size key", s.Key, hit)
		})
	}
}

func TestTopicCaps_RemoveAndDeleteOverLoweredCaps(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	keys := testkit.TopicAddKeys(3)
	first := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[0], first...))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[1], first[0]))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(keys[2], first[0]))
	values := int64(len(first)) + 2
	bytes := kvKeyBytes(keys) + kvValueBytes(first...) + 2*kvValueBytes(first[0])

	// Every count and storage cap is below what is stored.
	caps := testkit.TopicsConfigDefaults().
		With(testkit.TopicsConfigKeyMaxTopics, int64(len(keys)-1)).
		With(testkit.TopicsConfigKeyMaxValues, values-1).
		With(testkit.TopicsConfigKeyMaxStorageBytes, bytes-1)
	capRestart(t, d, caps)
	capWantUsage(t, ctx, d, caps, int64(len(keys)), values, bytes)

	// A remove of present and absent values, a remove of the last value and
	// a delete all work, and each frees what it removed.
	res := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(keys[0], first[0], topicRuntimeValue(t, testkit.TopicValuePrefixNeverStored), first[2]))
	kvWantRemove(t, "remove over every lowered cap", res, true, false, []string{core.TopicOutcomeRemoved, core.TopicOutcomeNotPresent, core.TopicOutcomeRemoved})
	values -= 2
	bytes -= kvValueBytes(first[0], first[2])
	capWantUsage(t, ctx, d, caps, int64(len(keys)), values, bytes)

	res = kvRemoveOn(t, ctx, d, testkit.StatusSurfaceMCP, topicRemoveReq(keys[1], first[0]))
	kvWantRemove(t, "remove the last value over lowered caps", res, true, true, testkit.TopicOutcomes(core.TopicOutcomeRemoved, 1))
	values--
	bytes -= int64(len(keys[1])) + kvValueBytes(first[0])
	capWantUsage(t, ctx, d, caps, int64(len(keys))-1, values, bytes)

	del := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceCLI, topicDeleteReq(keys[2]))
	if !del.Found || del.ValuesRemoved != 1 {
		t.Errorf("delete over lowered caps: %+v; want found with 1 value removed", del)
	}
	values--
	bytes -= int64(len(keys[2])) + kvValueBytes(first[0])
	capWantUsage(t, ctx, d, caps, 1, values, bytes)
	kvWantGone(t, ctx, d, keys[1], keys[2])
	kvWantList(t, ctx, d, testkit.TopicListItem(keys[0], nil, 1))

	// What is left is still removable, whole.
	del = kvDeleteOn(t, ctx, d, testkit.StatusSurfaceMCP, topicDeleteReq(keys[0]))
	if !del.Found || del.ValuesRemoved != 1 {
		t.Errorf("delete of the last Topic: %+v; want found with 1 value removed", del)
	}
	capWantUsage(t, ctx, d, caps, 0, 0, 0)
}

func TestTopicCaps_RemoveAndDeleteOverSizeCaps(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	s := testkit.TopicSizeScenarioOf()
	d := kvStart(t, nil)
	other := testkit.TopicAddKeys(1)[0]
	kvWantAdd(t, "create under the default caps", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Key, s.FirstValue, s.FitValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 2))
	kvWantAdd(t, "a second Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(other, s.OverValue)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capRestart(t, d, s.Caps)

	// A stored value over the lowered value cap is removed by its exact text;
	// a value over the cap that is not stored is no refusal, only not_present;
	// a key over the lowered key cap is found and acted on.
	res := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(s.Key, s.FirstValue, s.OverValue))
	kvWantRemove(t, "remove a stored over-cap value", res, true, false, []string{core.TopicOutcomeRemoved, core.TopicOutcomeNotPresent})
	want := core.TopicUsageResult{
		TopicsUsed: 2, TopicsLimit: s.Caps.MaxTopics,
		ValuesUsed: 2, ValuesLimit: s.Caps.MaxValues,
		BytesUsed: int64(len(s.Key)+len(s.FitValue)) + int64(len(other)+len(s.OverValue)), BytesLimit: s.Caps.MaxStorageBytes,
	}
	if got := kvUsage(t, ctx, d); got != want {
		t.Errorf("usage %+v; want %+v", got, want)
	}
	res = kvRemoveOn(t, ctx, d, testkit.StatusSurfaceMCP, topicRemoveReq(other, s.OverValue))
	kvWantRemove(t, "remove the last over-cap value of an over-cap-valued Topic", res, true, true, testkit.TopicOutcomes(core.TopicOutcomeRemoved, 1))

	// Neither an over-cap key nor an over-cap value is refused where nothing
	// exists to act on.
	res = kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(s.OverKey, s.OverValue))
	kvWantRemove(t, "remove from an absent over-cap key", res, false, false, testkit.TopicOutcomes(core.TopicOutcomeNotPresent, 1))
	if del := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceMCP, topicDeleteReq(s.OverKey)); del.Found || del.ValuesRemoved != 0 {
		t.Errorf("delete of an absent over-cap key: %+v; want not found", del)
	}

	del := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceCLI, topicDeleteReq(s.Key))
	if !del.Found || del.ValuesRemoved != 1 {
		t.Errorf("delete of the over-cap key: %+v; want found with 1 value removed", del)
	}
	kvWantGone(t, ctx, d, s.Key, other)
	capWantUsage(t, ctx, d, s.Caps, 0, 0, 0)
}

// capRemoveInputReq is a remove of items from key, read by the CLI from file
// or standard input and sent over MCP as array elements.
func capRemoveInputReq(key string, mode testkit.TopicInputMode, items [][]byte) testkit.TopicRequest {
	req := capInputReq(key, mode, items)
	req.Op = testkit.TopicOpRemove
	return req
}

func TestTopicCaps_RemoveOverThePerCallLimitChangesNothing(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	cases := testkit.TopicAddCallLimitCases()
	key := testkit.TopicAddKeys(1)[0]
	stored := cases.Repeated[0]
	kvWantAdd(t, "store the value the removes name", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, string(stored))), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	usage := kvUsage(t, ctx, d)

	// Over by one byte (duplicates counted) and far over: refused with the
	// true total on both surfaces, the stored value untouched.
	capRefused(t, ctx, d, "remove over by one byte, from a file", capRemoveInputReq(key, testkit.TopicInputFile, cases.OverByOne),
		core.TopicValuesOverCallLimitError(cases.OverByOneTotal))
	capRefused(t, ctx, d, "remove far over, from standard input", capRemoveInputReq(key, testkit.TopicInputStdin, cases.FarOver),
		core.TopicValuesOverCallLimitError(cases.FarOverTotal))
	if got := kvUsage(t, ctx, d); got != usage {
		t.Errorf("usage %+v after the refused removes; want %+v", got, usage)
	}
	kvRequireItems(t, "get after the refused removes", kvChain(t, ctx, d, kvGetReq(key), kvBot(d)), []string{string(stored)})

	// Exactly at the limit with duplicates counted is within it.
	res := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, capRemoveInputReq(key, testkit.TopicInputStdin, cases.Repeated))
	kvWantRemove(t, "remove exactly at the limit", res, true, true, append([]string{core.TopicOutcomeRemoved}, testkit.TopicOutcomes(core.TopicOutcomeNotPresent, len(cases.Repeated)-1)...))
	kvWantGone(t, ctx, d, key)
}

func TestTopicCaps_RemoveJustUnderThePerCallLimitOnEveryTransport(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	items := testkit.TopicAddCallLimitCases().EscapeHeavy
	values := testkit.TopicItemStrings(items)
	if encoded := testkit.TopicAddEncodedSize(items); encoded <= core.TopicPerCallLimit {
		t.Fatalf("the escape-heavy values encode to %d bytes; want more than the %d-byte limit so the test shows the limit counts decoded bytes", encoded, core.TopicPerCallLimit)
	}
	keys := testkit.TopicAddKeys(4)
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(testkit.RosterBotFresh.Poster))
	want := testkit.TopicOutcomes(core.TopicOutcomeRemoved, len(values))
	for _, k := range keys {
		kvWantAdd(t, "store the values under "+k, kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, capInputReq(k, testkit.TopicInputFile, items)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(values)))
	}

	kvWantRemove(t, "Streamable HTTP", kvRemoveOn(t, ctx, d, testkit.StatusSurfaceMCP, topicRemoveReq(keys[0], values...)), true, true, want)

	op, err := testkit.TopicOperationFor(testkit.TopicOpRemove)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	raw, err := json.Marshal(map[string]any{"key": keys[1], "values": values})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	bridged := callBridgeRaw(t, ctx, bridge.Session, op, raw)
	var viaBridge core.TopicRemoveResult
	if bridged.IsError {
		t.Fatalf("over the mcp-stdio bridge: refused %q; want a remove result", bridged.ErrorText)
	}
	if err := json.Unmarshal(bridged.Output, &viaBridge); err != nil {
		t.Fatalf("bridge remove result %q: %v", bridged.Output, err)
	}
	kvWantRemove(t, "mcp-stdio bridge", viaBridge, true, true, want)

	kvWantRemove(t, "CLI from a file", kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, capRemoveInputReq(keys[2], testkit.TopicInputFile, items)), true, true, want)
	kvWantRemove(t, "CLI from standard input", kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, capRemoveInputReq(keys[3], testkit.TopicInputStdin, items)), true, true, want)

	// Every remove took all of its Topic's values, so every Topic is gone.
	kvWantGone(t, ctx, d, keys...)
	capWantUsage(t, ctx, d, testkit.TopicsConfigDefaults(), 0, 0, 0)
}

// capMixedRace runs one round of concurrent adds and deletes of one owner's
// Topics, alternating Streamable HTTP sessions and CLI processes, and then
// requires the stored data and the usage to agree (CE-14).
func capMixedRace(t *testing.T) {
	t.Helper()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	const seeded, fresh = 8, 8
	keys := testkit.TopicAddKeys(seeded + fresh)
	seedValues := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
	for i, k := range keys[:seeded] {
		kvAddOn(t, ctx, d, capSurface(i), topicAddReq(k, seedValues...))
	}

	// Each seeded Topic is deleted while a new value is added to the odd
	// ones; each fresh Topic is added, and every third one is deleted as it
	// is being added. Either order of an add and a delete is a valid outcome;
	// no call may be refused.
	var reqs []testkit.TopicRequest
	for i, k := range keys[:seeded] {
		reqs = append(reqs, topicDeleteReq(k))
		if i%2 == 1 {
			reqs = append(reqs, topicAddReq(k, testkit.TopicAddValueThird))
		}
	}
	for i, k := range keys[seeded:] {
		reqs = append(reqs, topicAddReq(k, seedValues...))
		if i%3 == 0 {
			reqs = append(reqs, topicDeleteReq(k))
		}
	}
	errs := make([]error, len(reqs))
	results := make([]testkit.TopicResult, len(reqs))
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				results[i], errs[i] = testkit.RunMCPTopic(ctx, d.Serve, req, bot)
			} else {
				results[i], errs[i] = testkit.RunCLITopic(ctx, d.CLI, req, bot)
			}
		}()
	}
	wg.Wait()
	for i, r := range results {
		if errs[i] != nil {
			t.Errorf("call %d (%s): %v", i, reqs[i].Op, errs[i])
		} else if r.Rejected() {
			t.Errorf("call %d (%s): refused %q; want a result", i, reqs[i].Op, r.ErrorText)
		}
	}

	// All the work is done: nothing outstanding, no orphan rows, and every
	// owner's counters equal the totals recomputed from the stored data.
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	testkit.CheckTopicConsistency(t, d.StateDir)

	// And the reads agree with the usage: the list's Topics and values are
	// what usage counts, and each listed Topic's get delivers its values.
	pages := kvChain(t, ctx, d, testkit.TopicRequest{Op: testkit.TopicOpList}, bot)
	var topics, values int64
	for _, p := range pages {
		for _, row := range p.List.Results {
			topics++
			values += row.Values
			got := kvChain(t, ctx, d, kvGetReq(row.DisplayKey), bot)
			if n := int64(len(testkit.TopicChainItems(got))); n != row.Values {
				t.Errorf("get of %q delivers %d values; the list says %d", row.DisplayKey, n, row.Values)
			}
		}
	}
	usage := kvUsage(t, ctx, d)
	if usage.TopicsUsed != topics || usage.ValuesUsed != values {
		t.Errorf("usage %d Topics and %d values; the list holds %d and %d", usage.TopicsUsed, usage.ValuesUsed, topics, values)
	}
	// The seeded even Topics were deleted and nothing re-added them.
	for i := 0; i < seeded; i += 2 {
		kvWantGone(t, ctx, d, keys[i])
	}
}

func TestTopicCapsConcurrent_AddsAndDeletesKeepUsageExact(t *testing.T) {
	t.Parallel()
	for round := range capMixedRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capMixedRace(t)
		})
	}
}

// ---------------------------------------------------------------------
// Aliases over the caps (Epic 10, Task t2.f43.fz.mb; PRD CE-1, CE-2, CE-3,
// CE-5, CE-6, CE-7, CE-9, CE-10, CE-12, CE-13, CE-16 and AM-16)
// ---------------------------------------------------------------------

// capAliasInputReq is an alias add or alias remove (op) of key whose aliases
// the CLI reads from a file or standard input and MCP receives as array
// elements.
func capAliasInputReq(op testkit.TopicOp, key string, mode testkit.TopicInputMode, items []string) testkit.TopicRequest {
	req := testkit.TopicAliasReq(op, key)
	req.AliasInput = testkit.TopicInput{Mode: mode, Items: items}
	return req
}

// capCreate adds the Topic of key and value over surface and requires it
// created.
func capCreate(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface, key string, values ...string) {
	t.Helper()
	kvWantAdd(t, "create "+key, kvAddOn(t, ctx, d, surface, topicAddReq(key, values...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(values)))
}

// TestTopicCaps_AliasBytesAreCountedInUsageExactly (CE-9, AM-16): an alias add
// raises the owner's storage usage by exactly the alias's bytes and an alias
// remove lowers it by exactly those bytes, at once, on both surfaces; the
// Topic and value counts never move, and a call that adds or removes nothing
// leaves the usage alone.
func TestTopicCaps_AliasBytesAreCountedInUsageExactly(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	sc := testkit.TopicAliasStorageScenario()
	caps := testkit.TopicsConfigDefaults()
	d := kvStart(t, nil)
	otherKey, otherValue := testkit.TopicAddKeys(2)[1], testkit.TopicAddValueSecond
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, sc.Key, sc.Value)
	capCreate(t, ctx, d, testkit.StatusSurfaceCLI, otherKey, otherValue)
	base := int64(len(sc.Key) + len(sc.Value) + len(otherKey) + len(otherValue))
	held, smaller := int64(len(sc.Held)), int64(len(sc.Smaller))
	capWantUsage(t, ctx, d, caps, 2, 2, base)

	amWant(t, "add the first alias on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, sc.Key, sc.Held), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, caps, 2, 2, base+held)
	amWant(t, "add the second alias over MCP", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, sc.Key, sc.Smaller), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, caps, 2, 2, base+held+smaller)

	// Keys the Topic already answers to are no new bytes.
	amWant(t, "add keys it already has", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, sc.Key, strings.ToUpper(sc.Held), strings.ToUpper(sc.Key)), true, core.TopicOutcomeAlreadyKey, core.TopicOutcomeAlreadyKey)
	capWantUsage(t, ctx, d, caps, 2, 2, base+held+smaller)

	amWant(t, "remove the first alias on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, sc.Key, sc.Held), true, core.TopicOutcomeRemoved)
	capWantUsage(t, ctx, d, caps, 2, 2, base+smaller)
	amWant(t, "remove it again", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasRemove, sc.Key, sc.Held), true, core.TopicOutcomeNotAKey)
	capWantUsage(t, ctx, d, caps, 2, 2, base+smaller)
	amWant(t, "remove the second alias over MCP", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasRemove, sc.Key, strings.ToUpper(sc.Smaller)), true, core.TopicOutcomeRemoved)
	capWantUsage(t, ctx, d, caps, 2, 2, base)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// TestTopicCaps_AliasAddAtTheStorageCap (CE-1, CE-10): at the storage cap an
// alias add of a new key is refused naming the usage and the limit, with
// nothing written, alone or in a call that also names keys the Topic has; a
// call that adds nothing new checks no cap. After the cap is lowered below the
// usage, alias remove works, an alias add that would raise the usage is
// refused, and one that fits works again once there is room.
func TestTopicCaps_AliasAddAtTheStorageCap(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	sc := testkit.TopicAliasStorageScenario()
	base := int64(len(sc.Key) + len(sc.Value))
	held, smaller, refused := int64(len(sc.Held)), int64(len(sc.Smaller)), int64(len(sc.Refused))
	caps := testkit.TopicsConfigDefaults().With(testkit.TopicsConfigKeyMaxStorageBytes, base+held)
	d := kvStart(t, &caps)
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, sc.Key, sc.Value)
	amWant(t, "the alias that fills the cap exactly", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, sc.Key, sc.Held), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, caps, 1, 1, base+held)

	full := core.TopicCapStorageError(caps.MaxStorageBytes, caps.MaxStorageBytes)
	capRefused(t, ctx, d, "a new alias at the cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, sc.Key, sc.Refused), full)
	capRefused(t, ctx, d, "a mixed call at the cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, sc.Key, strings.ToUpper(sc.Held), sc.Refused), full)
	amWant(t, "a call that adds nothing new", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, sc.Key, sc.Held), true, core.TopicOutcomeAlreadyKey)
	capWantUsage(t, ctx, d, caps, 1, 1, base+held)
	amWantGet(t, ctx, d, "after the refusals", sc.Key, sc.Key, []string{sc.Held}, []string{sc.Value})

	// The cap lowered below the usage: nothing is deleted, an alias add that
	// would raise the usage is refused with the real usage, an alias remove works.
	lowered := caps.With(testkit.TopicsConfigKeyMaxStorageBytes, base+smaller)
	capRestart(t, d, lowered)
	capWantUsage(t, ctx, d, lowered, 1, 1, base+held)
	capRefused(t, ctx, d, "an alias add over the lowered cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, sc.Key, sc.Smaller), core.TopicCapStorageError(base+held, lowered.MaxStorageBytes))
	amWant(t, "an alias remove over the lowered cap", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasRemove, sc.Key, sc.Held), true, core.TopicOutcomeRemoved)
	capWantUsage(t, ctx, d, lowered, 1, 1, base)

	// Room again: the alias that fits is added, the next one is refused.
	amWant(t, "an alias that fits the lowered cap", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, sc.Key, sc.Smaller), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, lowered, 1, 1, base+smaller)
	capRefused(t, ctx, d, "an alias that does not fit", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, sc.Key, sc.Refused), core.TopicCapStorageError(base+smaller, lowered.MaxStorageBytes))
	raised := caps.With(testkit.TopicsConfigKeyMaxStorageBytes, base+smaller+refused)
	capRestart(t, d, raised)
	amWant(t, "the same alias once the cap is raised", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, sc.Key, sc.Refused), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, raised, 1, 1, base+smaller+refused)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// capSeededUsage is the bytes of seeds: each key and each value.
func capSeededUsage(seeds []testkit.TopicCoreSeed) (bytes, values int64) {
	for _, s := range seeds {
		bytes += int64(len(s.Key))
		for _, v := range s.Values {
			bytes += int64(len(v))
			values++
		}
	}
	return bytes, values
}

// TestTopicCaps_AliasesAtTheTopicCap (CE-2): with the owner at 100 Topics a
// new Topic is refused, and alias add, add through the alias and alias remove
// all work, since none creates a Topic.
func TestTopicCaps_AliasesAtTheTopicCap(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	caps := testkit.TopicsConfigDefaults()
	keys := testkit.TopicAddDefaultCapKeys()
	seeds := testkit.TopicCoreSeedsOfKeys(keys[:caps.MaxTopics])
	d := bulkSeeded(t, seeds)
	bytes, values := capSeededUsage(seeds)
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, values, bytes)
	capRefused(t, ctx, d, "a new Topic at the cap", topicAddReq(keys[caps.MaxTopics], testkit.TopicAddValueFirst), core.TopicCapTopicsError(caps.MaxTopics, caps.MaxTopics))

	aliases := testkit.TopicAliasKeys(2)
	amWant(t, "alias add at the cap on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, keys[0], aliases[0]), true, core.TopicOutcomeAdded)
	kvWantAdd(t, "a value added through the alias", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(aliases[0], testkit.TopicAddValueSecond)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	amWant(t, "alias add at the cap over MCP", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, keys[1], aliases[1]), true, core.TopicOutcomeAdded)
	amWant(t, "alias remove at the cap on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, keys[0], aliases[0]), true, core.TopicOutcomeRemoved)
	capWantUsage(t, ctx, d, caps, caps.MaxTopics, values+1, bytes+int64(len(testkit.TopicAddValueSecond))+int64(len(aliases[1])))
	capRefused(t, ctx, d, "a new Topic, still at the cap", topicAddReq(keys[caps.MaxTopics], testkit.TopicAddValueFirst), core.TopicCapTopicsError(caps.MaxTopics, caps.MaxTopics))
}

// TestTopicCaps_AliasesBelowALoweredTopicCap (CE-3): with the Topic cap lowered
// below the Topics already stored nothing is deleted, and alias add and alias
// remove still work.
func TestTopicCaps_AliasesBelowALoweredTopicCap(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	lowered := testkit.TopicAddLoweredTopicCap()
	d := kvStart(t, &lowered.Caps)
	keys, value := lowered.Keys, testkit.TopicAddValueFirst
	var bytes int64
	for i, key := range keys[:lowered.Limit] {
		capCreate(t, ctx, d, capSurface(i), key, value)
		bytes += int64(len(key) + len(value))
	}
	below := lowered.Caps.With(testkit.TopicsConfigKeyMaxTopics, lowered.Limit-1)
	capRestart(t, d, below)
	capWantUsage(t, ctx, d, below, lowered.Limit, lowered.Limit, bytes)

	aliases := testkit.TopicAliasKeys(2)
	amWant(t, "alias add below the cap on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, keys[0], aliases...), true, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
	amWant(t, "alias remove below the cap over MCP", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasRemove, keys[1], aliases[0]), true, core.TopicOutcomeNotAKey)
	amWant(t, "alias remove below the cap on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, keys[0], aliases[0]), true, core.TopicOutcomeRemoved)
	capWantUsage(t, ctx, d, below, lowered.Limit, lowered.Limit, bytes+int64(len(aliases[1])))
	capRefused(t, ctx, d, "creating a Topic below the cap", topicAddReq(keys[lowered.Limit], value), core.TopicCapTopicsError(lowered.Limit, below.MaxTopics))
}

// TestTopicCaps_AliasKeyCapRefusalChangesNothing (CE-5, CE-7, AM-16): an alias
// over the per-key cap is refused with its size and the limit, and a call that
// holds one such alias among valid ones changes nothing; the usage and the
// Topic are identical before and after. The cap applies to a new alias only, so
// an alias stored under a higher cap can be added again and removed after the
// cap is lowered below it. (Invalid alias texts are TestTopicParity_
// AliasOutcomesAndRefusals' rows.)
func TestTopicCaps_AliasKeyCapRefusalChangesNothing(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	sc := testkit.TopicAliasKeyCapScenario()
	value := testkit.TopicAddValueFirst
	key := testkit.TopicAddKeys(1)[0]
	base := int64(len(key) + len(value))
	d := kvStart(t, &sc.Caps)
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, key, value)
	unchanged := func(label string) {
		t.Helper()
		capWantUsage(t, ctx, d, sc.Caps, 1, 1, base)
		amWantGet(t, ctx, d, label, key, key, nil, []string{value})
	}

	tooLarge := func(pos int64) *core.TopicError { return core.TopicAliasTooLargeError(pos, sc.OverSize, sc.Cap) }
	capRefused(t, ctx, d, "an alias over the cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, sc.Over), tooLarge(0))
	capRefused(t, ctx, d, "a valid alias before one over the cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, sc.Other, sc.Over), tooLarge(1))
	unchanged("after the over-cap refusals")

	// An alias of exactly the cap is accepted.
	amWant(t, "an alias of exactly the cap", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, key, sc.Fit), true, core.TopicOutcomeAdded)
	capWantUsage(t, ctx, d, sc.Caps, 1, 1, base+sc.Cap)

	// Lowered below the stored alias: it is no new key, so adding it again is
	// no refusal, and removing it works; adding it afresh is refused.
	lowered := sc.Caps.With(testkit.TopicsConfigKeyMaxKeyBytes, sc.Cap-1)
	capRestart(t, d, lowered)
	amWant(t, "the stored alias again over the lowered cap", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, key, sc.Fit), true, core.TopicOutcomeAlreadyKey)
	amWant(t, "remove the over-cap alias", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, key, sc.Fit), true, core.TopicOutcomeRemoved)
	capRefused(t, ctx, d, "the same alias afresh over the lowered cap", testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, sc.Fit), core.TopicAliasTooLargeError(0, sc.Cap, sc.Cap-1))
	capWantUsage(t, ctx, d, lowered, 1, 1, base)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// TestTopicCaps_AliasPerCallLimitRefusesWithTheTrueTotal (CE-6): an alias add
// or alias remove carrying more than the per-call limit of alias text is
// refused with the true total, before anything is read, and changes nothing;
// the CLI reads the aliases from a file and from standard input.
func TestTopicCaps_AliasPerCallLimitRefusesWithTheTrueTotal(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	cases := testkit.TopicAliasCallLimitCases()
	key, value, alias := testkit.TopicAddKeys(1)[0], testkit.TopicAddValueFirst, testkit.TopicAliasKeys(1)[0]
	d := kvStart(t, nil)
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, key, value)
	amWant(t, "a stored alias", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, key, alias), true, core.TopicOutcomeAdded)
	bytes := int64(len(key) + len(value) + len(alias))

	for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		capRefused(t, ctx, d, string(op)+" over by one byte, from a file", capAliasInputReq(op, key, testkit.TopicInputFile, cases.Over), core.TopicAliasesOverCallLimitError(cases.OverTotal))
		capRefused(t, ctx, d, string(op)+" far over, from standard input", capAliasInputReq(op, key, testkit.TopicInputStdin, cases.Far), core.TopicAliasesOverCallLimitError(cases.FarTotal))
	}
	capWantUsage(t, ctx, d, testkit.TopicsConfigDefaults(), 1, 1, bytes)
	amWantGet(t, ctx, d, "after the refusals", key, key, []string{alias}, []string{value})
}

// TestTopicCaps_AliasEmbeddingBoundAfterTheCapsChange (CE-16, alias part): the
// Topic with the long key is created under caps that pass the bound, then the
// caps change; the 10-byte alias is accepted (the cap applies to new keys
// only), a value added through the alias that would pass the bound with the
// alias counted is refused reporting the size, a smaller one is accepted, and
// so is the largest that fits.
func TestTopicCaps_AliasEmbeddingBoundAfterTheCapsChange(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	s := testkit.TopicAddBypassScenario()
	d := kvStart(t, &s.CreateCaps)
	val := func(i, size int) string { return string(testkit.TopicAddValueOfSize(i, size)) }
	first, over, accepted, fit := val(0, s.FirstSize), val(1, s.AliasOverSize), val(2, s.AcceptedSize), val(3, s.AliasFitSize)
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, s.Key, first)

	capRestart(t, d, s.AddCaps)
	amWant(t, "the alias under the new caps", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, s.Key, s.Alias), true, core.TopicOutcomeAdded)
	capRefused(t, ctx, d, "a value over the bound through the alias", topicAddReq(s.Alias, over), core.TopicValueBoundError(0, s.AliasOverBound))
	kvWantAdd(t, "a smaller value through the alias", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(s.Alias, accepted)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	kvWantAdd(t, "the largest value that fits through the alias", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(s.Alias, fit)), false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	capWantUsage(t, ctx, d, s.AddCaps, 1, 3, int64(len(s.Key)+len(s.Alias)+len(first)+len(accepted)+len(fit)))
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// capAliasRaceSet is the sorted aliases and values of key's Topic.
func capAliasRaceSet(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, key string) (aliases, values []string) {
	t.Helper()
	g := amGet(t, ctx, d, key)
	for _, v := range g.Results {
		values = append(values, v.Value)
	}
	aliases = slices.Clone(g.Aliases)
	slices.Sort(aliases)
	slices.Sort(values)
	return aliases, values
}

// capAliasStorageRace is one round of CE-12: alias adds and value adds to one
// Topic, together more than the storage cap holds, all at once over both
// surfaces. Exactly the calls that fit succeed, each other call gets the
// refusal naming the cap, the usage ends at the cap and never above it, and
// what is stored is exactly what the successes wrote.
func capAliasStorageRace(t *testing.T, round int) {
	t.Helper()
	ctx := topicStepCtx(t)
	s := testkit.TopicAliasStorageRaceScenario()
	d := kvStart(t, &s.Caps)
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, s.Key, s.Value)
	results := amConcurrent(t, ctx, d, round%2 == 1, s.Requests...)

	wantAliases, wantValues := []string{}, []string{s.Value}
	var refused []testkit.TopicRequest
	for i, r := range results {
		req, label := s.Requests[i], fmt.Sprintf("call %d (%s)", i, s.Requests[i].Op)
		if r.Rejected() {
			amRefusedOn(t, label, r, s.Refusal)
			refused = append(refused, req)
			continue
		}
		if req.Op == testkit.TopicOpAliasAdd {
			amWant(t, label, r, true, core.TopicOutcomeAdded)
			wantAliases = append(wantAliases, req.Aliases...)
			continue
		}
		if r.Add == nil {
			t.Errorf("%s: result %+v; want an add result", label, r)
			continue
		}
		kvWantAdd(t, label, *r.Add, false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		wantValues = append(wantValues, req.Values...)
	}
	if got := len(results) - len(refused); got != s.Fit {
		t.Errorf("%d calls succeeded; want exactly the %d that fit", got, s.Fit)
	}
	slices.Sort(wantAliases)
	slices.Sort(wantValues)
	gotAliases, gotValues := capAliasRaceSet(t, ctx, d, s.Key)
	if !slices.Equal(gotAliases, wantAliases) || !slices.Equal(gotValues, wantValues) {
		t.Errorf("stored aliases %q and values %q; want %q and %q", gotAliases, gotValues, wantAliases, wantValues)
	}
	capWantUsage(t, ctx, d, s.Caps, 1, int64(len(wantValues)), s.Caps.MaxStorageBytes)
	for i, req := range refused {
		capRefused(t, ctx, d, "repeat of refused call "+strconv.Itoa(i), req, s.Refusal)
	}
	capWantUsage(t, ctx, d, s.Caps, 1, int64(len(wantValues)), s.Caps.MaxStorageBytes)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// TestTopicCapsConcurrent_AliasAddsAndAddsNeverPassTheStorageCap (CE-12).
func TestTopicCapsConcurrent_AliasAddsAndAddsNeverPassTheStorageCap(t *testing.T) {
	t.Parallel()
	for round := range capRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capAliasStorageRace(t, round)
		})
	}
}

// capAliasBoundRace is one round of CE-13: a large value add and an alias add
// to one Topic, each within the embedding bound alone and over it together,
// at once. Exactly one succeeds; the loser is refused at tier 7 naming the size
// the other order would have produced; and every stored value, with the
// Topic's keys, stays within the bound.
func capAliasBoundRace(t *testing.T, round int) {
	t.Helper()
	ctx := topicStepCtx(t)
	s := testkit.TopicAliasBoundRaceScenario()
	d := kvStart(t, &s.Bound.Caps)
	key := s.Bound.Key
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, key, s.Small)
	amWant(t, "the key set before the race", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, key, s.Bound.Aliases...), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(s.Bound.Aliases))...)

	results := amConcurrent(t, ctx, d, round%2 == 1, topicAddReq(key, s.Large), testkit.TopicAliasReq(testkit.TopicOpAliasAdd, key, s.Bound.OverAlias))
	add, alias := results[0], results[1]
	switch {
	case add.Rejected() && alias.Rejected():
		t.Fatalf("both calls were refused (%q and %q); want one success", add.ErrorText, alias.ErrorText)
	case !add.Rejected() && !alias.Rejected():
		t.Fatalf("both calls succeeded; want one refused at tier 7")
	case alias.Rejected():
		amRefusedOn(t, "the alias add after the large value", alias, s.AliasRefusal)
		if add.Add == nil {
			t.Fatalf("the add: %+v; want an add result", add)
		}
		kvWantAdd(t, "the large value", *add.Add, false, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	default:
		amRefusedOn(t, "the large value after the alias add", add, s.AddRefusal)
		amWant(t, "the alias add", alias, true, core.TopicOutcomeAdded)
	}

	g := amGet(t, ctx, d, key)
	keys := testkit.TopicAliasKeysSize(g.DisplayKey, g.Aliases)
	for _, v := range g.Results {
		if !testkit.TopicWithinBound(len(v.Value), keys) {
			t.Errorf("a stored value of %d bytes with keys of %d bytes passes the embedding bound", len(v.Value), keys)
		}
	}
	testkit.CheckTopicConsistency(t, d.StateDir)
}

// TestTopicCapsConcurrent_LargeValueAndAliasNeverPassTheBound (CE-13).
func TestTopicCapsConcurrent_LargeValueAndAliasNeverPassTheBound(t *testing.T) {
	t.Parallel()
	for round := range capRaceRounds {
		t.Run("round "+strconv.Itoa(round), func(t *testing.T) {
			t.Parallel()
			capAliasBoundRace(t, round)
		})
	}
}

func TestTopicsCaps_MergeBoundAndLoweredCaps(t *testing.T) {
	t.Parallel()
	configs := []*testkit.TopicsConfigFixture{nil}
	for _, c := range testkit.TopicMergeLoweredCaps() {
		cfg := c
		configs = append(configs, &cfg)
	}
	for i, cfg := range configs {
		for _, accepted := range []bool{false, true} {
			t.Run(fmt.Sprintf("caps-%d/accepted-%v", i, accepted), func(t *testing.T) {
				t.Parallel()
				results := map[string]testkit.TopicResult{}
				for _, surface := range amSurfaces {
					t.Run(surface, func(t *testing.T) {
						ctx := topicStepCtx(t)
						vis := testkit.VisibilityWithMembershipMaxAge(testkit.PosterFilterMembershipMaxAge)
						d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, Visibility: &vis, TopicsConfig: cfg})
						sc := testkit.TopicMergeBoundScenario(accepted)
						testkit.SeedTopicMergeBoundState(t, d.StateDir, testkit.RosterBotFresh.Poster, sc)
						d.Start(t)
						before := bulkSnapshot(t, ctx, d, kvBot(d), sc.IntoKeys[0], sc.FromKeys[0])
						got := amMergeOn(t, d, surface, sc.IntoKeys[0], sc.FromKeys[0])
						results[surface] = got
						if accepted {
							requireCanonical(t, "exact merge bound", got, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesCollapsed: 1, KeysMoved: int64(len(sc.FromKeys))})
							amWantGet(t, ctx, d, "merged bound", sc.FromKeys[0], sc.IntoKeys[0], append(slices.Clone(sc.IntoKeys[1:]), sc.FromKeys...), []string{string(sc.Value)})
						} else {
							amRefusedOn(t, "over merge bound", got, core.TopicMergeBoundError(sc.Size))
							requireSnapshot(t, "refused merge", bulkSnapshot(t, ctx, d, kvBot(d), sc.IntoKeys[0], sc.FromKeys[0]), before)
						}
						testkit.WaitTopicCleanupDone(t, d.StateDir)
						testkit.CheckTopicConsistency(t, d.StateDir)
					})
				}
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Error(err)
				}
			})
		}
	}
}

func TestTopicsCaps_MergeFreesTopicCapacity(t *testing.T) {
	t.Parallel()
	for _, lowered := range []bool{false, true} {
		t.Run(fmt.Sprint(lowered), func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			caps := testkit.TopicsConfigDefaults()
			caps.MaxTopics = testkit.TopicMergeCapacity
			d := kvStart(t, &caps)
			keys := testkit.TopicAddKeys(3)
			for _, k := range keys[:2] {
				kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(k, testkit.TopicAddValueFirst))
			}
			if lowered {
				caps.MaxTopics = testkit.TopicMergeLoweredCapacity
				d.Stop(t)
				testkit.TopicsConfigOfCaps(caps).Write(t, d.StateDir)
				d.Start(t)
			}
			refused := d.Topic(t, ctx, topicAddReq(keys[2], testkit.TopicAddValueSecond), kvBot(d))
			if err := testkit.CheckTopicEquivalence(refused); err != nil {
				t.Error(err)
			}
			for _, r := range refused {
				if !r.Rejected() {
					t.Fatal("new Topic accepted at or above cap")
				}
			}
			requireCanonical(t, "merge over Topic cap", amMergeOn(t, d, testkit.StatusSurfaceMCP, keys[0], keys[1]), core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesCollapsed: 1, KeysMoved: 1})
			if lowered {
				for _, r := range d.Topic(t, ctx, topicAddReq(keys[2], testkit.TopicAddValueSecond), kvBot(d)) {
					if !r.Rejected() {
						t.Fatal("new Topic accepted while still at lowered cap")
					}
				}
				kvDeleteOn(t, ctx, d, testkit.StatusSurfaceCLI, topicDeleteReq(keys[0]))
			}
			kvWantAdd(t, "capacity released", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[2], testkit.TopicAddValueSecond)), true, []string{core.TopicOutcomeAdded})
		})
	}
}
