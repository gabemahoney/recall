package testkit

// The Topic isolation script (SR-17.6's isolation rule, II-7, SR-2.3): the
// ordered requests of one bot (bot A) and the data of another (bot B), defined
// once as data, so the in-process isolation test (internal/core
// topics_isolation_test.go) and the acceptance isolation test run the same
// steps without copying them, and no literal appears outside testkit.
//
// # The rule it states
//
// Bot A's responses (results, usage and error texts) are byte for byte the
// same whether or not bot B's data was written first. A core path that reads
// bot B's rows (a cap check counting both owners, a lookup by value that
// crosses owners, a key lookup that folds across them) makes a response differ.
// Topic responses carry no request id, so nothing is masked in the comparison.
//
// # Shape
//
//   - TopicIsolationBotAScript is bot A's ordered steps: adds and usage reads,
//     each with the response it must get (which a run checks as well as
//     comparing the two runs, so a bug equal in both runs still fails).
//   - TopicIsolationBotBScript is bot B's data, the same shape, written first
//     in the "with B" run: the same key with the same values, the same key with
//     different values, a Topic whose key folds equal to bot A's under another
//     spelling, and bot B at its own Topic cap.
//   - A step's caps, when set, are the caps of that one call; every other call
//     runs under the defaults.
//
// # How a later Epic appends steps
//
// Append a TopicIsolationStep to the end of a script (or a new script for
// another owner) in the order the run must execute it; give it its expected
// response through the Want fields and, for an operation this file does not name
// yet, a new TopicIsolationOp. Keep bot A's expectations independent of bot B's
// data: that is what the comparison asserts. The staged add step (more
// distinct values than the inline limit) returns once its publish has
// committed, but the runner still waits for the state directory to hold no
// stage in staging (TopicStagedWrite) before the next read, identically in
// both runs, so a read sees a settled owner.
//
// Values are the placeholders of topic_add_fixture.go, never a real person's
// text (REQ-0).

import "github.com/gabemahoney/recall/internal/core"

// TopicIsolationOp is the operation of a step.
type TopicIsolationOp int

// The operations a step runs.
const (
	// TopicIsolationAdd adds Items under Key.
	TopicIsolationAdd TopicIsolationOp = iota + 1
	// TopicIsolationUsage reads the caller's usage.
	TopicIsolationUsage
)

// TopicIsolationStep is one request and the response it must get.
type TopicIsolationStep struct {
	Name string
	Op   TopicIsolationOp

	// Add: the key (as written) and the value items.
	Key   string
	Items [][]byte

	// Caps, when set, are the caps of this one call.
	Caps *TopicsCaps

	// Add success: whether the call created the Topic, and the outcomes.
	WantCreated  bool
	WantOutcomes []string

	// Add refusal: the exact error; nil when the step succeeds.
	WantRefusal *core.TopicError

	// Usage: the counts of Topics and values the caller must read.
	WantTopics, WantValues int64
}

// The values and keys of the script, named by role.
var (
	isoValue1 = []byte(TopicAddValueFirst)
	isoValue2 = []byte(TopicAddValueSecond)
	isoValue3 = []byte(TopicAddValueThird)
	isoValue4 = TopicAddValueOfSize(0, TopicStoreValueMinSize)
	isoValue5 = TopicAddValueOfSize(1, TopicStoreValueMinSize)
	isoValue6 = TopicAddValueOfSize(2, TopicStoreValueMinSize)
	isoValue7 = TopicAddValueOfSize(3, TopicStoreValueMinSize)
)

// isoCaps is a copy of the defaults with one cap set.
func isoCaps(key string, n int64) *TopicsCaps {
	c := TopicsConfigDefaults().With(key, n)
	return &c
}

// TopicIsolationBotAScript is bot A's steps: a Topic created, appended to
// (with an already-present value and a duplicate in the call), written through
// a fold-equal key, a refusal at tier 5, two refusals at lowered caps, and a
// usage read after each write, and last a staged add (Epic 6b). Bot A ends
// with one Topic and 4 + TopicStoreOverThreshold values.
func TopicIsolationBotAScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	invalidKey := TopicKeyRefusedInvalidUTF8[0].Input
	return []TopicIsolationStep{
		{Name: "create the Topic", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue1, isoValue2},
			WantCreated: true, WantOutcomes: []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 2},
		{Name: "append with an already-present value and a duplicate in the call", Op: TopicIsolationAdd, Key: keyA,
			Items:        [][]byte{isoValue2, isoValue3, isoValue3},
			WantOutcomes: []string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 3},
		{Name: "add through a fold-equal key", Op: TopicIsolationAdd, Key: keyFold, Items: [][]byte{isoValue4},
			WantOutcomes: []string{core.TopicOutcomeAdded}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "refused at tier 5 (an invalid key)", Op: TopicIsolationAdd, Key: invalidKey, Items: [][]byte{isoValue1},
			WantRefusal: core.ErrTopicKeyInvalidUTF8},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "refused at the Topic cap", Op: TopicIsolationAdd, Key: capKeys[0], Items: [][]byte{isoValue1},
			Caps: isoCaps(TopicsConfigKeyMaxTopics, 1), WantRefusal: core.TopicCapTopicsError(1, 1)},
		{Name: "refused at the value cap", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue7},
			Caps: isoCaps(TopicsConfigKeyMaxValues, 4), WantRefusal: core.TopicCapValuesError(4, 4)},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "staged add (more distinct values than the inline limit, one already present)", Op: TopicIsolationAdd, Key: keyA,
			Items:        isoStagedItems(),
			WantOutcomes: isoStagedOutcomes()},
		{Name: "usage after the staged add", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4 + TopicStoreOverThreshold},
	}
}

// isoStagedItems is the staged step's items: bot A's first value, already
// present, then more new distinct values than the single-transaction limit
// holds, so the call stages.
func isoStagedItems() [][]byte {
	return append([][]byte{isoValue1}, TopicStoreBulkValues(TopicStoreOverThreshold)...)
}

// isoStagedOutcomes is the outcomes isoStagedItems must get.
func isoStagedOutcomes() []string {
	out := []string{core.TopicOutcomeAlreadyPresent}
	for range TopicStoreOverThreshold {
		out = append(out, core.TopicOutcomeAdded)
	}
	return out
}

// TopicIsolationBotBScript is bot B's data: the key whose spelling folds equal
// to bot A's, with bot A's first two values; bot A's own spelling of that key
// with different values; another Topic holding one of the same values; and a
// refusal at bot B's Topic cap (two Topics). Bot B ends with two Topics and
// five values.
func TopicIsolationBotBScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	return []TopicIsolationStep{
		{Name: "the fold-equal key, bot A's values", Op: TopicIsolationAdd, Key: keyFold, Items: [][]byte{isoValue1, isoValue2},
			WantCreated: true, WantOutcomes: []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded}},
		{Name: "bot A's own spelling, different values", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue5, isoValue6},
			WantOutcomes: []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded}},
		{Name: "another Topic, one of bot A's values", Op: TopicIsolationAdd, Key: capKeys[1], Items: [][]byte{isoValue1},
			WantCreated: true, WantOutcomes: []string{core.TopicOutcomeAdded}},
		{Name: "refused at bot B's Topic cap", Op: TopicIsolationAdd, Key: capKeys[2], Items: [][]byte{isoValue5},
			Caps: isoCaps(TopicsConfigKeyMaxTopics, 2), WantRefusal: core.TopicCapTopicsError(2, 2)},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 2, WantValues: 5},
	}
}
