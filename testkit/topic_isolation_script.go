package testkit

// The Topic isolation script (the isolation rule, ): the
// ordered requests of one bot (bot A) and the data of another (bot B), defined
// once as data, so the in-process isolation test (internal/core
// topics_isolation_test.go) and the acceptance isolation test run the same
// steps without copying them, and no literal appears outside testkit.
// The public full-population scripts retain their store-boundary fixtures;
// TopicIsolationAcceptanceScripts derives every oracle from a smaller
// population that still spans get pages and the default search budget.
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
// # How to append steps
//
// Append a TopicIsolationStep to the end of a script (or a new script for
// another owner) in the order the run must execute it; give it its expected
// response through the Want fields and, for an operation this file does not name
// yet, a new TopicIsolationOp. Keep bot A's expectations independent of bot B's
// data: that is what the comparison asserts. TopicIsolationBoundedSteps
// expands successful bulk-add steps into explicit permitted calls, preserving
// population, order and expectations. Real staging is exercised separately
// through read-bound fixtures. Both runners still wait for the state
// directory to hold no stage in staging (TopicStagedWrite) before the next
// read, identically in both runs, so a read sees a settled owner.
//
// # The read steps (get and list)
//
// A chain step reads a get or a list at its own k and follows every cursor to
// the end: each page's whole response, cursor bytes included, joins the
// transcript, so a counter shared across owners (a Topic number in a cursor,
// say) that differs once bot B's data is there fails the comparison, and the
// items the pages deliver, concatenated, must be the step's WantItems in
// order. A get of a missing key is a chain step of one page. Owners is
// cross-owner by definition and is not in bot A's script.
//
// Bot B's data holds the same keys with the same values, more Topics and
// values than bot A's, and Topics whose folded keys sort before, between and
// after bot A's, so a read that reaches another owner's rows delivers an item
// or a cursor position bot A's responses cannot hold.
//
// # The status step
//
// Bot A's script ends with a status read (TopicIsolationStatusOwner): the
// owner block of status's `topics` element for bot A, which must be
// the step's WantTopicsStatus (bot A's own Topics, values and bytes, none
// searchable yet because no model is recorded, none awaiting re-embedding)
// and, like every other response, the same whether or not bot B's data is
// there: a figure that counted another owner's rows would differ. A run's
// transcript line holds the block as the run's surface returns it; the
// acceptance run also compares the CLI's table line and, with serve, MCP's
// block with the CLI's.
//
// # The core script (remove and delete)
//
// TopicIsolationBotACoreScript is bot A's script followed by remove and delete
// steps. The surfaces have no remove or delete yet, so the acceptance isolation
// test keeps running TopicIsolationBotAScript; the in-process test runs the
// core script. The steps act on keys and values bot B holds too (the same key
// and value as bot A's second Topic, a key only bot B has), so a remove or a
// delete that reached another owner's rows, or a by-value lookup that crossed
// owners, makes a response differ; bot B's usage, read after bot A's run, must
// be bot B's. When the surfaces gain remove and delete, the acceptance runner
// takes the new operations and this script replaces the old one there.
//
// # The search script (lexical Topic search)
//
// TopicIsolationBotACoreSearchScript is the core script followed by bot A's
// searches, read at the script's end state (two Topics: the re-created
// companion Topic of one value and the multi-value Topic after the remove),
// which bot B's data matches word for word: bot B holds the same keys, the
// same values and so the same query words, in more Topics and more values
// (every query word of the steps below also matches bot B's rows, so a search
// that reached another owner's index or Topics would deliver a row or a cursor
// position bot A's response cannot hold). The steps: a search over every
// Topic, a search within one Topic (named by its fold-equal spelling), a
// key-only query (a word only a Topic's key holds), a query with a tokenless
// word beside a fixture word (the same rows as without it), the refusal of a
// default-mode (semantic) call, and two chains read to the end at one page
// size, over every Topic and within one Topic (more matches than the default
// budget, so each chain stops at it), each page's whole response, cursor
// bytes included, joining the transcript so a Topic number or a score that
// differs once bot B's data is there fails the comparison. A search step's
// WantHits are the rows the pages deliver together, in order, as
// TopicSearchHit (a within-Topic step's rows carry no display key, so its
// hits carry none).
//
// # The alias script (alias add and alias remove)
//
// TopicIsolationBotACoreAliasScript is the search script followed by bot A's
// key changes on its companion Topic: an alias add (one alias a Topic of bot B
// holds as its key), a repeat through an alias in another casing (already a
// key, a new key and a duplicate in the call), the refusal of a key of
// another of bot A's Topics (tier 8), reads by an alias (get, search by an
// alias-only word, list), the removal of the display key (promoting the lowest
// remaining key) with a key only bot B's Topic holds, the refusal of removing
// every key, reads showing the removed key gone, and an alias add and remove on
// a key only bot B has (per-input not_set). TopicIsolationBotBAliasScript is bot B's
// script with its own aliases written before its last step: the same aliases
// on the same Topics' counterparts, and the key bot A will add as an alias.
// A cross-owner key conflict check, key fold, key index or usage count makes a
// response differ. The acceptance isolation test runs this script on both
// surfaces, as does the in-process test.
//
// Values are the placeholders of topic_add_fixture.go, never a real person's
// text.

import (
	"fmt"
	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// TopicIsolationOp is the operation of a step.
type TopicIsolationOp int

// The operations a step runs.
const (
	// TopicIsolationAdd adds Items under Key.
	TopicIsolationAdd TopicIsolationOp = iota + 1
	// TopicIsolationUsage reads the caller's usage.
	TopicIsolationUsage
	// TopicIsolationGetChain reads the Topic of Key at page size K and
	// follows every cursor.
	TopicIsolationGetChain
	// TopicIsolationListChain lists the caller's Topics at page size K and
	// follows every cursor.
	TopicIsolationListChain
	// TopicIsolationStatusOwner reads status as the caller and checks the
	// `topics` block it carries (an owner's).
	TopicIsolationStatusOwner
	// TopicIsolationRemove removes Items from the Topic of Key.
	TopicIsolationRemove
	// TopicIsolationDelete deletes the Topic of Key.
	TopicIsolationDelete
	// TopicIsolationSearchChain searches Text, in Mode (unsupplied when
	// empty), within the Topic of Key (every Topic when empty), at page size K
	// (the default when zero), and follows every cursor.
	TopicIsolationSearchChain
	// TopicIsolationAliasAdd adds Aliases to the Topic addressed by Key.
	TopicIsolationAliasAdd
	// TopicIsolationAliasRemove removes the keys Aliases from the Topic
	// addressed by Key.
	TopicIsolationAliasRemove
	// TopicIsolationMerge combines Key and FromKey.
	TopicIsolationMerge
)

// TopicIsolationStep is one request and the response it must get.
type TopicIsolationStep struct {
	FromKey   string
	WantMerge *core.TopicMergeResult
	Name      string
	Op        TopicIsolationOp

	// Add: the key (as written) and the value items.
	Key   string
	Items [][]byte

	// Caps, when set, are the caps of this one call.
	Caps *TopicsCaps

	// Add success: the state at every supplied position.
	WantOutcomes []string

	// Add refusal: the exact error; nil when the step succeeds.
	WantRefusal *core.TopicError

	// Remove: the state at every supplied position (WantOutcomes). Delete:
	// state absent; following reads and usage steps verify the effects.

	// Usage: the counts of Topics and values the caller must read.
	WantTopics, WantValues int64

	// Chains: the page size, the pages the chain must take, whether a get
	// finds its Topic, and the items the pages deliver together, in order
	// (a get's values; a list's rows as TopicListItem renders them).
	K         int64
	WantPages int
	WantFound bool
	WantItems []string

	// Status: the owner block the caller's status must carry.
	WantTopicsStatus *availability.TopicsOwnerStatus

	// Search chains: the query text and mode (Key, K, WantPages and
	// WantRefusal are as above), and the rows the pages deliver together, in
	// order.
	Text     string
	Mode     string
	WantHits []TopicSearchHit

	// Alias add and remove: the aliases (the keys to remove), with Key the
	// key addressing the Topic; WantOutcomes and WantRefusal state the response.
	Aliases []string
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

	// isoKeyBefore and isoKeyAfter are bot B's keys whose folded forms sort
	// before and after every key of bot A's.
	isoKeyBefore = "Example Aardvark"
	isoKeyAfter  = "Example Zebra"
)

// isoGetK is the get chain's page size: four pages over bot A's values.
func (p topicIsolationPopulation) isoGetK() int64 { return int64((4 + int(p) + 3) / 4) }

// isoCaps is a copy of the defaults with one cap set.
func isoCaps(key string, n int64) *TopicsCaps {
	c := TopicsConfigDefaults().With(key, n)
	return &c
}

// TopicIsolationBotAScript is bot A's steps: a Topic created, appended to
// (with an already-present value and a duplicate in the call), written through
// a fold-equal key, a refusal at tier 5, two refusals at lowered caps, and a
// usage read after each write, a bulk population through bounded adds, two more Topics, and
// last the reads: a get chain over the multi-page Topic, a get of a missing
// key and a list chain at one Topic a page. Bot A ends with three Topics and
// 6 + TopicStoreOverThreshold values.
func (p topicIsolationPopulation) TopicIsolationBotAScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	invalidKey := TopicKeyRefusedInvalidUTF8[0].Input
	return []TopicIsolationStep{
		{Name: "create the Topic", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue1, isoValue2},
			WantOutcomes: []string{core.TopicOutcomeStored, core.TopicOutcomeStored}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 2},
		{Name: "append with an already-present value and a duplicate in the call", Op: TopicIsolationAdd, Key: keyA,
			Items:        [][]byte{isoValue2, isoValue3, isoValue3},
			WantOutcomes: []string{core.TopicOutcomeStored, core.TopicOutcomeStored, core.TopicOutcomeStored}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 3},
		{Name: "add through a fold-equal key", Op: TopicIsolationAdd, Key: keyFold, Items: [][]byte{isoValue4},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "refused at tier 5 (an invalid key)", Op: TopicIsolationAdd, Key: invalidKey, Items: [][]byte{isoValue1},
			WantRefusal: core.ErrTopicKeyInvalidUTF8},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "refused at the Topic cap", Op: TopicIsolationAdd, Key: capKeys[0], Items: [][]byte{isoValue1},
			Caps: isoCaps(TopicsConfigKeyMaxTopics, 1), WantRefusal: core.TopicCapTopicsError(1, 1)},
		{Name: "refused at the value cap", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue7},
			Caps: isoCaps(TopicsConfigKeyMaxValues, 4), WantRefusal: core.TopicCapValuesError(4, 4)},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4},
		{Name: "bulk add through bounded calls, one already present", Op: TopicIsolationAdd, Key: keyA,
			Items:        p.isoStagedItems(),
			WantOutcomes: p.isoStagedOutcomes()},
		{Name: "usage after the bulk add", Op: TopicIsolationUsage, WantTopics: 1, WantValues: 4 + int64(p)},
		{Name: "a second Topic, a value bot B holds too", Op: TopicIsolationAdd, Key: capKeys[1], Items: [][]byte{isoValue1},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "a third Topic", Op: TopicIsolationAdd, Key: capKeys[2], Items: [][]byte{isoValue5},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "usage after three Topics", Op: TopicIsolationUsage, WantTopics: 3, WantValues: 6 + int64(p)},
		{Name: "get chain over the multi-page Topic", Op: TopicIsolationGetChain, Key: keyFold, K: p.isoGetK(),
			WantPages: 4, WantFound: true, WantItems: p.isoAValues()},
		{Name: "get of a missing key", Op: TopicIsolationGetChain, Key: TopicAddKeys(1)[0], K: p.isoGetK(),
			WantPages: 1},
		{Name: "list chain, one Topic a page", Op: TopicIsolationListChain, K: 1, WantPages: 3,
			WantItems: []string{
				TopicListItem(capKeys[1], nil, 1),
				TopicListItem(keyA, nil, 4+int64(p)),
				TopicListItem(capKeys[2], nil, 1),
			}},
		{Name: "status owner block", Op: TopicIsolationStatusOwner, WantTopicsStatus: p.isoAStatus()},
	}
}

// TopicIsolationBotACoreScript is bot A's script and then: a remove of a
// value, a repeat of it and an absent value; the removal of the last value of
// the second Topic (which bot B holds under the same key with the same value),
// deleting it; a remove and a delete of keys only bot B holds; the freed key
// created again; a delete of the third Topic, and again; usage, and the reads
// and status over what is left: two Topics.
func (p topicIsolationPopulation) TopicIsolationBotACoreScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	over := int64(p)
	left := p.isoACoreValues()
	k := p.isoGetK()
	return append(p.TopicIsolationBotAScript(), []TopicIsolationStep{
		{Name: "remove a value, its repeat and an absent value", Op: TopicIsolationRemove, Key: keyFold,
			Items: [][]byte{isoValue3, isoValue3, isoValue7}, WantFound: true,
			WantOutcomes: []string{core.TopicOutcomeNotStored, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored}},
		{Name: "usage after the remove", Op: TopicIsolationUsage, WantTopics: 3, WantValues: 5 + over},
		{Name: "remove the last value of the second Topic, which bot B holds too", Op: TopicIsolationRemove, Key: capKeys[1],
			Items: [][]byte{isoValue1}, WantFound: true, WantOutcomes: []string{core.TopicOutcomeNotStored}},
		{Name: "usage after the Topic went", Op: TopicIsolationUsage, WantTopics: 2, WantValues: 4 + over},
		{Name: "remove from a key only bot B has", Op: TopicIsolationRemove, Key: isoKeyAfter,
			Items: [][]byte{isoValue1}, WantOutcomes: []string{core.TopicOutcomeNotStored}},
		{Name: "delete a key only bot B has", Op: TopicIsolationDelete, Key: isoKeyBefore},
		{Name: "create the freed key again", Op: TopicIsolationAdd, Key: capKeys[1], Items: [][]byte{isoValue1},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "delete the third Topic", Op: TopicIsolationDelete, Key: capKeys[2], WantFound: true},
		{Name: "delete it again", Op: TopicIsolationDelete, Key: capKeys[2]},
		{Name: "usage after the delete", Op: TopicIsolationUsage, WantTopics: 2, WantValues: 4 + over},
		{Name: "get chain over the Topic after the remove", Op: TopicIsolationGetChain, Key: keyFold, K: k,
			WantPages: int((int64(len(left)) + k - 1) / k), WantFound: true, WantItems: left},
		{Name: "get of the deleted Topic", Op: TopicIsolationGetChain, Key: capKeys[2], K: k, WantPages: 1},
		{Name: "list chain after the delete, one Topic a page", Op: TopicIsolationListChain, K: 1, WantPages: 2,
			WantItems: []string{
				TopicListItem(capKeys[1], nil, 1),
				TopicListItem(keyA, nil, int64(len(left))),
			}},
		{Name: "status owner block after the delete", Op: TopicIsolationStatusOwner, WantTopicsStatus: p.isoACoreStatus()},
	}...)
}

// The query words of the search script: a word of the first placeholder value
// ("Example value alpha"), a word every placeholder value of that form holds,
// a word only the companion Topic's key holds, and a word only the
// multi-value Topic's key holds (through the tokenizer's diacritic removal).
const (
	isoSearchWordAlpha     = "alpha"
	isoSearchWordValue     = "value"
	isoSearchKeyWordOne    = "companion"
	isoSearchKeyWordAccent = "person"
)

// isoSearchPageSize is the chains' page size: three pages over the default
// budget.
const isoSearchPageSize = 40

// TopicIsolationBotACoreSearchScript is TopicIsolationBotACoreScript and then
// bot A's lexical Topic searches (see the header's search script section).
func (p topicIsolationPopulation) TopicIsolationBotACoreSearchScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	value1 := string(isoValue1)
	alphaRows := []TopicSearchHit{{capKeys[1], value1}, {keyA, value1}}
	var chainAcross, chainWithin []TopicSearchHit
	for _, v := range p.isoACoreValues()[:core.DefaultMaxTotal] {
		chainAcross = append(chainAcross, TopicSearchHit{keyA, v})
		chainWithin = append(chainWithin, TopicSearchHit{"", v})
	}
	pages := (core.DefaultMaxTotal + isoSearchPageSize - 1) / isoSearchPageSize
	return append(p.TopicIsolationBotACoreScript(), []TopicIsolationStep{
		{Name: "search every Topic", Op: TopicIsolationSearchChain, Text: isoSearchWordAlpha, Mode: core.TopicSearchModeLexical,
			WantPages: 1, WantHits: alphaRows},
		{Name: "search within one Topic, by its fold-equal spelling", Op: TopicIsolationSearchChain, Text: isoSearchWordValue,
			Mode: core.TopicSearchModeLexical, Key: keyFold, WantPages: 1,
			WantHits: []TopicSearchHit{{"", value1}, {"", TopicAddValueSecond}}},
		{Name: "search a word only a key holds", Op: TopicIsolationSearchChain, Text: isoSearchKeyWordOne, Mode: core.TopicSearchModeLexical,
			WantPages: 1, WantHits: []TopicSearchHit{{capKeys[1], value1}}},
		{Name: "search with a tokenless word beside a fixture word", Op: TopicIsolationSearchChain,
			Text: isoSearchWordAlpha + " " + TopicSearchTokenlessPunct, Mode: core.TopicSearchModeLexical,
			WantPages: 1, WantHits: alphaRows},
		{Name: "search in the default mode", Op: TopicIsolationSearchChain, Text: isoSearchWordAlpha,
			WantRefusal: core.ErrTopicEmbedderUnavailable},
		{Name: "search chain over every Topic to the end of the budget", Op: TopicIsolationSearchChain, Text: isoSearchKeyWordAccent,
			Mode: core.TopicSearchModeLexical, K: isoSearchPageSize, WantPages: pages, WantHits: chainAcross},
		{Name: "search chain within one Topic to the end of the budget", Op: TopicIsolationSearchChain, Text: isoSearchKeyWordAccent,
			Mode: core.TopicSearchModeLexical, Key: keyFold, K: isoSearchPageSize, WantPages: pages, WantHits: chainWithin},
	}...)
}

// isoACoreValues is bot A's values under its multi-value Topic at the end of
// the core script: isoAValues without the removed third value.
func (p topicIsolationPopulation) isoACoreValues() []string {
	var out []string
	for _, v := range p.isoAValues() {
		if v != string(isoValue3) {
			out = append(out, v)
		}
	}
	return out
}

// isoACoreStatus is bot A's owner block at the end of the core script: two
// Topics, the multi-value Topic's values and the re-created Topic's one.
func (p topicIsolationPopulation) isoACoreStatus() *availability.TopicsOwnerStatus {
	capKeys := TopicAddCapKeys()
	bytes := int64(len(TopicKeyAccented) + len(capKeys[1]) + len(isoValue1))
	values := int64(1)
	for _, v := range p.isoACoreValues() {
		bytes += int64(len(v))
		values++
	}
	return &availability.TopicsOwnerStatus{TopicsUsed: 2, ValuesUsed: values, BytesUsed: bytes, NotYetSearchable: values}
}

// isoAStatus is bot A's owner block at the end of its script: three Topics,
// every value (none has a vector, no model being recorded: all not yet
// searchable) and the storage bytes counts, the live values' bytes
// plus each live Topic's keys (one each: the fold-equal spelling adds none).
func (p topicIsolationPopulation) isoAStatus() *availability.TopicsOwnerStatus {
	capKeys := TopicAddCapKeys()
	bytes := int64(len(TopicKeyAccented) + len(capKeys[1]) + len(capKeys[2]) + len(isoValue1) + len(isoValue5))
	values := int64(2)
	for _, v := range p.isoAValues() {
		bytes += int64(len(v))
		values++
	}
	return &availability.TopicsOwnerStatus{TopicsUsed: 3, ValuesUsed: values, BytesUsed: bytes, NotYetSearchable: values}
}

// isoAValues is bot A's values under its Topic, in add order: the four
// written one by one, then the bounded bulk calls', the already-present first
// skipped.
func (p topicIsolationPopulation) isoAValues() []string {
	out := []string{string(isoValue1), string(isoValue2), string(isoValue3), string(isoValue4)}
	for _, v := range TopicStoreBulkValues(int(p)) {
		out = append(out, string(v))
	}
	return out
}

// isoStagedItems is the bulk step's complete input: bot A's first value,
// already present, then the full additional population. The script runners
// expand it with TopicIsolationBoundedSteps before public execution.
func (p topicIsolationPopulation) isoStagedItems() [][]byte {
	return append([][]byte{isoValue1}, TopicStoreBulkValues(int(p))...)
}

// isoStagedOutcomes is the outcomes isoStagedItems must get.
func (p topicIsolationPopulation) isoStagedOutcomes() []string {
	out := []string{core.TopicOutcomeStored}
	for range int(p) {
		out = append(out, core.TopicOutcomeStored)
	}
	return out
}

// TopicIsolationBotBScript is bot B's data: the key whose spelling folds equal
// to bot A's, with bot A's first two values; bot A's own spelling of that key
// with different values; another Topic holding one of the same values; and a
// refusal at bot B's Topic cap (two Topics); then bounded bulk adds to bot A's
// spelling, and Topics whose folded keys sort before, between and after bot
// A's, one of them bot A's third key. Bot B ends with six Topics and
// 11 + TopicStoreOverThreshold values: more of each than bot A.
func (p topicIsolationPopulation) TopicIsolationBotBScript() []TopicIsolationStep {
	keyA, keyFold := TopicKeyAccented, TopicKeyAccentedDecomposed
	capKeys := TopicAddCapKeys()
	return []TopicIsolationStep{
		{Name: "the fold-equal key, bot A's values", Op: TopicIsolationAdd, Key: keyFold, Items: [][]byte{isoValue1, isoValue2},
			WantOutcomes: []string{core.TopicOutcomeStored, core.TopicOutcomeStored}},
		{Name: "bot A's own spelling, different values", Op: TopicIsolationAdd, Key: keyA, Items: [][]byte{isoValue5, isoValue6},
			WantOutcomes: []string{core.TopicOutcomeStored, core.TopicOutcomeStored}},
		{Name: "another Topic, one of bot A's values", Op: TopicIsolationAdd, Key: capKeys[1], Items: [][]byte{isoValue1},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "refused at bot B's Topic cap", Op: TopicIsolationAdd, Key: capKeys[2], Items: [][]byte{isoValue5},
			Caps: isoCaps(TopicsConfigKeyMaxTopics, 2), WantRefusal: core.TopicCapTopicsError(2, 2)},
		{Name: "bulk add through bounded calls to bot A's spelling", Op: TopicIsolationAdd, Key: keyA, Items: p.isoBStagedItems(),
			WantOutcomes: append(p.isoStagedOutcomes(), core.TopicOutcomeStored)},
		{Name: "a Topic sorting before bot A's", Op: TopicIsolationAdd, Key: isoKeyBefore, Items: [][]byte{isoValue1},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "a Topic sorting between bot A's", Op: TopicIsolationAdd, Key: capKeys[0], Items: [][]byte{isoValue1, isoValue2},
			WantOutcomes: isoAdded(2)},
		{Name: "bot A's third key, another value", Op: TopicIsolationAdd, Key: capKeys[2], Items: [][]byte{isoValue5},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "a Topic sorting after bot A's", Op: TopicIsolationAdd, Key: isoKeyAfter, Items: [][]byte{isoValue1},
			WantOutcomes: []string{core.TopicOutcomeStored}},
		{Name: "usage", Op: TopicIsolationUsage, WantTopics: 6, WantValues: 11 + int64(p)},
	}
}

// isoBStagedItems is bot B's complete bulk step: a value bot A holds, the
// bulk population and one more, none yet present in bot B's Topic. The runner
// expands it into bounded calls.
func (p topicIsolationPopulation) isoBStagedItems() [][]byte {
	return append(p.isoStagedItems(), isoValue7)
}

// isoAdded is n outcomes of "stored".
func isoAdded(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = core.TopicOutcomeStored
	}
	return out
}

// isoAliasSearchWord is the query word only an alias of the companion Topic
// holds (the first alias, the wombat).
const isoAliasSearchWord = TopicAliasWordWombat

// TopicIsolationBotACoreAliasScript is TopicIsolationBotACoreSearchScript and
// then bot A's alias add and alias remove steps (see the header's alias script
// section). It ends with two Topics: the multi-value Topic and the companion
// Topic, now keyed by its first alias (the display key) and the three others.
func (p topicIsolationPopulation) TopicIsolationBotACoreAliasScript() []TopicIsolationStep {
	keyA := TopicKeyAccented
	capKeys := TopicAddCapKeys()
	companion := capKeys[1]
	value1 := string(isoValue1)
	over := int64(p)
	left := int64(len(p.isoACoreValues()))
	k := p.isoGetK()
	aliasBytes := int64(len(TopicAliasWombat) + len(TopicAliasPlatypus) + len(isoKeyAfter) + len(TopicAliasCapybara))
	return append(p.TopicIsolationBotACoreSearchScript(), []TopicIsolationStep{
		{Name: "alias add: a free alias, a key only bot B's Topic holds, and one more", Op: TopicIsolationAliasAdd, Key: companion,
			Aliases: []string{TopicAliasWombat, TopicAliasPlatypus, isoKeyAfter}, WantFound: true, WantOutcomes: topicIsolationSet(3)},
		{Name: "alias add through an alias in another casing: already a key, new, a duplicate", Op: TopicIsolationAliasAdd,
			Key: TopicAliasPlatypusUpper, Aliases: []string{TopicAliasWombatUpper, TopicAliasCapybara, TopicAliasCapybara},
			WantFound: true, WantOutcomes: []string{core.TopicOutcomeSet, core.TopicOutcomeSet, core.TopicOutcomeSet}},
		{Name: "alias add refused: a key of another Topic of bot A", Op: TopicIsolationAliasAdd, Key: companion,
			Aliases: []string{keyA}, WantRefusal: core.TopicAliasConflictError(0)},
		{Name: "get by an alias in another casing", Op: TopicIsolationGetChain, Key: TopicAliasWombatUpper, K: k,
			WantPages: 1, WantFound: true, WantItems: []string{value1}},
		{Name: "search by a word only an alias holds", Op: TopicIsolationSearchChain, Text: isoAliasSearchWord,
			Mode: core.TopicSearchModeLexical, WantPages: 1, WantHits: []TopicSearchHit{{companion, value1}}},
		{Name: "list chain with the aliases, one Topic a page", Op: TopicIsolationListChain, K: 1, WantPages: 2,
			WantItems: []string{
				TopicListItem(companion, []string{TopicAliasWombat, TopicAliasPlatypus, isoKeyAfter, TopicAliasCapybara}, 1),
				TopicListItem(keyA, nil, left),
			}},
		{Name: "usage after the alias adds", Op: TopicIsolationUsage, WantTopics: 2, WantValues: 4 + over},
		{Name: "status owner block after the alias adds", Op: TopicIsolationStatusOwner,
			WantTopicsStatus: p.isoAliasStatus(aliasBytes)},
		{Name: "alias add refused at the storage cap: the usage it reports is bot A's alone", Op: TopicIsolationAliasAdd, Key: companion,
			Aliases: []string{isoKeyBefore}, Caps: isoCaps(TopicsConfigKeyMaxStorageBytes, topicAliasTinyStorage),
			WantRefusal: core.TopicCapStorageError(p.isoAliasStatus(aliasBytes).BytesUsed, topicAliasTinyStorage)},
		{Name: "alias remove: the display key and a key only bot B's Topic holds", Op: TopicIsolationAliasRemove, Key: TopicAliasWombat,
			Aliases: []string{companion, isoKeyBefore}, WantFound: true,
			WantOutcomes: []string{core.TopicOutcomeNotSet, core.TopicOutcomeNotSet}},
		{Name: "alias remove refused: every key of the Topic", Op: TopicIsolationAliasRemove, Key: TopicAliasWombatUpper,
			Aliases:     []string{TopicAliasWombatUpper, TopicAliasPlatypus, isoKeyAfter, TopicAliasCapybara},
			WantRefusal: core.ErrTopicAliasesLastKey},
		{Name: "search for the removed key's word", Op: TopicIsolationSearchChain, Text: isoSearchKeyWordOne,
			Mode: core.TopicSearchModeLexical, WantPages: 1},
		{Name: "get by the removed key", Op: TopicIsolationGetChain, Key: companion, K: k, WantPages: 1},
		{Name: "get by a remaining alias", Op: TopicIsolationGetChain, Key: TopicAliasPlatypus, K: k,
			WantPages: 1, WantFound: true, WantItems: []string{value1}},
		{Name: "list chain after the display key went, one Topic a page", Op: TopicIsolationListChain, K: 1, WantPages: 2,
			WantItems: []string{
				TopicListItem(keyA, nil, left),
				TopicListItem(TopicAliasWombat, []string{TopicAliasPlatypus, isoKeyAfter, TopicAliasCapybara}, 1),
			}},
		{Name: "alias add to a key only bot B holds", Op: TopicIsolationAliasAdd, Key: isoKeyBefore,
			Aliases: []string{TopicAliasWombat}, WantOutcomes: []string{core.TopicOutcomeNotSet}},
		{Name: "alias remove from a key only bot B holds", Op: TopicIsolationAliasRemove, Key: isoKeyBefore,
			Aliases: []string{isoKeyBefore}, WantOutcomes: []string{core.TopicOutcomeNotSet}},
		{Name: "usage after the alias removes", Op: TopicIsolationUsage, WantTopics: 2, WantValues: 4 + over},
		{Name: "status owner block after the alias removes", Op: TopicIsolationStatusOwner,
			WantTopicsStatus: p.isoAliasStatus(aliasBytes - int64(len(companion)))},
	}...)
}

// isoAliasStatus is isoACoreStatus with extra key bytes (the aliases written,
// less the keys removed).
func (p topicIsolationPopulation) isoAliasStatus(extra int64) *availability.TopicsOwnerStatus {
	s := *p.isoACoreStatus()
	s.BytesUsed += extra
	return &s
}

// TopicIsolationBotBAliasScript is TopicIsolationBotBScript with bot B's
// aliases written before its usage step (which stays last): bot A's first
// aliases on bot B's companion Topic, and the alias bot A adds second on bot
// B's multi-value Topic, so bot A's alias adds would meet a conflict, a fold
// or a search hit if they reached bot B's rows.
func (p topicIsolationPopulation) TopicIsolationBotBAliasScript() []TopicIsolationStep {
	b := p.TopicIsolationBotBScript()
	capKeys := TopicAddCapKeys()
	last := len(b) - 1
	out := append([]TopicIsolationStep{}, b[:last]...)
	out = append(out,
		TopicIsolationStep{Name: "aliases on the companion Topic", Op: TopicIsolationAliasAdd, Key: capKeys[1],
			Aliases: []string{TopicAliasWombat, TopicAliasPlatypus}, WantFound: true, WantOutcomes: topicIsolationSet(2)},
		TopicIsolationStep{Name: "an alias bot A adds, on the multi-value Topic", Op: TopicIsolationAliasAdd, Key: TopicKeyAccented,
			Aliases: []string{TopicAliasCapybara}, WantFound: true, WantOutcomes: topicIsolationSet(1)},
	)
	return append(out, b[last])
}

// TopicIsolationBotAMergeScript extends the existing alias script with a
// collapse, merged/not_found states and final reads.
func (p topicIsolationPopulation) TopicIsolationBotAMergeScript() []TopicIsolationStep {
	vals := p.isoACoreValues()
	keys := []string{TopicAliasWombat, TopicAliasPlatypus, isoKeyAfter, TopicAliasCapybara, TopicKeyAccented}
	status := *p.isoAliasStatus(int64(len(TopicAliasWombat) + len(TopicAliasPlatypus) + len(isoKeyAfter) + len(TopicAliasCapybara) - len(TopicAddCapKeys()[1])))
	status.TopicsUsed--
	status.ValuesUsed--
	status.NotYetSearchable--
	status.BytesUsed -= int64(len(isoValue1))
	return append(p.TopicIsolationBotACoreAliasScript(), []TopicIsolationStep{
		{Name: "merge missing other-owner key", Op: TopicIsolationMerge, Key: keys[0], FromKey: isoKeyBefore, WantMerge: &core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingFromKey}},
		{Name: "merge aliases of same Topic", Op: TopicIsolationMerge, Key: keys[0], FromKey: keys[1], WantMerge: &core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}},
		{Name: "merge with collapse", Op: TopicIsolationMerge, Key: keys[0], FromKey: TopicKeyAccented, WantMerge: &core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}},
		{Name: "merged usage", Op: TopicIsolationUsage, WantTopics: 1, WantValues: int64(len(vals))},
		{Name: "merged list", Op: TopicIsolationListChain, K: 1, WantPages: 1, WantItems: []string{TopicListItem(keys[0], keys[1:], int64(len(vals)))}},
		{Name: "merged owner status", Op: TopicIsolationStatusOwner, WantTopicsStatus: &status},
	}...)
}

// TopicIsolationEmbeddingSearchSteps extends the settled isolation transcript
// with the armed default mode, scoped semantic reads and hybrid chains. Its
// owner populations come from TopicSemanticSeeds; each page is compared whole.
func TopicIsolationEmbeddingSearchSteps() []TopicIsolationStep {
	var steps []TopicIsolationStep
	for _, mode := range []string{"", core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, key := range []string{"", TopicSemanticKeyA} {
			steps = append(steps, TopicIsolationStep{Name: "embedding search " + mode + " " + key, Op: TopicIsolationSearchChain, Text: TopicSemanticQuery, Mode: mode, Key: key, K: 1})
		}
	}
	return steps
}

// TopicIsolationBotAModelRecordedScript is the same mutation/status script
// for a deployment with a current Topic model and no vectors yet. The default
// semantic step answers an empty page; the older no-model script still refuses.
func (p topicIsolationPopulation) TopicIsolationBotAModelRecordedScript() []TopicIsolationStep {
	steps := p.TopicIsolationBotAMergeScript()
	for i := range steps {
		if steps[i].WantRefusal == core.ErrTopicEmbedderUnavailable {
			steps[i].WantRefusal = nil
			steps[i].WantPages = 1
		}
	}
	return steps
}

// TopicIsolationDrainedHits is bot A's complete final semantic population
// from the mutation script, before the appended semantic world is added.
func (p topicIsolationPopulation) TopicIsolationDrainedHits() []TopicSearchHit {
	out := make([]TopicSearchHit, 0, len(p.isoACoreValues()))
	for _, v := range p.isoACoreValues() {
		out = append(out, TopicSearchHit{DisplayKey: TopicAliasWombat, Value: v})
	}
	return out
}

// TopicIsolationBotADrainedScript keeps the same mutations and exact owner
// figures once serve owns embedding. The default-mode search uses the single
// companion value; appended semantic reads cover every Topic and both owners.
func (p topicIsolationPopulation) TopicIsolationBotADrainedScript() []TopicIsolationStep {
	steps := p.TopicIsolationBotAModelRecordedScript()
	for i := range steps {
		if steps[i].WantTopicsStatus != nil {
			v := *steps[i].WantTopicsStatus
			v.NotYetSearchable = 0
			v.AwaitingReembed = 0
			steps[i].WantTopicsStatus = &v
		}
		if steps[i].Op == TopicIsolationSearchChain && steps[i].Mode == "" {
			steps[i].Key = TopicAddCapKeys()[1]
			steps[i].K = 1
			steps[i].WantPages = 1
			steps[i].WantHits = []TopicSearchHit{{Value: string(isoValue1)}}
		}
	}
	return steps
}

// TopicIsolationBoundedSteps preserves the full isolation population through
// explicit public calls. Real staging is covered by the read-bound fixtures.
func TopicIsolationBoundedSteps(steps []TopicIsolationStep) []TopicIsolationStep {
	var out []TopicIsolationStep
	for _, step := range steps {
		if step.Op != TopicIsolationAdd || step.WantRefusal != nil || len(step.Items) <= core.TopicPerCallItemLimit {
			out = append(out, step)
			continue
		}
		offset := 0
		for i, batch := range TopicValueBatches(step.Items) {
			part := step
			part.Name = fmt.Sprintf("%s bounded call %d", step.Name, i+1)
			part.Items = batch
			part.WantOutcomes = step.WantOutcomes[offset : offset+len(batch)]
			offset += len(batch)
			out = append(out, part)
		}
	}
	return out
}

func topicIsolationSet(n int) []string { return TopicOutcomes(core.TopicOutcomeSet, n) }

// topicIsolationPopulation sizes the shared script and all of its exact oracles.
type topicIsolationPopulation int

// TopicIsolationBotAScript returns A's add/read script at the full population.
func TopicIsolationBotAScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotAScript()
}

// TopicIsolationBotACoreScript extends A's full script with remove/delete.
func TopicIsolationBotACoreScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotACoreScript()
}

// TopicIsolationBotACoreSearchScript adds the full lexical search transcript.
func TopicIsolationBotACoreSearchScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotACoreSearchScript()
}

// TopicIsolationBotBScript returns B's full interfering population and checks.
func TopicIsolationBotBScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotBScript()
}

// TopicIsolationBotACoreAliasScript adds alias changes to A's full transcript.
func TopicIsolationBotACoreAliasScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotACoreAliasScript()
}

// TopicIsolationBotBAliasScript includes B's overlapping keys and aliases.
func TopicIsolationBotBAliasScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotBAliasScript()
}

// TopicIsolationBotAMergeScript adds merge states to A's full transcript.
func TopicIsolationBotAMergeScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotAMergeScript()
}

// TopicIsolationBotAModelRecordedScript expects a model without vectors yet.
func TopicIsolationBotAModelRecordedScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotAModelRecordedScript()
}

// TopicIsolationDrainedHits gives the full transcript's final semantic rows.
func TopicIsolationDrainedHits() []TopicSearchHit {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationDrainedHits()
}

// TopicIsolationBotADrainedScript expects the full population's worker drain.
func TopicIsolationBotADrainedScript() []TopicIsolationStep {
	return topicIsolationPopulation(TopicStoreOverThreshold).TopicIsolationBotADrainedScript()
}

// TopicIsolationAcceptanceScripts keeps every isolation step, four get pages,
// and budget-ending search chains with just more than the search budget.
// Core callers retain the full store-threshold population.
func TopicIsolationAcceptanceScripts() (a, b []TopicIsolationStep, hits []TopicSearchHit) {
	p := topicIsolationPopulation(core.DefaultMaxTotal + 1)
	return p.TopicIsolationBotADrainedScript(), p.TopicIsolationBotBAliasScript(), p.TopicIsolationDrainedHits()
}
