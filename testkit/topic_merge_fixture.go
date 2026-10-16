package testkit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicMergePausedOwnerStatus is independent of observed status. The fake
// pauses on its second call, after one full batch committed. All merge route
// populations retain that first batch in the survivor; its key-version change
// makes those current-model vectors await re-embedding, while the rest remain
// not yet searchable. Both original keys remain stored after the merge.
func TopicMergePausedOwnerStatus(values [][]byte) availability.TopicsOwnerStatus {
	want := availability.TopicsOwnerStatus{
		TopicsUsed: 1, ValuesUsed: int64(len(values)),
		NotYetSearchable: int64(len(values) - GateTopicWorkInputs),
		AwaitingReembed:  GateTopicWorkInputs,
	}
	for _, key := range TopicStoreKeys[:2] {
		want.BytesUsed += int64(len(key.Written))
	}
	for _, value := range values {
		want.BytesUsed += int64(len(value))
	}
	return want
}

const (
	// TopicPurgeSmallMergedValues is a live source below the candidate bound.
	TopicPurgeSmallMergedValues = store.TopicValueReadBound / 10
	// TopicPurgeLargeMergedValues would require many candidate windows if
	// cleanup walked the live source before applying its limit.
	TopicPurgeLargeMergedValues = 20 * store.TopicValueReadBound
	// TopicPurgeProtectedPrefix fills several candidate windows with active
	// remove marks before cleanup reaches the final non-live rows.
	TopicPurgeProtectedPrefix = 5 * store.TopicValueReadBound
)

// CoreTopicMergeRequest supplies both keys, including deliberately empty ones.
func CoreTopicMergeRequest(caller core.CallerDeclaration, into, from string) core.TopicMergeRequest {
	return core.TopicMergeRequest{TopicRequest: core.TopicRequest{Caller: caller}, IntoKey: into, IntoKeySupplied: true, FromKey: from, FromKeySupplied: true}
}

// SeedTopicOutstandingMerge builds a valid committed deferred snapshot without
// invoking the staged-merge implementation. Inputs may overlap. It seeds
// ordinary rows through the store's test entry point
// then reserves positions, moves keys and counters, and leaves physical rows
// under their merged-away Topic. Tests exercise production reads and completion.
func SeedTopicOutstandingMerge(tb testing.TB, s *store.Store, owner string, into, from [][]byte) (intoID, fromID int64) {
	tb.Helper()
	return SeedTopicOutstandingMergeKeys(tb, s, owner, [2]store.TopicSeedKey{TopicStoreKeys[0], TopicStoreKeys[1]}, into, from)
}

// SeedTopicOutstandingMergeKeys uses named keys so worker fixtures can retain
// independent merge backlogs beside the existing cleanup kinds.
func SeedTopicOutstandingMergeKeys(tb testing.TB, s *store.Store, owner string, keys [2]store.TopicSeedKey, into, from [][]byte) (intoID, fromID int64) {
	tb.Helper()
	ctx := context.Background()
	for i, values := range [][][]byte{into, from} {
		seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{keys[i]}}
		for _, v := range values {
			seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: v})
		}
		if _, err := s.TestOnlySeedTopicValues(ctx, seed); err != nil {
			tb.Fatal(err)
		}
	}
	tx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	var ownerID int64
	if err := tx.QueryRowContext(ctx, `SELECT owner_id FROM topic_owners WHERE owner = ?`, owner).Scan(&ownerID); err != nil {
		tb.Fatal(err)
	}
	for i, id := range []*int64{&intoID, &fromID} {
		if err := tx.QueryRowContext(ctx, `SELECT topic_id FROM topic_keys WHERE owner_id = ? AND folded = ?`, ownerID, keys[i].Folded).Scan(id); err != nil {
			tb.Fatal(err)
		}
	}
	var collapsed, collapsedBytes int64
	for _, v := range from {
		for _, existing := range into {
			if bytes.Equal(v, existing) {
				collapsed++
				collapsedBytes += int64(len(v))
				break
			}
		}
	}
	queries := []struct {
		q    string
		args []any
	}{
		{`UPDATE topics SET position_counter = position_counter + (SELECT position_counter FROM topics WHERE topic_id = ?), live_values = live_values + (SELECT live_values FROM topics WHERE topic_id = ?), live_bytes = live_bytes + (SELECT live_bytes FROM topics WHERE topic_id = ?), key_version = (SELECT last_value + 1 FROM topic_key_version_counter) WHERE topic_id = ?`, []any{fromID, fromID, fromID, intoID}},
		{`UPDATE topic_key_version_counter SET last_value = last_value + 1`, nil},
		{`UPDATE topic_values SET collapsed = 1 WHERE topic_id = ? AND bytes IN (SELECT bytes FROM topic_values WHERE topic_id = ?)`, []any{fromID, intoID}},
		{`UPDATE topics SET live_values = live_values - ?, live_bytes = live_bytes - ? WHERE topic_id = ?`, []any{collapsed, collapsedBytes, intoID}},
		{`UPDATE topic_owners SET values_used = values_used - ?, bytes_used = bytes_used - ? WHERE owner_id = ?`, []any{collapsed, collapsedBytes, ownerID}},
		{`UPDATE topics SET state = 'merged', merged_into = ?, merge_offset = ?, live_values = 0, live_bytes = 0 WHERE topic_id = ?`, []any{intoID, len(into), fromID}},
		{`UPDATE topic_keys SET topic_id = ?, place = place + 1 WHERE topic_id = ?`, []any{intoID, fromID}},
		{`UPDATE topic_owners SET topics_used = topics_used - 1 WHERE owner_id = ?`, []any{ownerID}},
		{fmt.Sprintf(`UPDATE topic_key_fts_%d SET text = ? WHERE rowid = ?`, ownerID), []any{strings.Join([]string{keys[0].Written, keys[1].Written}, "\n"), intoID}},
		{fmt.Sprintf(`DELETE FROM topic_key_fts_%d WHERE rowid = ?`, ownerID), []any{fromID}},
	}
	for _, q := range queries {
		if _, err := tx.ExecContext(ctx, q.q, q.args...); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	if _, err := s.TestOnlyReconcileTopicAwaitingPurge(ctx, owner); err != nil {
		tb.Fatal(err)
	}
	return
}

// SeedTopicMergeValues seeds both ordinary Topics without invoking staged add,
// so merge tests can exercise large inputs and collision buckets independently.
func SeedTopicMergeValues(tb testing.TB, s *store.Store, owner string, into, from [][]byte) [2]store.TopicSeedResult {
	tb.Helper()
	var out [2]store.TopicSeedResult
	for i, values := range [][][]byte{into, from} {
		seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{TopicStoreKeys[i]}}
		for _, v := range values {
			seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: v})
		}
		var err error
		out[i], err = s.TestOnlySeedTopicValues(context.Background(), seed)
		if err != nil {
			tb.Fatal(err)
		}
	}
	return out
}

// TopicMergeBoundSet fits each original Topic separately, but the combined
// key document puts the largest value one byte past the merge bound.
func TopicMergeBoundSet(count int) (into, from [][]byte) {
	size := core.TopicEmbeddingBound - core.TopicEmbeddingOverhead - int64(len(TopicStoreKeys[0].Written)+len(TopicStoreKeys[1].Written)+1) + 1
	into = [][]byte{TopicAddValueOfSize(0, int(size))}
	from = TopicStoreBulkValues(count)
	return
}

// TopicCleanupMergeKeys name independent merge work beside the original
// cleanup fixtures, without embedding Topic literals in test packages.
var TopicCleanupMergeKeys = [...]store.TopicSeedKey{
	{Written: "Cleanup Destination", Folded: "cleanup destination"},
	{Written: "Cleanup Source", Folded: "cleanup source"},
	{Written: "Abandoned Destination", Folded: "abandoned destination"},
	{Written: "Abandoned Source", Folded: "abandoned source"},
	{Written: "Empty Destination", Folded: "empty destination"},
	{Written: "Empty Source", Folded: "empty source"},
}

// SeedTopicCleanupMergeStage leaves a real staged merge with collapse marks.
// It retains its lease for the caller to expire, publish or release.
func SeedTopicCleanupMergeStage(tb testing.TB, s *store.Store, owner string) *store.StagedTopicMerge {
	tb.Helper()
	ctx := context.Background()
	into, from, _ := TopicMergeCollapseSet(1, TopicMergeOverLimit)
	keys := TopicCleanupMergeKeys[2:4]
	for i, vals := range [][][]byte{into, from} {
		seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{keys[i]}}
		for _, value := range vals {
			seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: value})
		}
		if _, err := s.TestOnlySeedTopicValues(ctx, seed); err != nil {
			tb.Fatal(err)
		}
	}
	m, err := s.BeginStagedTopicMerge(ctx, store.TopicMergeRequest{Owner: owner, FoldedIntoKey: keys[0].Folded, FoldedFromKey: keys[1].Folded})
	if err != nil {
		tb.Fatal(err)
	}
	if err := m.Check(ctx, nil); err != nil {
		tb.Fatal(err)
	}
	if err := m.Stage(ctx); err != nil {
		tb.Fatal(err)
	}
	return m
}

// SeedTopicMergeState gives real surface tests a legitimate large source
// without running staged add or consuming its pause seam.
func SeedTopicMergeState(tb testing.TB, stateDir, owner string, moved, collapsed int) (into, from, want [][]byte) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	into, from, want = TopicMergeCollapseSet(moved, collapsed)
	SeedTopicMergeValues(tb, s, owner, into, from)
	return
}

// SeedTopicMergeBoundState seeds the named CE-18 scenario before caps are
// lowered; each original Topic is valid under the ordinary defaults.
func SeedTopicMergeBoundState(tb testing.TB, stateDir, owner string, sc TopicMergeBound) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	for _, keys := range [][]string{sc.IntoKeys, sc.FromKeys} {
		seed := store.TopicSeed{Owner: owner, Values: []store.TopicSeedValue{{Bytes: sc.Value}}}
		for _, key := range keys {
			parsed, err := topickey.Parse(topickey.ParamKey, key)
			if err != nil {
				tb.Fatal(err)
			}
			seed.Keys = append(seed.Keys, store.TopicSeedKey{Written: parsed.Written, Folded: parsed.Folded})
		}
		if _, err := s.TestOnlySeedTopicValues(context.Background(), seed); err != nil {
			tb.Fatal(err)
		}
	}
}

// TopicMergeLoweredCaps holds each lowered cap and then all together. Every
// seeded key/value is already over its corresponding reduced size cap.
func TopicMergeLoweredCaps() []TopicsConfigFixture {
	defaults := TopicsConfigDefaults()
	fields := []string{TopicsConfigKeyMaxTopics, TopicsConfigKeyMaxValues, TopicsConfigKeyMaxStorageBytes, TopicsConfigKeyMaxKeyBytes, TopicsConfigKeyMaxValueBytes}
	var out []TopicsConfigFixture
	all := defaults
	for _, key := range fields {
		c := defaults.With(key, 1)
		out = append(out, TopicsConfigOfCaps(c))
		all = all.With(key, 1)
	}
	return append(out, TopicsConfigOfCaps(all))
}

// TopicMergeCapacity is the small Topic-cap scenario.
const TopicMergeCapacity = 2
const TopicMergeLoweredCapacity = TopicMergeCapacity - 1

// TopicMergeRawCase pairs exact wire bytes with an equivalent CLI request.
type TopicMergeRawCase struct {
	Name    string
	Args    json.RawMessage
	Request TopicRequest
	Want    *core.TopicError
}

func TopicMergeRawCases() []TopicMergeRawCase {
	var out []TopicMergeRawCase
	for _, tc := range TopicRawOwnerCases {
		if !utf8.ValidString(tc.Want) {
			for _, param := range []TopicParam{TopicParamIntoKey, TopicParamFromKey} {
				req := TopicMergeReq(TopicStoreKeys[0].Written, TopicStoreKeys[1].Written)
				body := strings.Replace(string(tc.Args), `"owner"`, `"`+string(param)+`"`, 1)
				if param == TopicParamIntoKey {
					req.IntoKey = TopicKeyArg(tc.Want)
					body = body[:len(body)-1] + `,"from_key":"` + TopicStoreKeys[1].Written + `"}`
				} else {
					req.FromKey = TopicKeyArg(tc.Want)
					body = body[:len(body)-1] + `,"into_key":"` + TopicStoreKeys[0].Written + `"}`
				}
				out = append(out, TopicMergeRawCase{Name: string(param) + "/" + tc.Name, Args: json.RawMessage(body), Request: req, Want: core.TopicMergeKeyError(string(param), topickey.RuleInvalidUTF8)})
			}
		}
	}
	return out
}

// The merge demo uses these host-neutral keys verbatim.
const TopicMergeDemoAlias = "Example Alias"
const TopicMergeDemoFrom = "Example Nickname"

// TopicLiteralReplacementKey is valid UTF-8. It must stay distinguishable from
// malformed bytes repaired by an encoder before the server receives them.
const TopicLiteralReplacementKey = "\uFFFD"

func init() {
	// U+FFFD is a standard decoder sentinel already asserted across the raw
	// binding tests, not a distinctive fixture literal for the deny-set.
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicMergeDemoAlias, TopicMergeDemoFrom)
}
