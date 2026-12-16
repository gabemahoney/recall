package testkit

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
)

// TopicRetryCase is the single six-write fixture shared by bridge unit and
// process tests. Every initial attempt changes live data; duplicates retain
// their supplied positions. Existing registered literals supply all data.
type TopicRetryCase struct {
	Op                     TopicOp
	Setup                  []TopicRequest
	Request                TopicRequest
	Want                   core.TopicResult
	FinalKeys, FinalValues []string
}

func TopicRetryCases() []TopicRetryCase {
	key, from, alias := TopicStoreKeys[0].Written, TopicStoreKeys[1].Written, TopicAliasWombat
	a, b, c := TopicAddValueFirst, TopicAddValueSecond, TopicAddValueThird
	add := func(k string, v ...string) TopicRequest {
		return TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg(k), Values: v}
	}
	base := []TopicRequest{add(key, a, b)}
	return []TopicRetryCase{
		{TopicOpAdd, []TopicRequest{add(key, a)}, add(key, b, b), core.TopicAddResult{Outcomes: TopicStoredOutcomes(2)}, []string{key}, []string{a, b}},
		{TopicOpRemove, base, TopicRequest{Op: TopicOpRemove, Key: TopicKeyArg(key), Values: []string{a, a, c}}, core.TopicRemoveResult{Outcomes: TopicNotStoredOutcomes(3)}, []string{key}, []string{b}},
		{TopicOpDelete, base, TopicRequest{Op: TopicOpDelete, Key: TopicKeyArg(key)}, core.TopicDeleteResult{State: core.TopicStateAbsent}, nil, nil},
		{TopicOpAliasAdd, base, TopicAliasReq(TopicOpAliasAdd, key, alias, alias), core.TopicAliasAddResult{Outcomes: TopicSetOutcomes(2)}, []string{key, alias}, []string{a, b}},
		{TopicOpAliasRemove, append([]TopicRequest{add(key, a, b)}, TopicAliasReq(TopicOpAliasAdd, key, alias)), TopicAliasReq(TopicOpAliasRemove, alias, alias, alias, TopicAliasCapybara), core.TopicAliasRemoveResult{Outcomes: TopicNotSetOutcomes(3)}, []string{key}, []string{a, b}},
		{TopicOpMerge, []TopicRequest{add(key, a, b), add(from, b, c)}, TopicMergeReq(key, from), core.TopicMergeResult{Outcome: core.TopicOutcomeMerged}, []string{key, from}, []string{a, b, c}},
	}
}

func TopicSetOutcomes(n int) []string    { return TopicOutcomes(core.TopicOutcomeSet, n) }
func TopicNotSetOutcomes(n int) []string { return TopicOutcomes(core.TopicOutcomeNotSet, n) }

// TopicWriteControl owns all arm/ack files. It is passed only to the selected
// child, never enabled for release timing. Attempts must use fresh labels.
type TopicWriteControl struct{ Dir string }

func NewTopicWriteControl(tb testing.TB) *TopicWriteControl {
	tb.Helper()
	return &TopicWriteControl{Dir: tb.TempDir()}
}
func (c *TopicWriteControl) Env() string { return topicwritecontrol.EnvVar + "=" + c.Dir }
func (c *TopicWriteControl) Arm(tb testing.TB, op TopicOp, attempt int, phase string) {
	tb.Helper()
	b, err := json.Marshal(topicwritecontrol.Arm{Attempt: attempt, Phase: phase})
	if err != nil {
		tb.Fatal(err)
	}
	name := string(op)
	if op == TopicOpAliasAdd {
		name = "alias_add"
	}
	if op == TopicOpAliasRemove {
		name = "alias_remove"
	}
	tmp := filepath.Join(c.Dir, name+".pending-arm")
	if err = os.WriteFile(tmp, b, 0600); err != nil {
		tb.Fatal(err)
	}
	if err = os.Rename(tmp, filepath.Join(c.Dir, name+".arm")); err != nil {
		tb.Fatal(err)
	}
}
func (c *TopicWriteControl) stem(op TopicOp, attempt int, phase string) string {
	// Public CLI operation names use hyphens; the control names use underscores.
	name := string(op)
	if op == TopicOpAliasAdd {
		name = "alias_add"
	}
	if op == TopicOpAliasRemove {
		name = "alias_remove"
	}
	return filepath.Join(c.Dir, fmt.Sprintf("%s.%d.%s", name, attempt, phase))
}
func (c *TopicWriteControl) Wait(tb testing.TB, op TopicOp, attempt int, phase string) topicwritecontrol.Acknowledgement {
	tb.Helper()
	var ack topicwritecontrol.Acknowledgement
	WaitTopicCondition(tb, "selected write commit boundary", func() (bool, string) {
		b, err := os.ReadFile(c.stem(op, attempt, phase) + ".reached")
		if os.IsNotExist(err) {
			return false, "acknowledgement absent"
		}
		if err != nil {
			tb.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(b, &fields); err != nil {
			tb.Fatal(err)
		}
		if len(fields) != 4 {
			tb.Fatalf("write acknowledgement fields %v", fields)
		}
		if err = json.Unmarshal(b, &ack); err != nil {
			tb.Fatal(err)
		}
		return true, ""
	})
	expectedOperation := string(op)
	if op == TopicOpAliasAdd {
		expectedOperation = "alias_add"
	}
	if op == TopicOpAliasRemove {
		expectedOperation = "alias_remove"
	}
	if ack.Operation != expectedOperation || ack.Attempt != attempt || ack.Phase != phase || ack.Boundary != "visible_commit" {
		tb.Fatalf("mutation control acknowledgement %+v", ack)
	}
	return ack
}
func (c *TopicWriteControl) Release(tb testing.TB, op TopicOp, attempt int, phase string) {
	tb.Helper()
	if err := os.WriteFile(c.stem(op, attempt, phase)+".release", nil, 0600); err != nil {
		tb.Fatal(err)
	}
}

// TopicRetrySnapshot observes only live logical state, unaffected by embedding.
type TopicRetrySnapshot struct {
	Usage store.TopicUsage
	Pages []store.TopicGetPage
}

func TopicRetryKeys() []string {
	return []string{TopicStoreKeys[0].Written, TopicStoreKeys[1].Written, TopicAliasWombat, TopicAliasCapybara}
}
func ReadTopicRetrySnapshot(tb testing.TB, stateDir, owner string) TopicRetrySnapshot {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	var snap TopicRetrySnapshot
	s, err := store.OpenReadOnly(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			tb.Fatal(err)
		}
	}()
	snap.Usage, err = s.TopicUsage(ctx, owner)
	if err != nil {
		tb.Fatal(err)
	}
	for _, name := range TopicRetryKeys() {
		key, err := topickey.Parse("key", name)
		if err != nil {
			tb.Fatal(err)
		}
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: core.DefaultK})
		if err != nil || page.More {
			tb.Fatalf("retry snapshot: %+v %v", page, err)
		}
		snap.Pages = append(snap.Pages, page)
	}
	return snap
}
func (c TopicRetryCase) CheckFinal(tb testing.TB, snap TopicRetrySnapshot) {
	tb.Helper()
	var usage store.TopicUsage
	if len(c.FinalKeys) > 0 {
		usage.TopicsUsed = 1
		usage.ValuesUsed = int64(len(c.FinalValues))
		for _, k := range c.FinalKeys {
			usage.BytesUsed += int64(len(k))
		}
		for _, v := range c.FinalValues {
			usage.BytesUsed += int64(len(v))
		}
	}
	if snap.Usage != usage {
		tb.Fatalf("retry final usage %+v; want %+v", snap.Usage, usage)
	}
	for i, key := range TopicRetryKeys() {
		p := snap.Pages[i]
		if !slices.Contains(c.FinalKeys, key) {
			if p.Found {
				tb.Fatalf("unexpected live key %q", key)
			}
			continue
		}
		var values []string
		for _, v := range p.Values {
			values = append(values, string(v.Bytes))
		}
		if !p.Found || p.DisplayKey != c.FinalKeys[0] || !slices.Equal(p.Aliases, c.FinalKeys[1:]) || !slices.Equal(values, c.FinalValues) {
			tb.Fatalf("retry final page %+v; want keys %q values %q", p, c.FinalKeys, c.FinalValues)
		}
	}
}

// TopicRetryInterveningCase reuses the ordinary cases and varies only the
// current-state change between a committed lost reply and its retry.
type TopicRetryInterveningCase struct {
	Initial, Final TopicRetryCase
	Changes        []TopicRequest
}

func TopicRetryInterveningCases() []TopicRetryInterveningCase {
	cases := TopicRetryCases()
	add, merge := cases[0], cases[5]
	updated := merge
	updated.FinalValues = append(slices.Clone(merge.FinalValues), TopicAliasValue)
	return []TopicRetryInterveningCase{
		{add, add, []TopicRequest{{Op: TopicOpRemove, Key: add.Request.Key, Values: []string{TopicAddValueSecond}}}},
		{merge, updated, []TopicRequest{TopicAliasReq(TopicOpAliasRemove, *merge.Request.IntoKey, *merge.Request.FromKey), {Op: TopicOpAdd, Key: merge.Request.FromKey, Values: []string{TopicAliasValue}}}},
	}
}
