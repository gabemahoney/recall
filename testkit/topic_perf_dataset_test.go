//go:build release

package testkit

// Pure workload-proof checks: no process or real backend is started.
import (
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

func TestTopicPerfMutationProofRejectsSatisfiedRequests(t *testing.T) {
	plan := PlanTopicPerf(TopicPerfSeed)
	topics := plan.Owners[0].Topics
	page := func(topic TopicPerfTopic) store.TopicGetPage {
		p := store.TopicGetPage{Found: true, DisplayKey: topic.Key, Aliases: slices.Clone(topic.Aliases)}
		for i, v := range topic.Values() {
			p.Values = append(p.Values, store.TopicGetValue{Position: int64(i), Bytes: []byte(v)})
		}
		return p
	}
	snapshot := func(pages ...store.TopicGetPage) TopicPerfWriteSnapshot {
		out := TopicPerfWriteSnapshot{Pages: pages}
		seen := map[string]bool{}
		for _, p := range pages {
			if !p.Found || seen[p.DisplayKey] {
				continue
			}
			seen[p.DisplayKey] = true
			out.Usage.TopicsUsed++
			out.Usage.ValuesUsed += int64(len(p.Values))
			out.Usage.BytesUsed += int64(len(p.DisplayKey))
			for _, k := range p.Aliases {
				out.Usage.BytesUsed += int64(len(k))
			}
			for _, v := range p.Values {
				out.Usage.BytesUsed += int64(len(v.Bytes))
			}
		}
		return out
	}
	for _, op := range []TopicOp{TopicOpAdd, TopicOpRemove, TopicOpAliasAdd, TopicOpAliasRemove, TopicOpDelete, TopicOpMerge} {
		t.Run(string(op), func(t *testing.T) {
			p := page(topics[0])
			request := TopicRequest{Op: op, Key: TopicKeyArg(p.DisplayKey)}
			before, after := snapshot(p), snapshot(p)
			switch op {
			case TopicOpAdd, TopicOpRemove:
				request.Values = []string{string(p.Values[len(p.Values)-1].Bytes)}
				smaller := p
				smaller.Values = slices.Clone(p.Values[:len(p.Values)-1])
				before = snapshot(smaller)
				if op == TopicOpRemove {
					before, after = after, before
				}
			case TopicOpAliasAdd, TopicOpAliasRemove:
				request.Aliases = []string{TopicPerfExtraAlias}
				larger := p
				larger.Aliases = append(slices.Clone(p.Aliases), TopicPerfExtraAlias)
				after = snapshot(larger)
				if op == TopicOpAliasRemove {
					before, after = after, before
				}
			case TopicOpDelete:
				after = snapshot(store.TopicGetPage{})
			case TopicOpMerge:
				source := page(topics[1])
				request = TopicMergeReq(p.DisplayKey, source.DisplayKey)
				before = snapshot(p, source)
				merged := p
				merged.Aliases = slices.Concat(p.Aliases, []string{source.DisplayKey}, source.Aliases)
				merged.Values = slices.Concat(p.Values, source.Values)
				after = snapshot(merged, merged)
			}
			if err := CheckTopicPerfMutation(request, before, after); err != nil {
				t.Fatalf("real mutation rejected: %v", err)
			}
			if err := CheckTopicPerfMutation(request, before, before); err == nil {
				t.Fatal("no-op from unchanged premise passed")
			}
			if err := CheckTopicPerfMutation(request, after, after); err == nil {
				t.Fatal("already-satisfied repeat became a mutation sample")
			}
		})
	}
}

// The write-lock plan uses full bounded batches; the latency plan uses one
// item. Their shared result check must preserve both populations.
func TestTopicPerfResultChecksFullSuppliedBatch(t *testing.T) {
	values := TopicItemStrings(TopicAddCallLimitCases().ItemAt)
	aliases := TopicAliasCallLimitCases().ItemAt
	for _, op := range []TopicOp{TopicOpAdd, TopicOpRemove, TopicOpAliasAdd, TopicOpAliasRemove} {
		t.Run(string(op), func(t *testing.T) {
			req := TopicRequest{Op: op, Key: TopicKeyArg(TopicKeyPlaceholder)}
			res := TopicResult{Op: op}
			switch op {
			case TopicOpAdd:
				req.Values = values
				res.Add = &core.TopicAddResult{Outcomes: TopicStoredOutcomes(len(values))}
			case TopicOpRemove:
				req.Values = values
				res.Remove = &core.TopicRemoveResult{Outcomes: TopicNotStoredOutcomes(len(values))}
			case TopicOpAliasAdd:
				req.Aliases = aliases
				res.AliasAdd = &core.TopicAliasAddResult{Outcomes: TopicSetOutcomes(len(aliases))}
			case TopicOpAliasRemove:
				req.Aliases = aliases
				res.AliasRemove = &core.TopicAliasRemoveResult{Outcomes: TopicNotSetOutcomes(len(aliases))}
			}
			if err := CheckTopicPerfResult(req, res); err != nil {
				t.Fatal(err)
			}
			switch op {
			case TopicOpAdd:
				res.Add.Outcomes = res.Add.Outcomes[:len(values)-1]
			case TopicOpRemove:
				res.Remove.Outcomes = res.Remove.Outcomes[:len(values)-1]
			case TopicOpAliasAdd:
				res.AliasAdd.Outcomes = res.AliasAdd.Outcomes[:len(aliases)-1]
			case TopicOpAliasRemove:
				res.AliasRemove.Outcomes = res.AliasRemove.Outcomes[:len(aliases)-1]
			}
			if err := CheckTopicPerfResult(req, res); err == nil {
				t.Fatal("incomplete supplied batch accepted")
			}
		})
	}
}

// Scoped pages omit display keys; their values still have to belong to the
// requested Topic and owner. All-Topics pages identify each hit by display key.
func TestTopicPerfSearchReadScope(t *testing.T) {
	d := TopicPerfDataset{Plan: PlanTopicPerf(TopicPerfSeed)}
	topic := d.Plan.Owners[0].Topics[TopicPerfFirstTopic]
	otherTopic := d.Plan.Owners[0].Topics[TopicPerfSecondTopic]
	otherOwner := d.Plan.Owners[1].Topics[TopicPerfFirstTopic]
	for _, tc := range []struct {
		name      string
		scope     string
		display   string
		base      int
		duplicate bool
		wantError bool
	}{
		{name: "scoped", scope: TopicPerfWithin, base: topic.ValueBase},
		{name: "scoped unexpected display key", scope: TopicPerfWithin, display: topic.Key, base: topic.ValueBase, wantError: true},
		{name: "scoped other Topic", scope: TopicPerfWithin, base: otherTopic.ValueBase, wantError: true},
		{name: "scoped other owner", scope: TopicPerfWithin, base: otherOwner.ValueBase, wantError: true},
		{name: "scoped duplicate", scope: TopicPerfWithin, base: topic.ValueBase, duplicate: true, wantError: true},
		{name: "all Topics", display: topic.Key, base: topic.ValueBase},
		{name: "all missing display key", base: topic.ValueBase, wantError: true},
		{name: "all other owner", display: otherOwner.Key, base: otherOwner.ValueBase, wantError: true},
		{name: "all wrong Topic value", display: topic.Key, base: otherTopic.ValueBase, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []string{core.TopicSearchModeLexical, core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				t.Run(mode, func(t *testing.T) {
					req := d.ReadRequest(0, TopicOpSearch, mode, tc.scope)
					notYet := int64(0)
					res := TopicResult{Op: TopicOpSearch, Search: &core.TopicSearchResult{NotYetSearchable: &notYet}}
					for i := 0; i < core.DefaultK; i++ {
						n := tc.base + i
						if tc.duplicate {
							n = tc.base
						}
						res.Search.Results = append(res.Search.Results, core.TopicSearchRow{DisplayKey: tc.display, Value: TopicReleaseValue(n)})
					}
					if err := d.CheckReadResult(0, req, res); (err != nil) != tc.wantError {
						t.Fatalf("CheckReadResult error=%v, wantError=%t", err, tc.wantError)
					}
				})
			}
		})
	}
}
