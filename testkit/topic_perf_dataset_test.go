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
