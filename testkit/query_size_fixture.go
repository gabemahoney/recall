package testkit

// Generated query-size corpora use the JSONL connector and real workers,
// sharing the same settled store between core and surface regressions.

import (
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// QuerySizePhrase occurs in the middle of the oversized conversation.
const QuerySizePhrase = "agent_args after -- replace template args override"

// LoadQuerySizeCorpus makes each body slice one threaded conversation.
// The returned handle remains open; callers serving it must close it first.
func LoadQuerySizeCorpus(tb testing.TB, conversations [][]string) *Handle {
	tb.Helper()
	h := Load(tb, Options{JSONL: &JSONLOptions{NoFile: true}, Chunker: &ChunkerOptions{Kind: LLMFake}})
	var records []JSONLRecord
	n := 0
	for c, bodies := range conversations {
		conv := fmt.Sprintf("size-%d", c)
		records = append(records, JSONLRecord{Kind: jsonl.KindConversation, ID: conv, ConversationKind: "public_channel"})
		root := ""
		for i, body := range bodies {
			n++
			id := fmt.Sprintf("m%d", n)
			r := JSONLMessage(conv, id, "writer", i, body)
			r.ThreadRoot = root
			if root == "" {
				root = id
			}
			records = append(records, r)
		}
	}
	h.JSONL.RewriteSource(tb, RenderJSONLFile(records...))
	h.JSONL.Cycle(tb)
	h.JSONL.DrainQueues(tb)
	DrainSummaryQueue(tb, h)
	ConnectorsSingleDisabled(h.JSONL.Path).Write(tb, h.StateDir)
	VisibilityEmpty().Write(tb, h.StateDir)
	return h
}
