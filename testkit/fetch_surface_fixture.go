package testkit

// Generated fetch bodies and hand-derived record expectations. This is opt-in;
// the shared query and caller corpora remain unchanged.

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
)

const FetchSurfaceThreadCount = 192
const fetchSurfaceStem = "fetch-chain detail "
const fetchSurfaceUnicode = "界🙂<&\n"

// FetchSurfaceLongText is shared with visibility/mutation/secrets consumers.
func FetchSurfaceLongText() string { return strings.Repeat(fetchSurfaceUnicode, 5600) }

type FetchSurfaceFixture struct {
	Handle          *Handle
	ThreadIDs       []int64
	LongID, EmptyID int64
	Messages        map[int64]core.FetchMessage
}

// LoadFetchSurfaceCorpus uses the settled query-size loader. The caller closes
// Handle before serving its StateDir; JSONL remains available for in-process edits.
func LoadFetchSurfaceCorpus(tb testing.TB) FetchSurfaceFixture {
	tb.Helper()
	thread := make([]string, FetchSurfaceThreadCount)
	for i := range thread {
		thread[i] = fmt.Sprintf("%03d %s", i, strings.Repeat(fetchSurfaceStem, 28))
	}
	thread[40] = QuerySizePhrase + " " + thread[40]
	bodies := [][]string{thread, {FetchSurfaceLongText()}, {""}}
	h := LoadQuerySizeCorpus(tb, bodies)
	f := FetchSurfaceFixture{Handle: h, Messages: map[int64]core.FetchMessage{}}
	items := h.JSONL.Items(tb)
	n := 0
	for c, bs := range bodies {
		for _, body := range bs {
			n++
			it, ok := h.JSONL.Item(tb, fmt.Sprintf("size-%d", c), fmt.Sprintf("m%d", n))
			if !ok || it.Text != body {
				tb.Fatalf("fetch fixture item %d missing or body changed", n)
			}
			f.Messages[it.ID] = core.FetchMessage{ItemID: it.ID, SourceRef: it.SourceRef, Source: string(it.Source), Scope: it.Scope, ConversationKind: string(ingest.ConversationPublicChannel), Author: it.Author, Timestamp: it.Timestamp.UTC(), Text: body}
			switch c {
			case 0:
				f.ThreadIDs = append(f.ThreadIDs, it.ID)
			case 1:
				f.LongID = it.ID
			case 2:
				f.EmptyID = it.ID
			}
		}
	}
	if len(items) != len(f.Messages) {
		tb.Fatalf("fetch fixture has %d stored items, want %d", len(items), len(f.Messages))
	}
	return f
}
