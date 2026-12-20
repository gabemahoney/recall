package core_test

// Fetch's concrete JSON, Unicode chain, mutation, snapshot and bounded-read
// contracts. Cursor wire validation and caller/refusal matrices live separately.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

func fetchCall(t *testing.T, s *store.Store, req core.FetchRequest) *core.FetchResponse {
	t.Helper()
	r, err := core.Fetch(t.Context(), s, req, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if r.Messages == nil || r.NotFound == nil || r.Changed == nil || r.HasMore != (r.NextCursor != nil) {
		t.Fatalf("invalid arrays/continuation: %+v", r)
	}
	if fetchSize(t, r) > 20_000 && (len(r.Messages)+len(r.NotFound)+len(r.Changed) != 1 || (len(r.Messages) == 1 && utf8.RuneCountInString(r.Messages[0].Text) > 1)) {
		t.Fatal("over-bound response violates the single-Answer metadata exception")
	}
	return r
}

func fetchRendered(t *testing.T, r *core.FetchResponse) []byte {
	t.Helper()
	b, err := core.EncodeFetchResponse(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fetchSize(t *testing.T, r *core.FetchResponse) int {
	t.Helper()
	return utf8.RuneCount(fetchRendered(t, r))
}

func fetchToken(t *testing.T, ids []int64, position int, body string) string {
	t.Helper()
	c := core.FetchCursor{IDs: ids, Position: position}
	if position > 0 {
		digest := sha256.Sum256([]byte(body))
		c.Digest = digest[:]
	}
	token, err := core.EncodeFetchCursor(&c)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func fetchState(t *testing.T, r *core.FetchResponse, ids []int64, position int, body string) {
	t.Helper()
	if len(ids) == 0 {
		if r.HasMore || r.NextCursor != nil {
			t.Fatal("completed chain retained a cursor")
		}
		return
	}
	if !r.HasMore || r.NextCursor == nil {
		t.Fatal("unfinished chain lost its cursor")
	}
	c, err := core.DecodeFetchCursor(*r.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	var digest []byte
	if position > 0 {
		sum := sha256.Sum256([]byte(body))
		digest = sum[:]
	}
	if !slices.Equal(c.IDs, ids) || c.Position != position || !bytes.Equal(c.Digest, digest) {
		t.Fatalf("cursor IDs/position/digest differ from delivered history: IDs=%v Position=%d", c.IDs, c.Position)
	}
}

func fetchInsert(t *testing.T, s *store.Store, body string) coretype.Item {
	t.Helper()
	count, err := s.CountItems(t.Context(), store.ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	it, err := s.InsertItem(t.Context(), coretype.Item{
		ExternalID: strconv.FormatInt(count+1, 10),
		Source:     "fetch-source", Scope: "fetch-scope", Author: "fetch-author", SourceRef: "fetch-reference",
		Timestamp: time.Unix(1_730_000_000, 0).In(time.FixedZone("fixture", 3600)), Text: body,
	})
	if err != nil {
		t.Fatal(err)
	}
	return it
}

func fetchMessage(it coretype.Item) core.FetchMessage {
	m := core.FetchMessage{ItemID: it.ID, Source: it.Source, Scope: it.Scope, Author: it.Author,
		SourceRef: it.SourceRef, Timestamp: time.Unix(it.Timestamp.Unix(), 0).UTC(), Text: it.Text}
	if it.MetadataJSON != "" {
		var snapshot struct {
			Name string `json:"conversation_name"`
			Kind string `json:"conversation_kind"`
		}
		if err := json.Unmarshal([]byte(it.MetadataJSON), &snapshot); err != nil {
			panic(err) // all callers supply valid fixture metadata
		}
		m.ConversationName, m.ConversationKind = snapshot.Name, snapshot.Kind
	}
	return m
}

func fetchResponse(messages ...core.FetchMessage) *core.FetchResponse {
	return &core.FetchResponse{Messages: append([]core.FetchMessage{}, messages...), NotFound: []int64{}, Changed: []int64{}}
}

func TestFetchEncoder_ExactJSON(t *testing.T) {
	zero, length := 0, 20
	r := fetchResponse(
		core.FetchMessage{ItemID: 7, SourceRef: "ref", Source: "source", Scope: "scope", Author: "author",
			ConversationName: "then", ConversationKind: "private_channel",
			Timestamp: time.Unix(0, 0).UTC(), Text: "<>&\"\n\t\x01界e\u0301", TextOffset: &zero, TextFullLength: &length},
		core.FetchMessage{ItemID: 8, Source: "source", Timestamp: time.Unix(0, 0).UTC(), Text: ""},
	)
	// Independent literal pins order, omissions, escaping, indentation and newline.
	want := `{
  "messages": [
    {
      "item_id": 7,
      "source_ref": "ref",
      "source": "source",
      "scope": "scope",
      "conversation_name": "then",
      "conversation_kind": "private_channel",
      "author": "author",
      "timestamp": "1970-01-01T00:00:00Z",
      "text": "\u003c\u003e\u0026\"\n\t\u0001界é",
      "text_offset": 0,
      "text_full_length": 20
    },
    {
      "item_id": 8,
      "source": "source",
      "timestamp": "1970-01-01T00:00:00Z",
      "text": ""
    }
  ],
  "not_found": [],
  "changed": [],
  "has_more": false
}
`
	if got := string(fetchRendered(t, r)); got != want {
		t.Fatalf("encoding:\n%s\nwant:\n%s", got, want)
	}
}

func TestFetchChain_UnicodeAndMaximalPieces(t *testing.T) {
	body := strings.Repeat("界🙂e\u0301<>&\"\n\x01", 2400)
	h := testkit.LoadQuerySizeCorpus(t, [][]string{{body}, {"tail"}})
	items, err := h.Store.ListItems(t.Context(), store.ListFilter{})
	if err != nil || len(items) != 2 {
		t.Fatalf("fixture: %d items, %v", len(items), err)
	}
	slices.SortFunc(items, func(a, b coretype.Item) int { return int(a.ID - b.ID) })
	missing := items[1].ID + 100
	ids := []int64{missing, items[0].ID, missing, items[1].ID, items[0].ID, missing + 1}
	pending := []int64{missing, items[0].ID, items[1].ID, missing + 1}
	req := core.FetchRequest{IDs: &ids}
	before := readQueryLog(t, h.Store)
	joined := ""
	position, pieces := 0, 0
	for page := 0; ; page++ {
		if page > utf8.RuneCountInString(body)+len(pending) {
			t.Fatal("chain did not terminate")
		}
		r := fetchCall(t, h.Store, req)
		if n := fetchSize(t, r); n > 20_000 {
			t.Fatalf("ordinary page has %d rendered code points", n)
		}
		if len(r.Changed) != 0 || len(r.Messages)+len(r.NotFound) == 0 {
			t.Fatal("unexpected change or no progress")
		}
		mi, ni := 0, 0
		for len(pending) > 0 {
			id := pending[0]
			if id == missing || id == missing+1 {
				if ni == len(r.NotFound) {
					break
				}
				if r.NotFound[ni] != id {
					t.Fatal("not-found answers out of order")
				}
				ni++
			} else {
				if mi == len(r.Messages) {
					break
				}
				m := r.Messages[mi]
				it := items[0]
				if id == items[1].ID {
					it = items[1]
				}
				want := fetchMessage(it)
				if id == items[0].ID {
					if m.TextOffset == nil || m.TextFullLength == nil || *m.TextOffset != position || *m.TextFullLength != utf8.RuneCountInString(body) || m.Text == "" || !utf8.ValidString(m.Text) {
						t.Fatalf("invalid Piece at %d: %+v", position, m)
					}
					want.Text = string([]rune(body)[position : position+utf8.RuneCountInString(m.Text)])
					want.TextOffset, want.TextFullLength = m.TextOffset, m.TextFullLength
					joined += m.Text
					position += utf8.RuneCountInString(m.Text)
					pieces++
				}
				if !reflect.DeepEqual(m, want) {
					t.Fatal("message differs from stored fields or exact rune slice")
				}
				mi++
				if id == items[0].ID && position < utf8.RuneCountInString(body) {
					// The next rune is tested with its actual successor, independently
					// of the production packer's endpoint search.
					trial := *r
					trial.Messages = slices.Clone(r.Messages)
					trial.Messages[mi-1].Text += string([]rune(body)[position])
					token := fetchToken(t, pending, position+1, body)
					trial.NextCursor = &token
					if position+1 == utf8.RuneCountInString(body) {
						token = fetchToken(t, pending[1:], 0, "")
					}
					if fetchSize(t, &trial) <= 20_000 {
						t.Fatal("Piece is not maximal with the actual successor cursor")
					}
					break
				}
				position = 0
			}
			pending = pending[1:]
		}
		if mi != len(r.Messages) || ni != len(r.NotFound) {
			t.Fatal("response answered beyond the first unfinished ID")
		}
		fetchState(t, r, pending, position, body)
		if !r.HasMore {
			break
		}
		req = core.FetchRequest{Cursor: *r.NextCursor}
	}
	if joined != body || pieces < 2 {
		t.Fatal("Pieces did not join to the full original UTF-8 body")
	}
	if after := readQueryLog(t, h.Store); !reflect.DeepEqual(before, after) {
		t.Fatal("fetch wrote query_log")
	}
}

func TestFetchChain_CurrentStateAndDigest(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	body := strings.Repeat("界e\u0301", 8000)
	a := fetchInsert(t, h.Store, body)
	b := fetchInsert(t, h.Store, "unreached")
	ids := []int64{a.ID, b.ID}
	first := fetchCall(t, h.Store, core.FetchRequest{IDs: &ids})
	if len(first.Messages) != 1 || first.Messages[0].TextOffset == nil || first.NextCursor == nil {
		t.Fatal("fixture must leave first message in progress")
	}
	position := utf8.RuneCountInString(first.Messages[0].Text)
	fetchState(t, first, ids, position, body)
	// Same rune length, and the entire undelivered suffix stays identical.
	// Hashing only that suffix would miss this edit to the delivered prefix.
	edited := "海" + body[len("界"):]
	if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ? WHERE id = ?`, edited, a.ID); err != nil {
		t.Fatal(err)
	}
	b.Text = strings.Repeat("後", 24_000)
	if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ? WHERE id = ?`, b.Text, b.ID); err != nil {
		t.Fatal(err)
	}
	changed := fetchCall(t, h.Store, core.FetchRequest{Cursor: *first.NextCursor})
	if !slices.Equal(changed.Changed, []int64{a.ID}) || len(changed.Messages) != 1 || changed.Messages[0].ItemID != b.ID || !changed.HasMore {
		t.Fatal("same-length edit did not terminate only its ID")
	}
	bPosition := utf8.RuneCountInString(changed.Messages[0].Text)
	fetchState(t, changed, ids[1:], bPosition, b.Text)
	last := fetchCall(t, h.Store, core.FetchRequest{Cursor: *changed.NextCursor})
	wantB := fetchMessage(b)
	bLength := utf8.RuneCountInString(b.Text)
	wantB.Text = string([]rune(b.Text)[bPosition:])
	wantB.TextOffset, wantB.TextFullLength = &bPosition, &bLength
	if !reflect.DeepEqual(last, fetchResponse(wantB)) || changed.Messages[0].Text+last.Messages[0].Text != b.Text {
		t.Fatal("continuing after changed reanswered the old ID or lost the next message")
	}
	// An old cursor remains meaningful: edit-back restores the exact body,
	// while metadata and the unreached message are taken from this call.
	a.Source, a.Scope, a.Author, a.SourceRef = "moved-source", "moved-scope", "new-author", "new-ref"
	a.Timestamp = a.Timestamp.Add(time.Hour).UTC()
	if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ?, source = ?, scope = ?, author = ?, source_ref = ?, timestamp = ? WHERE id = ?`,
		body, a.Source, a.Scope, a.Author, a.SourceRef, a.Timestamp.Unix(), a.ID); err != nil {
		t.Fatal(err)
	}
	b.Text = "current unreached text"
	if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ? WHERE id = ?`, b.Text, b.ID); err != nil {
		t.Fatal(err)
	}
	resumed := fetchCall(t, h.Store, core.FetchRequest{Cursor: *first.NextCursor})
	wantA := fetchMessage(a)
	wantA.Text = string([]rune(body)[position:])
	length := utf8.RuneCountInString(body)
	wantA.TextOffset, wantA.TextFullLength = &position, &length
	if !reflect.DeepEqual(resumed, fetchResponse(wantA, fetchMessage(b))) || first.Messages[0].Text+resumed.Messages[0].Text != body {
		t.Fatal("edit-back/metadata change/unreached edit did not return current exact records")
	}
	for _, offset := range []int{length, length + 1} {
		t.Run(fmt.Sprintf("defensive_position_%d", offset), func(t *testing.T) {
			r := fetchCall(t, h.Store, core.FetchRequest{Cursor: fetchToken(t, ids[:1], offset, body)})
			if !slices.Equal(r.Changed, ids[:1]) || len(r.Messages) != 0 || r.HasMore {
				t.Fatal("matching digest at/past text end must be changed")
			}
		})
	}
}

func TestFetchChain_MetadataProgress(t *testing.T) {
	for _, tc := range []struct {
		name, body  string
		alreadyOver bool
	}{
		{"escape crosses bound", strings.Repeat("<", 100), false},
		{"metadata already over", "界🙂", true},
		{"empty whole over", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			it := fetchInsert(t, h.Store, tc.body)
			ids := []int64{it.ID}
			var name string
			if tc.alreadyOver {
				name = strings.Repeat("界<&", 20_001)
			} else {
				// Empty text in an otherwise exact one-rune Piece response
				// isolates metadata's cost, including its real successor cursor.
				m := fetchMessage(it)
				zero, full := 0, utf8.RuneCountInString(tc.body)
				m.Text, m.ConversationName, m.ConversationKind, m.TextOffset, m.TextFullLength = "", "m", "private_channel", &zero, &full
				meta := fetchResponse(m)
				token := fetchToken(t, ids, 1, tc.body)
				meta.HasMore, meta.NextCursor = true, &token
				name = strings.Repeat("m", 1+20_000-3-fetchSize(t, meta))
			}
			metadata, err := json.Marshal(map[string]string{coretype.MetaConversationName: name, coretype.MetaConversationKind: "private_channel"})
			if err != nil {
				t.Fatal(err)
			}
			it.MetadataJSON = string(metadata)
			if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET metadata_json = ? WHERE id = ?`, it.MetadataJSON, it.ID); err != nil {
				t.Fatal(err)
			}
			req := core.FetchRequest{IDs: &ids}
			joined, position := "", 0
			for page := 0; ; page++ {
				if page > utf8.RuneCountInString(tc.body) {
					t.Fatal("metadata exception did not make progress")
				}
				r := fetchCall(t, h.Store, req)
				if len(r.Messages) != 1 || len(r.NotFound)+len(r.Changed) != 0 {
					t.Fatal("exception must hold exactly one Answer")
				}
				m := r.Messages[0]
				want := fetchMessage(it)
				want.Text = m.Text
				if tc.body != "" {
					full := utf8.RuneCountInString(tc.body)
					want.TextOffset, want.TextFullLength = &position, &full
				}
				if !reflect.DeepEqual(m, want) {
					t.Fatal("metadata clipped or Piece fields missing")
				}
				n := fetchSize(t, r)
				if (n > 20_000 && utf8.RuneCountInString(m.Text) > 1) || (tc.body != "" && m.Text == "") {
					t.Fatal("oversized response did not obey one-rune progress")
				}
				if !tc.alreadyOver && page == 0 {
					if m.Text != "<" || n <= 20_000 || n > 20_006 {
						t.Fatalf("forced escaped rune: text=%q encoded=%d", m.Text, n)
					}
					meta := *r
					meta.Messages = slices.Clone(r.Messages)
					meta.Messages[0].Text = ""
					if room := 20_000 - fetchSize(t, &meta); room != 3 {
						t.Fatalf("metadata must leave three code points, got %d", room)
					}
				}
				joined += m.Text
				position += utf8.RuneCountInString(m.Text)
				pending := ids
				if position == utf8.RuneCountInString(tc.body) {
					pending = nil
				}
				fetchState(t, r, pending, position, tc.body)
				if !r.HasMore {
					break
				}
				req = core.FetchRequest{Cursor: *r.NextCursor}
			}
			if joined != tc.body {
				t.Fatal("exception chain lost text")
			}
		})
	}
}

func TestFetchChain_NotFoundNumericBounds(t *testing.T) {
	for _, family := range []string{"13 digits", "19 digits", "mixed final fit"} {
		t.Run(family, func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			ids := make([]int64, core.MaxFetchIDs)
			for i := range ids {
				base := int64(1_000_000_000_000)
				if family == "19 digits" {
					base = 1_000_000_000_000_000_000
				} else if family == "mixed final fit" && i >= 80 {
					base = 10_000_000_000_000 - 80
				}
				ids[i] = base + int64(i)
			}
			obs := fetchObserve(t, h.Store)
			req := core.FetchRequest{IDs: &ids}
			var got []int64
			for page := 0; ; page++ {
				if page >= len(ids) {
					t.Fatal("all-not-found chain failed to finish")
				}
				obs.reset()
				r := fetchCall(t, h.Store, req)
				if len(r.Messages)+len(r.Changed) != 0 || len(r.NotFound) == 0 || fetchSize(t, r) > 20_000 {
					t.Fatal("all-not-found call violated bound or positive progress")
				}
				if family == "mixed final fit" && fetchSize(t, r) != 20_000 {
					t.Fatalf("mixed final response size=%d, want exactly 20000", fetchSize(t, r))
				}
				if family != "19 digits" && r.HasMore {
					t.Fatal("fitting final response paged")
				}
				if family == "19 digits" && page == 0 && !r.HasMore {
					t.Fatal("19-digit family must page")
				}
				pending := ids[len(got):]
				// The read prepass stops on complete no-cursor cost, which is
				// independent of where cursor-bearing greedy packing stops.
				complete := fetchResponse()
				stop := len(pending)
				for i, id := range pending {
					complete.NotFound = append(complete.NotFound, id)
					if fetchSize(t, complete) > 20_000 {
						stop = i + 1
						break
					}
				}
				obs.check(t, pending[:min(len(pending), ((stop+store.FetchBatchSize-1)/store.FetchBatchSize)*store.FetchBatchSize)], 0)
				got = append(got, r.NotFound...)
				fetchState(t, r, ids[len(got):], 0, "")
				if !r.HasMore {
					break
				}
				trial := *r
				trial.NotFound = append(slices.Clone(r.NotFound), ids[len(got)])
				next := ids[len(got)+1:]
				trial.HasMore, trial.NextCursor = len(next) > 0, nil
				if len(next) > 0 {
					token := fetchToken(t, next, 0, "")
					trial.NextCursor = &token
				}
				if fetchSize(t, &trial) <= 20_000 {
					t.Fatal("not-found page deferred a fitting next Answer")
				}
				req = core.FetchRequest{Cursor: *r.NextCursor}
			}
			if !slices.Equal(got, ids) {
				t.Fatal("not-found chain reordered, skipped or repeated an ID")
			}
			if family == "mixed final fit" {
				prefix := fetchResponse()
				prefix.NotFound = ids[:999]
				token := fetchToken(t, ids[999:], 0, "")
				prefix.HasMore, prefix.NextCursor = true, &token
				if fetchSize(t, prefix) <= 20_000 {
					t.Fatal("fixture lost its cursor-cost discontinuity")
				}
			}
		})
	}
}

func TestFetchChain_DefersAnswersAndNeverReanswers(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminal_%v", terminal), func(t *testing.T) {
			h := testkit.OpenEmptyStore(t)
			a := fetchInsert(t, h.Store, "a")
			b := fetchInsert(t, h.Store, "unreached")
			b.Author = strings.Repeat("m", 20_001)
			if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET author = ? WHERE id = ?`, b.Author, b.ID); err != nil {
				t.Fatal(err)
			}
			ids := []int64{a.ID, b.ID}
			missing := b.ID + 100
			if terminal {
				ids = []int64{a.ID, missing, b.ID}
			}
			want := fetchResponse(fetchMessage(a))
			token := fetchToken(t, ids[1:], 0, "")
			want.HasMore, want.NextCursor = true, &token
			a.Text = strings.Repeat("a", 1+20_000-fetchSize(t, want))
			want.Messages[0].Text = a.Text
			if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ? WHERE id = ?`, a.Text, a.ID); err != nil {
				t.Fatal(err)
			}
			first := fetchCall(t, h.Store, core.FetchRequest{IDs: &ids})
			if !reflect.DeepEqual(first, want) || fetchSize(t, first) != 20_000 {
				t.Fatal("fitting whole head did not defer the next answer")
			}
			trial := *first
			if terminal {
				trial.NotFound = []int64{missing}
				next := fetchToken(t, []int64{b.ID}, 0, "")
				trial.NextCursor = &next
			} else {
				m := fetchMessage(b)
				zero, length := 0, utf8.RuneCountInString(b.Text)
				m.Text, m.TextOffset, m.TextFullLength = "u", &zero, &length
				trial.Messages = append(slices.Clone(first.Messages), m)
				next := fetchToken(t, []int64{b.ID}, 1, b.Text)
				trial.NextCursor = &next
			}
			if fetchSize(t, &trial) <= 20_000 {
				t.Fatal("deferred answer actually fits")
			}
			// Mutate both completed and unreached IDs. Only the latter can
			// appear, with its current text; the completed ID stays consumed.
			if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET text = ? WHERE id IN (?,?)`, "新", a.ID, b.ID); err != nil {
				t.Fatal(err)
			}
			req := core.FetchRequest{Cursor: *first.NextCursor}
			var messages []core.FetchMessage
			var absent []int64
			for page := 0; ; page++ {
				if page > 2 {
					t.Fatal("deferred chain did not progress")
				}
				r := fetchCall(t, h.Store, req)
				messages = append(messages, r.Messages...)
				absent = append(absent, r.NotFound...)
				if len(r.Changed) != 0 {
					t.Fatal("unreached/completed edit reported changed")
				}
				if !r.HasMore {
					break
				}
				fetchState(t, r, []int64{b.ID}, 0, "")
				req = core.FetchRequest{Cursor: *r.NextCursor}
			}
			b.Text = "新"
			m := fetchMessage(b)
			zero, one := 0, 1
			m.TextOffset, m.TextFullLength = &zero, &one
			if !reflect.DeepEqual(messages, []core.FetchMessage{m}) || (terminal && !slices.Equal(absent, []int64{missing})) || (!terminal && len(absent) != 0) {
				t.Fatal("deferred chain lost/reanswered an ID or its current metadata")
			}
		})
	}
}

func TestFetchRead_StopsAfterOverflowBatch(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	head := fetchInsert(t, h.Store, strings.Repeat("界", 60_000))
	ids := []int64{head.ID}
	visibleRows := 1
	for i := 1; i < store.FetchBatchSize*3; i++ {
		it := fetchInsert(t, h.Store, "tail")
		if i%2 == 0 {
			if _, err := h.Store.DB().ExecContext(t.Context(), `UPDATE items SET scope = ? WHERE id = ?`, "hidden", it.ID); err != nil {
				t.Fatal(err)
			}
		} else if i < store.FetchBatchSize {
			visibleRows++
		}
		ids = append(ids, it.ID)
	}
	for len(ids) < core.MaxFetchIDs {
		ids = append(ids, int64(len(ids)+10_000))
	}
	obs := fetchObserve(t, h.Store)
	r, err := core.Fetch(t.Context(), h.Store, core.FetchRequest{IDs: &ids}, core.RestrictedVisibility([]core.ConversationKey{{Source: head.Source, Scope: head.Scope}}))
	if err != nil {
		t.Fatal(err)
	}
	obs.check(t, ids[:store.FetchBatchSize], visibleRows)
	if len(r.Messages) != 1 || len(r.NotFound)+len(r.Changed) != 0 || fetchSize(t, r) > 20_000 {
		t.Fatal("oversized head did not stop packing at one bounded Piece")
	}
	position := utf8.RuneCountInString(r.Messages[0].Text)
	if position == 0 || position >= utf8.RuneCountInString(head.Text) {
		t.Fatal("oversized head did not split")
	}
	fetchState(t, r, ids, position, head.Text)
}

func TestFetchRead_OneSnapshotAcrossBatches(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	var ids []int64
	var old []core.FetchMessage
	for range store.FetchBatchSize + 1 {
		it := fetchInsert(t, h.Store, "before")
		ids = append(ids, it.ID)
		old = append(old, fetchMessage(it))
	}
	writer, err := store.Open(h.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Error(err)
		}
	}()
	obs := fetchObserve(t, h.Store)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	reached, release := make(chan struct{}), make(chan struct{})
	obs.beforeBatch = func(batch int) {
		if batch == 2 {
			close(reached)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	type result struct {
		response *core.FetchResponse
		err      error
	}
	done := make(chan result, 1)
	go func() {
		r, err := core.Fetch(ctx, h.Store, core.FetchRequest{IDs: &ids}, testkit.OpenVisibility)
		done <- result{r, err}
	}()
	// Always join before the observer/store cleanup, including a failed
	// premise. No timing race or sleep controls the writer's commit.
	joined := false
	defer func() {
		cancel()
		if !joined {
			<-done
		}
	}()
	select {
	case <-reached:
	case r := <-done:
		joined = true
		t.Fatalf("fetch ended before second batch: %v", r.err)
	case <-ctx.Done():
		t.Fatal("reader did not reach its second batch")
	}
	updatedAt := time.Unix(1_740_000_000, 0).UTC()
	_, err = writer.DB().ExecContext(ctx, `UPDATE items SET text = ?, source = ?, scope = ?, author = ?, source_ref = ?, timestamp = ?`, "after", "new-source", "new-scope", "new-author", "new-ref", updatedAt.Unix())
	if err != nil {
		t.Fatalf("writer could not commit while read snapshot was held: %v", err)
	}
	close(release)
	var r result
	select {
	case r = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("fetch did not finish after writer committed")
	}
	if r.err != nil || !reflect.DeepEqual(r.response, fetchResponse(old...)) {
		t.Fatalf("in-flight call mixed database states: %v", r.err)
	}
	obs.check(t, ids, len(ids))
	obs.beforeBatch = nil
	obs.reset()
	for i := range old {
		old[i].Text, old[i].Source, old[i].Scope, old[i].Author, old[i].SourceRef, old[i].Timestamp = "after", "new-source", "new-scope", "new-author", "new-ref", updatedAt
	}
	after := fetchCall(t, h.Store, core.FetchRequest{IDs: &ids})
	if !reflect.DeepEqual(after, fetchResponse(old...)) {
		t.Fatal("later call did not see the committed text and metadata")
	}
	obs.check(t, ids, len(ids))
}

// fetchReadObservation records real statements, bound ID values, returned rows
// and column authorization on a sole pooled connection. It adds no source seam.
type fetchReadObservation struct {
	batches     [][]int64
	rows        int
	columns     map[string]bool
	problems    []string
	beforeBatch func(int)
}

func (o *fetchReadObservation) reset() {
	o.batches, o.rows, o.problems = nil, 0, nil
	o.columns = map[string]bool{}
}

func fetchObserve(t *testing.T, s *store.Store) *fetchReadObservation {
	t.Helper()
	o := &fetchReadObservation{}
	o.reset()
	s.DB().SetMaxOpenConns(1)
	install := func(remove bool) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := s.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		err = conn.Raw(func(dc any) error {
			raw := dc.(sqlite3driver.Conn).Raw()
			if remove {
				if err := raw.SetAuthorizer(nil); err != nil {
					return err
				}
				return raw.Trace(0, nil)
			}
			if err := raw.SetAuthorizer(func(action sqlite3.AuthorizerActionCode, table, column, _, _ string) sqlite3.AuthorizerReturnCode {
				if action == sqlite3.AUTH_READ && table == "items" {
					o.columns[column] = true
				}
				return sqlite3.AUTH_OK
			}); err != nil {
				return err
			}
			return raw.Trace(sqlite3.TRACE_STMT|sqlite3.TRACE_ROW, func(event sqlite3.TraceEvent, arg, _ any) error {
				stmt, ok := arg.(*sqlite3.Stmt)
				if !ok || !strings.Contains(strings.ToLower(stmt.ExpandedSQL()), "from items") {
					return nil
				}
				if event == sqlite3.TRACE_ROW {
					o.rows++
					return nil
				}
				if !stmt.ReadOnly() || raw.GetAutocommit() {
					o.problems = append(o.problems, "item SELECT outside a read transaction")
				}
				want := []string{"id", "source", "scope", "timestamp", "author", "source_ref", "text", "metadata_json"}
				var cols []string
				for i := range stmt.ColumnCount() {
					cols = append(cols, stmt.ColumnName(i))
				}
				if !slices.Equal(cols, want) {
					o.problems = append(o.problems, fmt.Sprintf("projection %v", cols))
				}
				_, tail, found := strings.Cut(stmt.ExpandedSQL(), "id IN (")
				if !found {
					o.problems = append(o.problems, "non-batched item read")
					return nil
				}
				inside, _, _ := strings.Cut(tail, ")")
				var ids []int64
				for _, value := range strings.Split(inside, ",") {
					id, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
					if err != nil {
						o.problems = append(o.problems, "invalid bound ID")
						return nil
					}
					ids = append(ids, id)
				}
				if len(ids) > store.FetchBatchSize {
					o.problems = append(o.problems, "unbounded batch")
				}
				if stmt.BindCount() < len(ids) {
					o.problems = append(o.problems, "item IDs are not parameterized")
				}
				o.batches = append(o.batches, ids)
				if o.beforeBatch != nil {
					o.beforeBatch(len(o.batches))
				}
				return nil
			})
		})
		if closeErr := conn.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	install(false)
	t.Cleanup(func() { install(true) })
	return o
}

func (o *fetchReadObservation) check(t *testing.T, ids []int64, rows int) {
	t.Helper()
	var got []int64
	for _, batch := range o.batches {
		got = append(got, batch...)
	}
	wantBatches := (len(ids) + store.FetchBatchSize - 1) / store.FetchBatchSize
	if len(o.problems) != 0 || !slices.Equal(got, ids) || o.rows != rows || len(o.batches) != wantBatches {
		t.Fatalf("item reads: batches=%d want=%d IDs equal=%v rows=%d want=%d problems=%v", len(o.batches), wantBatches, slices.Equal(got, ids), o.rows, rows, o.problems)
	}
	allowed := []string{"id", "source", "scope", "timestamp", "author", "source_ref", "text", "metadata_json"}
	for col := range o.columns {
		if !slices.Contains(allowed, col) {
			t.Fatalf("forbidden item column read: %s", col)
		}
	}
	for _, col := range allowed {
		if !o.columns[col] {
			t.Fatalf("item projection did not read %s", col)
		}
	}
}
