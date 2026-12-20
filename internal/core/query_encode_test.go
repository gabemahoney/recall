package core

// Incremental page sizes must equal the shared wire encoder, including nesting,
// optional metadata, escaping and changing continuation tokens.

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/coretype"
)

func TestQueryPageSizer_MatchesEncoding(t *testing.T) {
	name, requestID, total := "界 <&>\"\n", "request\"<&>", int64(128)
	conversationName := strings.Repeat(name, 1000)
	stamp := time.Date(2026, time.March, 2, 9, 0, 0, 123, time.UTC)
	results := []coretype.Envelope{
		{Source: "work", Text: "short", Timestamp: stamp, Mode: coretype.RetrievalModeBrowse,
			Constituents: []coretype.Constituent{}, MatchedConstituents: []coretype.Constituent{}},
		{Source: "work", Text: "\"\\\n\t<>&\u2028\u2029", Timestamp: stamp, Score: 0.25,
			ConversationName: conversationName, ConversationKind: "private_channel",
			Constituents:        []coretype.Constituent{{ItemID: 9, SourceRef: name, ConversationName: conversationName, ConversationKind: "private_channel"}},
			MatchedConstituents: []coretype.Constituent{{ItemID: 9, ConversationName: conversationName, ConversationKind: "private_channel"}},
			Posters:             []coretype.HitPoster{{PosterID: "work:U0EXAMPLE001", NamesAtIngest: []string{name}, CurrentName: &name}}},
		{Source: "work", Text: "界🙂é\xff", Timestamp: stamp,
			TimestampRange: &coretype.TimestampRange{Start: stamp, End: stamp},
			TextTruncated:  true, TextFullLength: 2100, TopicSummary: name},
	}
	for _, tc := range []struct {
		name      string
		base      Page
		delivered int // Nonnegative values mint cursors; negative keeps the base cursor.
	}{
		{"terminal", Page{}, -1},
		{"terminal with cursor", Page{NextCursor: &name}, -1},
		{"budget exhausted", Page{TotalMatching: &total}, -1},
		{"empty matched posters", Page{MatchedPosters: []MatchedPoster{}, RequestID: &requestID}, -1},
		{"cursor 9 to 10", Page{RequestID: &requestID, TotalMatching: &total}, 8},
		{"cursor 99 to 100 with metadata", Page{RequestID: &requestID, TotalMatching: &total,
			MatchedPosters: []MatchedPoster{{PosterID: "work:U0EXAMPLE001", MatchedName: &name, CurrentName: &name}, {PosterID: "work:U0EXAMPLE002"}}}, 98},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sizer, err := newQueryPageSizer(&tc.base)
			if err != nil {
				t.Fatal(err)
			}
			for n := 0; n <= len(results); n++ {
				if n > 0 {
					if err := sizer.add(&results[n-1]); err != nil {
						t.Fatal(err)
					}
				}
				page := tc.base
				page.Results = results[:n]
				page.HasMore = tc.delivered >= 0
				page.MoreBeyondBudget = tc.name == "budget exhausted"
				if page.HasMore && n > 0 {
					cursor, err := EncodeCursor(&CursorPayload{ReferenceTime: stamp, Delivered: tc.delivered + n,
						Position: KeysetPosition{ItemID: int64(tc.delivered + n), Timestamp: stamp}})
					if err != nil {
						t.Fatal(err)
					}
					page.NextCursor = &cursor
				}
				got, err := sizer.size(&page)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := EncodeQueryPage(&page)
				if err != nil {
					t.Fatal(err)
				}
				if want := utf8.RuneCount(raw); got != want {
					t.Errorf("prefix %d: size = %d, canonical encoding has %d code points", n, got, want)
				}
			}
		})
	}
}

func TestQueryPageSizer_EncodingError(t *testing.T) {
	sizer, err := newQueryPageSizer(&Page{})
	if err != nil {
		t.Fatal(err)
	}
	env := coretype.Envelope{Score: math.NaN()}
	err = sizer.add(&env)
	_, canonicalErr := EncodeQueryPage(&Page{Results: []coretype.Envelope{env}})
	if err == nil || canonicalErr == nil {
		t.Fatalf("incremental error = %v, canonical error = %v", err, canonicalErr)
	}
	var incrementalValueError, canonicalValueError *json.UnsupportedValueError
	if !errors.As(err, &incrementalValueError) || !errors.As(canonicalErr, &canonicalValueError) {
		t.Fatalf("want inspectable JSON unsupported-value errors; incremental error = %v, canonical error = %v", err, canonicalErr)
	}
}
