package core_test

// Cursor codec unit tests. The codec boundary
// of every cursor-bearing operation — query (EncodeCursor /
// DecodeCursor), poster list (EncodePosterListCursor /
// DecodePosterListCursor), poster name lookup (EncodePosterLookupCursor /
// DecodePosterLookupCursor), poster conversations
// (EncodePosterConversationsCursor / DecodePosterConversationsCursor) and
// conversation members (EncodeConversationMembersCursor /
// DecodeConversationMembersCursor). Cover:
//   - decode(encode(payload)) is field-identical for every operation,
//     including nanosecond ReferenceTime and Delivered (query), every
//     frozen filter, k, max_total, delivered count and last poster ID
//     (poster list), and the raw query (non-ASCII, unnormalized and
//     decomposed text kept verbatim), exact flag, k, max_total,
//     delivered count and last (score, poster ID) position (poster
//     lookup), and the positional, k, max_total, delivered count and
//     last delivered key (the two membership reads);
//   - a query cursor carrying a poster filter and its frozen matched-poster
//     set keeps the filter value and every entry — order, poster
//     IDs, null matched_name and null current_name included — under
//     version byte 1, here and in a fresh process;
//   - the lookup position score survives the codec bit-exactly
//     (math.Float64bits), on the wire and after decode, for scores a
//     15-digit or otherwise rounded rendering would change;
//   - a token minted in this process decodes, and re-encodes
//     byte-identically, in a fresh process of the test binary (restart
//     survival, no hidden in-process state), the lookup score bit-exact
//     there too;
//   - output uses only the URL-safe base64 alphabet, no `=` padding;
//   - every failure mode returns a *CursorError (errors.As-detectable)
//     whose message carries the re-issue guidance, none panic, and
//     errors.Is(err, ErrCursor) holds — at every decode entry point;
//   - operation binding: each decode entry point rejects
//     another operation's token (and an untagged token, for the poster
//     operations) as CursorErrMalformed wrapping ErrCursorOperation,
//     and the poster-list, poster-lookup and membership-read entry
//     points reject payloads no page could have issued;
//   - pre-feature query cursors: a
//     pre-request-id body and tokens minted by the 237ea59 encoder (no
//     operation marker, no poster filter) decode as query cursors with no
//     poster set, and today's encoder preserves every 237ea59 payload byte
//     except ReferenceTime's fixed-width formatting, so an unused poster
//     filter adds nothing to the wire;
//   - no payload carries visibility or caller data: the wire
//     keys of every payload are a closed set;
//   - the Topic cursors (topic_get, topic_list, topic_owners, topic_search): the one place a payload carries caller identity,
//     the TopicCursorBinding (an owner's identity, or the admin marker, a
//     flag that holds no secret, with the target on a single-owner
//     operation). Round trip field by field for every binding form, in
//     process and in a fresh process; cross-operation rejection in both
//     directions against every other cursor, the other Topic tags
//     included; every payload no page could have issued (k and budget
//     bounds, delivered count, a negative position, a missing last key,
//     a binding that does not fit) as a typed cursor error; a delivered
//     count equal to max_total, which a Topic cursor accepts and a
//     message cursor does not; and the closed wire-key set of each
//     binding form. Exempt from the rule above that no payload carries
//     caller data: the exception is the binding and nothing else. The
//     search payload adds its scope, frozen query (mode and text) and
//     last (score, key, position), the score carried bit-exact; its
//     search-only invalid payloads (scope, mode, blank and
//     over-bound text, a score that is not a number) are rejected at the
//     decoder and through core's search (the one invalid-cursor error),
//     and who may continue a search chain is pinned through core's search
//     (TestCursorCodec_TopicSearchBinding).
//   - fetch cursors: ordered signed-delta varints in one byte-string,
//     int64/count boundaries, exact stream consumption, Position/digest
//     coupling and the same framing, operation and restart contracts.
//
// Not here: how a Topic cursor's binding and causes render through the
// get, list and owners operations (topics_errors_test.go), which caller
// may present which cursor for those operations (topics_errors_test.go and the acceptance
// suites), cross-operation rejection through the CLI and MCP surfaces
// (the surface binding and acceptance tests), poster-list,
// poster-lookup and membership-read chains through their core entry
// points (the poster read, poster lookup and membership read tests), and
// the poster set staying frozen across a real chain with a mid-chain
// rename (the poster filter behaviour tests).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/text/unicode/norm"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// samplePayloadRequestID is the request-id the round-trip fixture pins.
// It is a canonical lowercase RFC 4122 v4 UUID (the shape core.newRequestID
// mints) — NOT corpus data (no channel/author/external-id/text
// fragment), so it lives inline here rather than in testkit: the request-id
// is chain-identity metadata, outside the corpus-literal deny-set.
const samplePayloadRequestID = "3f2a1c8e-9b47-4d61-a2f0-1e5c7b90d834"

// cursorReIssueGuidance is the stable substring every decode failure carries.
const cursorReIssueGuidance = "re-issue the query from page 1"

func TestCursorCodec_ReferenceTimeFixedWidth(t *testing.T) {
	var tokenLength int
	for _, tc := range []struct {
		name, stamp string
	}{
		{"whole second", "2027-03-14T15:09:26Z"},
		{"trimmed fraction", "2027-03-14T15:09:26.1234Z"},
		{"nanoseconds", "2027-03-14T15:09:26.123456789Z"},
		{"offset", "2027-03-14T16:09:26.1234+01:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := samplePayload()
			var err error
			p.ReferenceTime, err = time.Parse(time.RFC3339Nano, tc.stamp)
			if err != nil {
				t.Fatal(err)
			}
			// Plain time.Time JSON is the old, trimmed wire representation.
			oldToken := cursorV1Token(t, p)
			old, err := core.DecodeCursor(oldToken)
			if err != nil {
				t.Fatal(err)
			}
			if !old.ReferenceTime.Equal(p.ReferenceTime) {
				t.Fatalf("old-format reference time = %v, want %v", old.ReferenceTime, p.ReferenceTime)
			}
			token, err := core.EncodeCursor(p)
			if err != nil {
				t.Fatal(err)
			}
			if tokenLength == 0 {
				tokenLength = len(token)
			} else if len(token) != tokenLength {
				t.Errorf("cursor length = %d, want %d regardless of reference time", len(token), tokenLength)
			}
			var wire struct{ ReferenceTime string }
			body := cursorWireBody(t, token)
			if err := json.Unmarshal(body, &wire); err != nil {
				t.Fatal(err)
			}
			if len(wire.ReferenceTime) != 30 || wire.ReferenceTime[19] != '.' || wire.ReferenceTime[29] != 'Z' {
				t.Errorf("reference time = %q, want UTC with exactly nine fractional digits", wire.ReferenceTime)
			}
			// The original decoder used plain time.Time JSON too: fixed-width
			// tokens must remain readable by it, without a version change.
			var decoded core.CursorPayload
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			if !decoded.ReferenceTime.Equal(p.ReferenceTime) {
				t.Errorf("fixed-format reference time = %v, want %v", decoded.ReferenceTime, p.ReferenceTime)
			}
		})
	}
}

// samplePayload returns a payload with every field populated at full
// precision so the round-trip test can catch a silent truncation
// (e.g. RFC3339 seconds-only) or a dropped Delivered counter.
func samplePayload() *core.CursorPayload {
	// Nanosecond-precision timestamp in UTC: the codec must round-trip
	// this byte-identically (the codec uses stdlib JSON, which
	// preserves time.Time to nanoseconds).
	ref := time.Date(2027, 3, 14, 15, 9, 26, 535897932, time.UTC)
	pos := core.KeysetPosition{
		SortKey:   0.123456789,
		Timestamp: time.Date(2027, 1, 24, 13, 41, 7, 88_000_000, time.UTC),
		ItemID:    42,
	}
	return &core.CursorPayload{
		Query: core.NormalizedQuery{
			Mode: coretype.RetrievalModeSemantic,
			Text: "cost surprise",
			Filter: core.FilterSpec{
				Source: testkit.SourceSlackfake,
				Scope:  testkit.ChannelEngInfraEmberwatch,
				Author: testkit.AuthorPriyankaRao,
				After:  time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
				Before: time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC),
				Pairs: []core.KV{
					{Key: "public"},
					{Key: "team", Value: "infra", ValueSet: true},
				},
			},
			K:        8,
			MaxTotal: 100,
		},
		ReferenceTime: ref,
		Position:      pos,
		Delivered:     17,
		RequestID:     samplePayloadRequestID,
	}
}

// cursorStrPtr returns a pointer to s, for the poster filter value and
// the matched-poster names (nil means JSON null).
func cursorStrPtr(s string) *string { return &s }

// posterFilterPayloadCases are query payloads carrying an active poster
// filter and the matched-poster set its fresh query froze, in
// poster-ID order as resolution mints it: an ID match (null
// matched_name), a renamed poster matched by its past name, and a shared
// name matching several posters, one with no known current name (null
// current_name). Every other field is samplePayload's. Poster IDs, names
// and filter values are name-lookup fixture constants.
func posterFilterPayloadCases() []struct {
	name string
	in   *core.CursorPayload
} {
	withPoster := func(value string, matched ...core.MatchedPoster) *core.CursorPayload {
		p := samplePayload()
		p.Query.Filter.Poster = cursorStrPtr(value)
		p.Query.MatchedPosters = matched
		return p
	}
	return []struct {
		name string
		in   *core.CursorPayload
	}{
		{"ID match, matched_name null", withPoster(testkit.NameLookupRenamedID, core.MatchedPoster{
			PosterID: testkit.NameLookupRenamedID, CurrentName: cursorStrPtr(testkit.NameLookupRenamedCurrentName),
		})},
		{"past-name match, matched_name differs from current_name", withPoster(testkit.NameLookupRenamedPastName, core.MatchedPoster{
			PosterID:    testkit.NameLookupRenamedID,
			MatchedName: cursorStrPtr(testkit.NameLookupRenamedPastName),
			CurrentName: cursorStrPtr(testkit.NameLookupRenamedCurrentName),
		})},
		{"shared name, several posters, one current_name null", withPoster(testkit.NameLookupQueryShared,
			core.MatchedPoster{
				PosterID:    testkit.NameLookupSharedUpperID,
				MatchedName: cursorStrPtr(testkit.NameLookupSharedName),
				CurrentName: cursorStrPtr(testkit.NameLookupSharedName),
			},
			core.MatchedPoster{
				PosterID:    testkit.NameLookupSharedLowerID,
				MatchedName: cursorStrPtr(testkit.NameLookupSharedName),
			},
		)},
	}
}

// fmtCursorPayload renders p as its JSON so a drift in a pointer field
// shows the value, not an address.
func fmtCursorPayload(p *core.CursorPayload) string {
	b, _ := json.Marshal(p)
	return string(b)
}

// cursorBoolPtr returns a pointer to b, for the poster list's tri-state bot
// filter.
func cursorBoolPtr(b bool) *bool { return &b }

// samplePosterListCursor returns a poster-list payload with every field
// set to a non-zero value, so a dropped or mis-tagged field shows up as
// a diff. Instances and poster IDs are the testkit contract
// placeholders.
func samplePosterListCursor() *core.PosterListCursor {
	return &core.PosterListCursor{
		Bot:         cursorBoolPtr(true),
		Source:      testkit.ContractInstance,
		IncludeGone: true,
		K:           7,
		MaxTotal:    40,
		Delivered:   14,
		After:       testkit.ContractPosterID,
	}
}

// posterListCursorCases are the poster-list payloads the round-trip and
// fresh-process tests carry through the codec: every filter shape (bot
// true / false / none, source set / unset, include_gone on / off) and
// the boundary values the decoder must still accept.
func posterListCursorCases() []struct {
	name string
	in   *core.PosterListCursor
} {
	return []struct {
		name string
		in   *core.PosterListCursor
	}{
		{"every filter set, bot true", samplePosterListCursor()},
		{"bot false is kept distinct from no bot filter", &core.PosterListCursor{
			Bot: cursorBoolPtr(false), Source: testkit.ContractInstanceOther, IncludeGone: false,
			K: 25, MaxTotal: 100, Delivered: 50, After: testkit.ContractPosterIDOther,
		}},
		{"no filters", &core.PosterListCursor{
			IncludeGone: true, K: 25, MaxTotal: 100, Delivered: 25, After: testkit.ContractBotPosterID,
		}},
		{"boundaries: k at MaxK, delivered at budget-1", &core.PosterListCursor{
			K: core.MaxK, MaxTotal: core.MaxK + 1, Delivered: core.MaxK, After: testkit.ContractInstance + ":" + testkit.ContractPosterNativeThird,
		}},
		{"boundaries: k 1, budget 1, delivered 0", &core.PosterListCursor{
			Bot: cursorBoolPtr(false), K: 1, MaxTotal: 1, Delivered: 0, After: testkit.ContractInstanceOther + ":" + testkit.ContractPosterNativeFourth,
		}},
	}
}

// samplePosterLookupCursor returns a poster-lookup payload with every
// field set to a non-zero value, the exact flag on, a non-ASCII query
// and a score a 15-significant-digit rendering would change. The query and
// poster ID are name-lookup fixture constants.
func samplePosterLookupCursor() *core.PosterLookupCursor {
	return &core.PosterLookupCursor{
		Query:      testkit.NameLookupQueryMultiWholeWins,
		Exact:      true,
		K:          7,
		MaxTotal:   40,
		Delivered:  14,
		AfterScore: 1.0 / 3,
		AfterID:    testkit.NameLookupNonASCIIID,
	}
}

// posterLookupCursorCases are the poster-lookup payloads the round-trip
// and fresh-process tests carry through the codec: non-ASCII, raw
// (unnormalized) and decomposed queries, both exact-flag values, the
// k / budget / delivered boundaries the decoder must still accept, and
// position scores whose shortest decimal form needs 16-17 significant
// digits or sits at the edges of (0, 1].
func posterLookupCursorCases() []struct {
	name string
	in   *core.PosterLookupCursor
} {
	// Summed at run time: the constant expression 0.1 + 0.2 is folded
	// exactly to 0.3. The run-time sum is 0x3FD3333333333334, one ulp
	// above 0.3 (= math.Nextafter(0.3, 1)).
	tenth, fifth := 0.1, 0.2
	return []struct {
		name string
		in   *core.PosterLookupCursor
	}{
		{"exact on, non-ASCII query, score 1/3", samplePosterLookupCursor()},
		{"non-Latin query, score 0.1+0.2 (one ulp above 0.3)", &core.PosterLookupCursor{
			Query: testkit.NameLookupQueryEmptyCodes, K: 25, MaxTotal: 100, Delivered: 25,
			AfterScore: tenth + fifth, AfterID: testkit.NameLookupNonLatinID,
		}},
		{"raw unnormalized query kept verbatim, score one ulp below 0.3", &core.PosterLookupCursor{
			Query: testkit.NameLookupQueryAt, K: 3, MaxTotal: 10, Delivered: 3,
			AfterScore: math.Nextafter(0.3, 0), AfterID: testkit.NameLookupLadderNgramID,
		}},
		{"decomposed query kept decomposed, ladder substring score 151/180", &core.PosterLookupCursor{
			Query: norm.NFD.String(testkit.NameLookupQueryAccent), K: 2, MaxTotal: 9, Delivered: 4,
			AfterScore: 151.0 / 180, AfterID: testkit.NameLookupLadderSubstringID,
		}},
		{"exact on, score 1", &core.PosterLookupCursor{
			Query: testkit.NameLookupQueryTypoCodePoints, Exact: true, K: 5, MaxTotal: 6, Delivered: 5,
			AfterScore: 1, AfterID: testkit.NameLookupShortTokenID,
		}},
		{"boundaries: k at MaxK, delivered at budget-1, score one ulp below 1", &core.PosterLookupCursor{
			Query: testkit.NameLookupQueryLadder, K: core.MaxK, MaxTotal: core.MaxK + 1, Delivered: core.MaxK,
			AfterScore: math.Nextafter(1, 0), AfterID: testkit.NameLookupSharedLowerID,
		}},
		{"boundaries: k 1, budget 1, delivered 0, smallest positive score", &core.PosterLookupCursor{
			Query: testkit.NameLookupQueryMycc, K: 1, MaxTotal: 1, Delivered: 0,
			AfterScore: math.SmallestNonzeroFloat64, AfterID: testkit.NameLookupSharedUpperID,
		}},
	}
}

// fmtPosterLookupCursor renders p with the score's exact bits so a
// one-ulp drift is visible in a diff.
func fmtPosterLookupCursor(p *core.PosterLookupCursor) string {
	b, _ := json.Marshal(p)
	return fmt.Sprintf("%s (AfterScore bits %#016x)", b, math.Float64bits(p.AfterScore))
}

// samplePosterConversationsCursor and sampleConversationMembersCursor
// return membership-read payloads with every field set to a non-zero
// value. IDs are the testkit membership-seed placeholders.
func samplePosterConversationsCursor() *core.PosterConversationsCursor {
	return &core.PosterConversationsCursor{
		PosterID: testkit.MembershipSeedHubID, K: 7, MaxTotal: 40, Delivered: 14, After: testkit.MembershipSeedDMRef,
	}
}

func sampleConversationMembersCursor() *core.ConversationMembersCursor {
	return &core.ConversationMembersCursor{
		Conversation: testkit.MembershipSeedCommonsRef, K: 7, MaxTotal: 40, Delivered: 14, After: testkit.MembershipSeedGoneID, HumansOnly: true,
	}
}

func sampleFetchCursor() *core.FetchCursor {
	return &core.FetchCursor{
		IDs:      []int64{math.MaxInt64, 1, 129, 128, math.MaxInt64 - 1},
		Position: 17,
		Digest:   bytes.Repeat([]byte{0x7f, 0x80}, 16),
	}
}

func fetchCursorCases() []struct {
	name string
	in   *core.FetchCursor
} {
	ids := make([]int64, 1000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	unissued := sampleFetchCursor()
	unissued.IDs, unissued.Position = []int64{math.MaxInt64}, math.MaxInt
	return []struct {
		name string
		in   *core.FetchCursor
	}{
		{"minimum ID, no partial head", &core.FetchCursor{IDs: []int64{1}}},
		{"non-monotone IDs, signed-delta extremes, partial head", sampleFetchCursor()},
		{"1000 IDs, no partial head", &core.FetchCursor{IDs: ids}},
		// Decode validates structure, not a stored body or historic issuance.
		{"structurally valid without issuance history", unissued},
	}
}

func fetchCursorToken(t *testing.T, p *core.FetchCursor) string {
	t.Helper()
	tok, err := core.EncodeFetchCursor(p)
	if err != nil {
		t.Fatalf("EncodeFetchCursor: %v", err)
	}
	return tok
}

// Identify the private byte-string field names by their roles; only Op and
// Position have named wire contracts. The wire tests check their contents
// independently and the closed key table rejects any additional fields.
func fetchCursorByteKeys(t *testing.T) (packed, digest string) {
	t.Helper()
	in := sampleFetchCursor()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(cursorWireBody(t, fetchCursorToken(t, in)), &obj); err != nil {
		t.Fatal(err)
	}
	for key, raw := range obj {
		if key == "Op" || key == "Position" {
			continue
		}
		var value []byte
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatalf("fetch field %q is not bytes: %v", key, err)
		}
		if bytes.Equal(value, in.Digest) {
			digest = key
		} else {
			packed = key
		}
	}
	if packed == "" || digest == "" {
		t.Fatal("fetch wire must contain packed IDs and the partial head's digest")
	}
	return packed, digest
}

// membershipCursorCase is one membership-read payload pair the
// round-trip and fresh-process tests carry through the codec: the same
// chain state for each operation.
type membershipCursorCase struct {
	name    string
	convs   *core.PosterConversationsCursor
	members *core.ConversationMembersCursor
}

// membershipCursorCases span the k / budget / delivered boundaries the
// decoders must still accept, a lowercase position and a positional of
// the other instance.
func membershipCursorCases() []membershipCursorCase {
	return []membershipCursorCase{
		{"every field set", samplePosterConversationsCursor(), sampleConversationMembersCursor()},
		{"lowercase position, other instance's positional",
			&core.PosterConversationsCursor{PosterID: testkit.MembershipSeedOtherHubID, K: 25, MaxTotal: 100, Delivered: 50, After: testkit.MembershipSeedLowlandsRef},
			&core.ConversationMembersCursor{Conversation: testkit.MembershipSeedHarborRef, K: 25, MaxTotal: 100, Delivered: 50, After: testkit.MembershipSeedLowerID}},
		{"boundaries: k at MaxK, delivered at budget-1",
			&core.PosterConversationsCursor{PosterID: testkit.MembershipSeedHubID, K: core.MaxK, MaxTotal: core.MaxK + 1, Delivered: core.MaxK, After: testkit.MembershipSeedCommonsRef},
			&core.ConversationMembersCursor{Conversation: testkit.MembershipSeedCommonsRef, K: core.MaxK, MaxTotal: core.MaxK + 1, Delivered: core.MaxK, After: testkit.MembershipSeedHubID}},
		{"boundaries: k 1, budget at max int, delivered 0",
			&core.PosterConversationsCursor{PosterID: testkit.MembershipSeedBulkPosterID, K: 1, MaxTotal: math.MaxInt, Delivered: 0, After: testkit.MembershipSeedBulkConversationRef},
			&core.ConversationMembersCursor{Conversation: testkit.MembershipSeedBulkConversationRef, K: 1, MaxTotal: math.MaxInt, Delivered: 0, After: testkit.MembershipSeedBulkPosterID}},
	}
}

// cursorWireBody returns the JSON payload of tok (the bytes after the version
// byte).
func cursorWireBody(t *testing.T, tok string) []byte {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		t.Fatalf("base64 decode token: %v", err)
	}
	if len(raw) < 2 || raw[0] != 0x01 {
		t.Fatalf("token is not a v1 frame with a payload: %v", raw)
	}
	return raw[1:]
}

// cursorV1Token frames v as a v1 token exactly as the codec does, for hand-built
// payloads (another operation's tag, a missing tag).
func cursorV1Token(t *testing.T, v any) string {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal hand-built payload: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(append([]byte{0x01}, body...))
}

// TestCursorCodec_RoundTripFieldIdentity pins the "decode(encode)
// reproduces every field" AC — every field of the payload compared
// element-by-element, including the nanoseconds and the Delivered.
func TestCursorCodec_RoundTripFieldIdentity(t *testing.T) {
	in := samplePayload()
	tok, err := core.EncodeCursor(in)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	out, err := core.DecodeCursor(tok)
	if err != nil {
		t.Fatalf("DecodeCursor: %v", err)
	}

	if out.Delivered != in.Delivered {
		t.Errorf("Delivered: got %d want %d", out.Delivered, in.Delivered)
	}
	// RequestID: round-tripped verbatim alongside every
	// other field. Guard against an empty want so a fixture that stopped
	// populating the id can't make this assertion vacuously pass.
	if in.RequestID == "" {
		t.Fatalf("fixture RequestID empty; round-trip check would be vacuous")
	}
	if out.RequestID != in.RequestID {
		t.Errorf("RequestID: got %q want %q", out.RequestID, in.RequestID)
	}
	// time.Time equality: compare wall + monotonic-stripped instants
	// via .Equal() so JSON's timezone normalization doesn't false-fail.
	if !out.ReferenceTime.Equal(in.ReferenceTime) {
		t.Errorf("ReferenceTime: got %v want %v", out.ReferenceTime, in.ReferenceTime)
	}
	// Nanosecond precision: assert the nano field explicitly.
	if out.ReferenceTime.Nanosecond() != in.ReferenceTime.Nanosecond() {
		t.Errorf("ReferenceTime.Nanosecond: got %d want %d",
			out.ReferenceTime.Nanosecond(), in.ReferenceTime.Nanosecond())
	}
	if out.Position.SortKey != in.Position.SortKey {
		t.Errorf("Position.SortKey: got %v want %v", out.Position.SortKey, in.Position.SortKey)
	}
	if !out.Position.Timestamp.Equal(in.Position.Timestamp) {
		t.Errorf("Position.Timestamp: got %v want %v", out.Position.Timestamp, in.Position.Timestamp)
	}
	if out.Position.ItemID != in.Position.ItemID {
		t.Errorf("Position.ItemID: got %d want %d", out.Position.ItemID, in.Position.ItemID)
	}
	if out.Query.Mode != in.Query.Mode {
		t.Errorf("Query.Mode: got %q want %q", out.Query.Mode, in.Query.Mode)
	}
	if out.Query.Text != in.Query.Text {
		t.Errorf("Query.Text: got %q want %q", out.Query.Text, in.Query.Text)
	}
	if out.Query.K != in.Query.K {
		t.Errorf("Query.K: got %d want %d", out.Query.K, in.Query.K)
	}
	if out.Query.MaxTotal != in.Query.MaxTotal {
		t.Errorf("Query.MaxTotal: got %d want %d", out.Query.MaxTotal, in.Query.MaxTotal)
	}
	if out.Query.Filter.Source != in.Query.Filter.Source ||
		out.Query.Filter.Scope != in.Query.Filter.Scope ||
		out.Query.Filter.Author != in.Query.Filter.Author {
		t.Errorf("Query.Filter scalars mismatch:\ngot %+v\nwant %+v", out.Query.Filter, in.Query.Filter)
	}
	if !out.Query.Filter.After.Equal(in.Query.Filter.After) ||
		!out.Query.Filter.Before.Equal(in.Query.Filter.Before) {
		t.Errorf("Query.Filter times mismatch:\ngot after=%v before=%v\nwant after=%v before=%v",
			out.Query.Filter.After, out.Query.Filter.Before,
			in.Query.Filter.After, in.Query.Filter.Before)
	}
	if len(out.Query.Filter.Pairs) != len(in.Query.Filter.Pairs) {
		t.Fatalf("Query.Filter.Pairs len: got %d want %d",
			len(out.Query.Filter.Pairs), len(in.Query.Filter.Pairs))
	}
	for i := range in.Query.Filter.Pairs {
		if out.Query.Filter.Pairs[i] != in.Query.Filter.Pairs[i] {
			t.Errorf("Query.Filter.Pairs[%d]: got %+v want %+v",
				i, out.Query.Filter.Pairs[i], in.Query.Filter.Pairs[i])
		}
	}
}

// TestCursorCodec_PosterFilterRoundTrip pins the frozen poster set at the
// codec: a query cursor carrying a poster filter decodes with
// the filter value and the matched-poster list identical to the input —
// same entries in the same order, a null matched_name or current_name
// still null (not an empty string) — and its version byte is still 1:
// the set is an additive v1 field, never a version bump.
func TestCursorCodec_PosterFilterRoundTrip(t *testing.T) {
	var nullMatched, nullCurrent, multi bool
	for _, tc := range posterFilterPayloadCases() {
		for _, m := range tc.in.Query.MatchedPosters {
			nullMatched = nullMatched || m.MatchedName == nil
			nullCurrent = nullCurrent || m.CurrentName == nil
		}
		multi = multi || len(tc.in.Query.MatchedPosters) > 1
		t.Run(tc.name, func(t *testing.T) {
			tok, err := core.EncodeCursor(tc.in)
			if err != nil {
				t.Fatalf("EncodeCursor: %v", err)
			}
			raw, err := base64.RawURLEncoding.DecodeString(tok)
			if err != nil {
				t.Fatalf("base64 decode token: %v", err)
			}
			if raw[0] != 0x01 {
				t.Errorf("version byte %#02x, want 0x01: the poster set must extend v1, not bump it", raw[0])
			}
			out, err := core.DecodeCursor(tok)
			if err != nil {
				t.Fatalf("DecodeCursor: %v", err)
			}
			if !reflect.DeepEqual(out, tc.in) {
				t.Errorf("round trip drift:\ngot  %s\nwant %s", fmtCursorPayload(out), fmtCursorPayload(tc.in))
			}
		})
	}
	// Guard against a vacuous table: the nulls and the multi-poster set
	// must actually be exercised.
	if !nullMatched || !nullCurrent || !multi {
		t.Fatalf("cases miss a shape: null matched_name %v, null current_name %v, several posters %v",
			nullMatched, nullCurrent, multi)
	}
}

// TestCursorCodec_PosterListRoundTripFieldIdentity pins that a
// poster-list cursor carries its whole chain state through the codec:
// the bot filter (including false, which must not collapse into "no
// filter"), source, include_gone, k, max_total, the delivered count and
// the last delivered poster ID — at the boundary values too.
func TestCursorCodec_PosterListRoundTripFieldIdentity(t *testing.T) {
	for _, tc := range posterListCursorCases() {
		t.Run(tc.name, func(t *testing.T) {
			tok, err := core.EncodePosterListCursor(tc.in)
			if err != nil {
				t.Fatalf("EncodePosterListCursor: %v", err)
			}
			out, err := core.DecodePosterListCursor(tok)
			if err != nil {
				t.Fatalf("DecodePosterListCursor: %v", err)
			}
			if !reflect.DeepEqual(out, tc.in) {
				t.Errorf("round trip drift:\ngot  %s\nwant %s", fmtPosterListCursor(out), fmtPosterListCursor(tc.in))
			}
		})
	}
}

// fmtPosterListCursor renders p with the bot pointer dereferenced so a
// diff is readable.
func fmtPosterListCursor(p *core.PosterListCursor) string {
	b, _ := json.Marshal(p)
	return string(b)
}

// TestCursorCodec_PosterLookupRoundTripBitExact pins that a poster-lookup
// cursor carries its whole chain state through the codec — the raw query
// byte for byte (non-ASCII, unnormalized, decomposed), the exact flag, k,
// max_total, the delivered count and the (score, poster ID) position —
// and that the score survives bit-exactly: the number on the wire parses
// to the same float64 bits, and so does the decoded payload. A codec
// that rounds the score (fixed decimals, 15 significant digits, a
// float32 detour) moves at least one of these scores by an ulp, which
// would let a continuation repeat or skip a candidate at the boundary.
func TestCursorCodec_PosterLookupRoundTripBitExact(t *testing.T) {
	lossyAt15 := 0
	for _, tc := range posterLookupCursorCases() {
		if r, _ := strconv.ParseFloat(strconv.FormatFloat(tc.in.AfterScore, 'g', 15, 64), 64); r != tc.in.AfterScore {
			lossyAt15++
		}
		t.Run(tc.name, func(t *testing.T) {
			want := math.Float64bits(tc.in.AfterScore)
			tok, err := core.EncodePosterLookupCursor(tc.in)
			if err != nil {
				t.Fatalf("EncodePosterLookupCursor: %v", err)
			}
			var wire map[string]json.RawMessage
			if err := json.Unmarshal(cursorWireBody(t, tok), &wire); err != nil {
				t.Fatalf("unmarshal wire body: %v", err)
			}
			onWire, err := strconv.ParseFloat(string(wire["AfterScore"]), 64)
			if err != nil {
				t.Fatalf("wire AfterScore %s is not a number: %v", wire["AfterScore"], err)
			}
			if got := math.Float64bits(onWire); got != want {
				t.Errorf("wire AfterScore %s has bits %#016x, want %#016x", wire["AfterScore"], got, want)
			}
			out, err := core.DecodePosterLookupCursor(tok)
			if err != nil {
				t.Fatalf("DecodePosterLookupCursor: %v", err)
			}
			if got := math.Float64bits(out.AfterScore); got != want {
				t.Errorf("decoded AfterScore bits %#016x, want %#016x", got, want)
			}
			if !reflect.DeepEqual(out, tc.in) {
				t.Errorf("round trip drift:\ngot  %s\nwant %s", fmtPosterLookupCursor(out), fmtPosterLookupCursor(tc.in))
			}
		})
	}
	// Guard against a vacuous table: most scores must be ones a rounded
	// rendering would change.
	if lossyAt15 < 5 {
		t.Fatalf("only %d case scores change under 15-significant-digit rounding; the bit-exact check would be weak", lossyAt15)
	}
	// Guard the decomposed-query case: NFD must actually change the
	// fixture query, or the case could not catch an NFC-normalizing codec.
	if norm.NFD.String(testkit.NameLookupQueryAccent) == testkit.NameLookupQueryAccent {
		t.Fatalf("NFD form of the accent query equals the query; the decomposed case is vacuous")
	}
}

// TestCursorCodec_MembershipRoundTripFieldIdentity pins that each
// membership-read cursor carries its whole chain state through its own
// codec — the positional (poster ID or conversation reference), k,
// max_total, the delivered count and the last delivered key — at the
// boundary values too.
func TestCursorCodec_MembershipRoundTripFieldIdentity(t *testing.T) {
	for _, tc := range membershipCursorCases() {
		t.Run("poster conversations/"+tc.name, func(t *testing.T) {
			tok, err := core.EncodePosterConversationsCursor(tc.convs)
			if err != nil {
				t.Fatalf("EncodePosterConversationsCursor: %v", err)
			}
			out, err := core.DecodePosterConversationsCursor(tok)
			if err != nil {
				t.Fatalf("DecodePosterConversationsCursor: %v", err)
			}
			if !reflect.DeepEqual(out, tc.convs) {
				t.Errorf("round trip drift:\ngot  %+v\nwant %+v", *out, *tc.convs)
			}
		})
		t.Run("conversation members/"+tc.name, func(t *testing.T) {
			tok, err := core.EncodeConversationMembersCursor(tc.members)
			if err != nil {
				t.Fatalf("EncodeConversationMembersCursor: %v", err)
			}
			out, err := core.DecodeConversationMembersCursor(tok)
			if err != nil {
				t.Fatalf("DecodeConversationMembersCursor: %v", err)
			}
			if !reflect.DeepEqual(out, tc.members) {
				t.Errorf("round trip drift:\ngot  %+v\nwant %+v", *out, *tc.members)
			}
		})
	}
}

// Check the actual v1 JSON and signed-varint stream independently of the
// production decoder, so matching encoder/decoder mistakes cannot pass.
func TestCursorCodec_FetchRoundTripAndWire(t *testing.T) {
	packedKey, digestKey := fetchCursorByteKeys(t)
	for _, tc := range fetchCursorCases() {
		t.Run(tc.name, func(t *testing.T) {
			tok := fetchCursorToken(t, tc.in)
			out, err := core.DecodeFetchCursor(tok)
			if err != nil {
				t.Fatalf("DecodeFetchCursor: %v", err)
			}
			if !reflect.DeepEqual(out, tc.in) {
				t.Errorf("round trip drift:\ngot  %+v\nwant %+v", out, tc.in)
			}
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(cursorWireBody(t, tok), &obj); err != nil {
				t.Fatal(err)
			}
			var op string
			if err := json.Unmarshal(obj["Op"], &op); err != nil || op != "fetch" {
				t.Fatalf("operation = %q (%v), want fetch", op, err)
			}
			var position int
			if err := json.Unmarshal(obj["Position"], &position); err != nil || position != tc.in.Position {
				t.Errorf("wire Position = %d (%v), want %d", position, err, tc.in.Position)
			}
			// A JSON string containing bytes, never the logical integer array.
			var encoded string
			if err := json.Unmarshal(obj[packedKey], &encoded); err != nil {
				t.Fatalf("IDs are not one packed byte-string: %v", err)
			}
			remaining, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatalf("packed bytes: %v", err)
			}
			var previous int64
			for i, id := range tc.in.IDs {
				delta, n := binary.Varint(remaining)
				if n <= 0 || delta != id-previous {
					t.Fatalf("varint %d = %d (%d bytes), want delta %d", i, delta, n, id-previous)
				}
				remaining, previous = remaining[n:], id
			}
			if len(remaining) != 0 {
				t.Errorf("ID stream has %d trailing bytes", len(remaining))
			}
			if tc.in.Position == 0 {
				if _, ok := obj[digestKey]; ok {
					t.Error("Position zero must omit the digest")
				}
			} else {
				var digest []byte
				if err := json.Unmarshal(obj[digestKey], &digest); err != nil || !bytes.Equal(digest, tc.in.Digest) {
					t.Errorf("wire digest = %x (%v), want %x", digest, err, tc.in.Digest)
				}
			}
		})
	}
}

// C37a-h: mutate the wire, including malformed tails after valid IDs. These
// checks concern structural validity, not whether a cursor was ever issued.
func TestCursorCodec_FetchInvalidPayloadRejected(t *testing.T) {
	packedKey, digestKey := fetchCursorByteKeys(t)
	seed := cursorWireBody(t, fetchCursorToken(t, sampleFetchCursor()))
	deltas := func(values ...int64) []byte {
		var packed []byte
		for _, v := range values {
			packed = binary.AppendVarint(packed, v)
		}
		return packed
	}
	stream := func(packed []byte) func(map[string]any) {
		return func(w map[string]any) { w[packedKey] = packed }
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"no IDs", stream([]byte{})},
		{"missing IDs", func(w map[string]any) { delete(w, packedKey) }},
		{"1001 IDs", stream(bytes.Repeat([]byte{2}, 1001))}, // +1 signed varints
		{"first ID zero", stream(deltas(0))},
		{"first ID negative", stream(deltas(-1))},
		{"later ID zero", stream(deltas(1, -1))},
		{"later ID negative", stream(deltas(1, -2))},
		{"repeated adjacent ID", stream(deltas(1, 0))},
		{"repeated nonadjacent ID", stream(deltas(2, 3, -3))},
		{"truncated first varint", stream([]byte{0x80})},
		{"truncated tail after valid prefix", stream(append(deltas(1, 1), 0x80))},
		{"overlong tail after valid prefix", stream(append(deltas(1), bytes.Repeat([]byte{0x80}, 11)...))},
		{"signed-varint overflow", stream(append(deltas(1), append(bytes.Repeat([]byte{0xff}, 9), 0x02)...))},
		{"reconstruction arithmetic overflow", stream(deltas(math.MaxInt64, 1))},
		{"minimum signed delta reconstructs negative ID", stream(deltas(1, math.MinInt64))},
		{"negative Position", func(w map[string]any) { w["Position"] = -1 }},
		{"positive Position, absent digest", func(w map[string]any) { delete(w, digestKey) }},
		{"positive Position, empty digest", func(w map[string]any) { w[digestKey] = []byte{} }},
		{"positive Position, short digest", func(w map[string]any) { w[digestKey] = make([]byte, 31) }},
		{"positive Position, long digest", func(w map[string]any) { w[digestKey] = make([]byte, 33) }},
		{"zero Position, digest", func(w map[string]any) { w["Position"] = 0 }},
		{"zero Position, present empty digest", func(w map[string]any) {
			w["Position"], w[digestKey] = 0, []byte{}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wire map[string]any
			if err := json.Unmarshal(seed, &wire); err != nil {
				t.Fatal(err)
			}
			tc.mutate(wire)
			p, err := core.DecodeFetchCursor(cursorV1Token(t, wire))
			var payload any
			if p != nil {
				payload = p
			}
			cerr := assertCursorDecodeError(t, payload, err, core.CursorErrMalformed)
			if !strings.Contains(cerr.Error(), "invalid payload") {
				t.Errorf("wrong rejection reason: %v", cerr)
			}
			if errors.Is(err, core.ErrCursorOperation) {
				t.Errorf("invalid fetch payload reported as an operation mismatch: %v", err)
			}
		})
	}
}

// TestCursorCodec_URLSafeBase64Alphabet_NoPadding pins the wire-alphabet
// AC: the token uses ONLY the URL-safe base64 alphabet and NEVER carries
// `=` padding. A token that includes `+` / `/` (standard alphabet) or
// `=` (padded encoding) would break a caller that shoves the cursor
// into a URL path or query string.
func TestCursorCodec_URLSafeBase64Alphabet_NoPadding(t *testing.T) {
	queryTok, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	posterTok, err := core.EncodePosterListCursor(samplePosterListCursor())
	if err != nil {
		t.Fatalf("EncodePosterListCursor: %v", err)
	}
	lookupTok, err := core.EncodePosterLookupCursor(samplePosterLookupCursor())
	if err != nil {
		t.Fatalf("EncodePosterLookupCursor: %v", err)
	}
	convsTok, err := core.EncodePosterConversationsCursor(samplePosterConversationsCursor())
	if err != nil {
		t.Fatalf("EncodePosterConversationsCursor: %v", err)
	}
	membersTok, err := core.EncodeConversationMembersCursor(sampleConversationMembersCursor())
	if err != nil {
		t.Fatalf("EncodeConversationMembersCursor: %v", err)
	}
	for name, tok := range map[string]string{"query": queryTok, "poster list": posterTok, "poster lookup": lookupTok,
		"poster conversations": convsTok, "conversation members": membersTok,
		"fetch": fetchCursorToken(t, sampleFetchCursor())} {
		if strings.ContainsAny(tok, "=+/") {
			t.Errorf("%s token uses non-URL-safe / padded characters: %q", name, tok)
		}
		// Positive assertion: the token must actually decode under the
		// URL-safe unpadded alphabet.
		if _, err := base64.RawURLEncoding.DecodeString(tok); err != nil {
			t.Errorf("%s token failed RawURLEncoding decode: %v (%q)", name, err, tok)
		}
	}
}

// Fresh-process child protocol: the parent re-executes this test binary
// with the token and its operation in the environment; the child decodes
// it, re-encodes the decoded payload and prints both on one marked line.
const (
	cursorChildTokenEnv = "RECALL_CURSOR_CODEC_CHILD_TOKEN"
	cursorChildOpEnv    = "RECALL_CURSOR_CODEC_CHILD_OP"
	cursorChildMarker   = "CURSOR-CODEC-CHILD:"
)

// cursorChildResult is the child's report: the decoded payload as JSON,
// the token re-encoded from it and, for a poster-lookup token, the
// decoded score's float64 bits (an integer, so the report itself cannot
// round it).
type cursorChildResult struct {
	Decoded        json.RawMessage
	Reencoded      string
	AfterScoreBits uint64
	Err            string
}

// runCursorChild is the child body: decode with the named operation's
// entry point, re-encode, print the marked result.
func runCursorChild(token, op string) {
	var res cursorChildResult
	var decoded any
	var err error
	switch op {
	case "query":
		var p *core.CursorPayload
		if p, err = core.DecodeCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeCursor(p)
		}
	case "poster_list":
		var p *core.PosterListCursor
		if p, err = core.DecodePosterListCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodePosterListCursor(p)
		}
	case "poster_lookup":
		var p *core.PosterLookupCursor
		if p, err = core.DecodePosterLookupCursor(token); err == nil {
			decoded = p
			res.AfterScoreBits = math.Float64bits(p.AfterScore)
			res.Reencoded, err = core.EncodePosterLookupCursor(p)
		}
	case "poster_conversations":
		var p *core.PosterConversationsCursor
		if p, err = core.DecodePosterConversationsCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodePosterConversationsCursor(p)
		}
	case "conversation_members":
		var p *core.ConversationMembersCursor
		if p, err = core.DecodeConversationMembersCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeConversationMembersCursor(p)
		}
	case "fetch":
		var p *core.FetchCursor
		if p, err = core.DecodeFetchCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeFetchCursor(p)
		}
	case "topic_get":
		var p *core.TopicGetCursor
		if p, err = core.DecodeTopicGetCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeTopicGetCursor(p)
		}
	case "topic_list":
		var p *core.TopicListCursor
		if p, err = core.DecodeTopicListCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeTopicListCursor(p)
		}
	case "topic_owners":
		var p *core.TopicOwnersCursor
		if p, err = core.DecodeTopicOwnersCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeTopicOwnersCursor(p)
		}
	case "topic_search":
		var p *core.TopicSearchCursor
		if p, err = core.DecodeTopicSearchCursor(token); err == nil {
			decoded = p
			res.Reencoded, err = core.EncodeTopicSearchCursor(p)
		}
	default:
		err = errors.New("unknown child op " + op)
	}
	if err != nil {
		res.Err = err.Error()
	} else if res.Decoded, err = json.Marshal(decoded); err != nil {
		res.Err = err.Error()
	}
	line, _ := json.Marshal(res)
	os.Stdout.Write(append([]byte(cursorChildMarker), append(line, '\n')...))
}

// TestCursorCodec_FreshProcessDecode pins restart survival: a token
// minted here decodes in a FRESH process of the test binary (no shared
// state, no init-time hooks, nothing cached in this process) to the
// same fields, and the child's re-encoding is byte-identical to the
// parent's token. Covered for every operation; the query cases include
// every frozen poster set of the poster-filter table, the poster-list
// cases span every filter shape, and the poster-lookup cases every score
// the round-trip table carries, compared bit-exactly.
func TestCursorCodec_FreshProcessDecode(t *testing.T) {
	if tok := os.Getenv(cursorChildTokenEnv); tok != "" {
		runCursorChild(tok, os.Getenv(cursorChildOpEnv))
		return
	}

	type freshCase struct {
		name, op, token string
		// check compares the child's report with the input.
		check func(t *testing.T, res cursorChildResult)
	}
	queryIn := samplePayload()
	queryTok, err := core.EncodeCursor(queryIn)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	cases := []freshCase{{
		name: "query", op: "query", token: queryTok,
		check: func(t *testing.T, res cursorChildResult) {
			var got core.CursorPayload
			if err := json.Unmarshal(res.Decoded, &got); err != nil {
				t.Fatalf("unmarshal child payload: %v", err)
			}
			if got.Delivered != queryIn.Delivered || got.RequestID != queryIn.RequestID ||
				!got.ReferenceTime.Equal(queryIn.ReferenceTime) ||
				got.ReferenceTime.Nanosecond() != queryIn.ReferenceTime.Nanosecond() ||
				got.Position.ItemID != queryIn.Position.ItemID ||
				got.Query.Text != queryIn.Query.Text {
				t.Errorf("fresh-process decode drift:\ngot  %+v\nwant %+v", got, *queryIn)
			}
		},
	}}
	for _, fc := range posterFilterPayloadCases() {
		in := fc.in
		tok, err := core.EncodeCursor(in)
		if err != nil {
			t.Fatalf("EncodeCursor(%s): %v", fc.name, err)
		}
		cases = append(cases, freshCase{
			name: "query with poster filter/" + fc.name, op: "query", token: tok,
			check: func(t *testing.T, res cursorChildResult) {
				var got core.CursorPayload
				if err := json.Unmarshal(res.Decoded, &got); err != nil {
					t.Fatalf("unmarshal child payload: %v", err)
				}
				if !reflect.DeepEqual(&got, in) {
					t.Errorf("fresh-process decode drift:\ngot  %s\nwant %s", fmtCursorPayload(&got), fmtCursorPayload(in))
				}
			},
		})
	}
	for _, pc := range posterListCursorCases() {
		in := pc.in
		tok, err := core.EncodePosterListCursor(in)
		if err != nil {
			t.Fatalf("EncodePosterListCursor(%s): %v", pc.name, err)
		}
		cases = append(cases, freshCase{
			name: "poster list/" + pc.name, op: "poster_list", token: tok,
			check: func(t *testing.T, res cursorChildResult) {
				var got core.PosterListCursor
				if err := json.Unmarshal(res.Decoded, &got); err != nil {
					t.Fatalf("unmarshal child payload: %v", err)
				}
				if !reflect.DeepEqual(&got, in) {
					t.Errorf("fresh-process decode drift:\ngot  %s\nwant %s",
						fmtPosterListCursor(&got), fmtPosterListCursor(in))
				}
			},
		})
	}
	for _, lc := range posterLookupCursorCases() {
		in := lc.in
		tok, err := core.EncodePosterLookupCursor(in)
		if err != nil {
			t.Fatalf("EncodePosterLookupCursor(%s): %v", lc.name, err)
		}
		cases = append(cases, freshCase{
			name: "poster lookup/" + lc.name, op: "poster_lookup", token: tok,
			check: func(t *testing.T, res cursorChildResult) {
				if want := math.Float64bits(in.AfterScore); res.AfterScoreBits != want {
					t.Errorf("fresh-process AfterScore bits %#016x, want %#016x", res.AfterScoreBits, want)
				}
				var got core.PosterLookupCursor
				if err := json.Unmarshal(res.Decoded, &got); err != nil {
					t.Fatalf("unmarshal child payload: %v", err)
				}
				if !reflect.DeepEqual(&got, in) {
					t.Errorf("fresh-process decode drift:\ngot  %s\nwant %s",
						fmtPosterLookupCursor(&got), fmtPosterLookupCursor(in))
				}
			},
		})
	}

	for _, mc := range membershipCursorCases() {
		convs, members := mc.convs, mc.members
		convsTok, err := core.EncodePosterConversationsCursor(convs)
		if err != nil {
			t.Fatalf("EncodePosterConversationsCursor(%s): %v", mc.name, err)
		}
		membersTok, err := core.EncodeConversationMembersCursor(members)
		if err != nil {
			t.Fatalf("EncodeConversationMembersCursor(%s): %v", mc.name, err)
		}
		cases = append(cases,
			freshCase{
				name: "poster conversations/" + mc.name, op: "poster_conversations", token: convsTok,
				check: func(t *testing.T, res cursorChildResult) {
					var got core.PosterConversationsCursor
					if err := json.Unmarshal(res.Decoded, &got); err != nil {
						t.Fatalf("unmarshal child payload: %v", err)
					}
					if !reflect.DeepEqual(&got, convs) {
						t.Errorf("fresh-process decode drift:\ngot  %+v\nwant %+v", got, *convs)
					}
				},
			},
			freshCase{
				name: "conversation members/" + mc.name, op: "conversation_members", token: membersTok,
				check: func(t *testing.T, res cursorChildResult) {
					var got core.ConversationMembersCursor
					if err := json.Unmarshal(res.Decoded, &got); err != nil {
						t.Fatalf("unmarshal child payload: %v", err)
					}
					if !reflect.DeepEqual(&got, members) {
						t.Errorf("fresh-process decode drift:\ngot  %+v\nwant %+v", got, *members)
					}
				},
			},
		)
	}

	for _, fc := range fetchCursorCases() {
		in := fc.in
		cases = append(cases, freshCase{
			name: "fetch/" + fc.name, op: "fetch", token: fetchCursorToken(t, in),
			check: func(t *testing.T, res cursorChildResult) {
				var got core.FetchCursor
				if err := json.Unmarshal(res.Decoded, &got); err != nil {
					t.Fatalf("unmarshal child payload: %v", err)
				}
				if !reflect.DeepEqual(&got, in) {
					t.Errorf("fresh-process decode drift:\ngot  %+v\nwant %+v", got, *in)
				}
			},
		})
	}
	for _, tc := range topicCursorGetCases() {
		in := tc.in
		tok, err := core.EncodeTopicGetCursor(in)
		if err != nil {
			t.Fatalf("EncodeTopicGetCursor(%s): %v", tc.name, err)
		}
		cases = append(cases, freshCase{name: "topic get/" + tc.name, op: "topic_get", token: tok,
			check: func(t *testing.T, res cursorChildResult) { topicCursorAssertFresh(t, res, in) }})
	}
	for _, tc := range topicCursorListCases() {
		in := tc.in
		tok, err := core.EncodeTopicListCursor(in)
		if err != nil {
			t.Fatalf("EncodeTopicListCursor(%s): %v", tc.name, err)
		}
		cases = append(cases, freshCase{name: "topic list/" + tc.name, op: "topic_list", token: tok,
			check: func(t *testing.T, res cursorChildResult) { topicCursorAssertFresh(t, res, in) }})
	}
	for _, tc := range topicCursorOwnersCases() {
		in := tc.in
		tok, err := core.EncodeTopicOwnersCursor(in)
		if err != nil {
			t.Fatalf("EncodeTopicOwnersCursor(%s): %v", tc.name, err)
		}
		cases = append(cases, freshCase{name: "topic owners/" + tc.name, op: "topic_owners", token: tok,
			check: func(t *testing.T, res cursorChildResult) { topicCursorAssertFresh(t, res, in) }})
	}
	for _, tc := range topicCursorSearchCases() {
		in := tc.in
		tok, err := core.EncodeTopicSearchCursor(in)
		if err != nil {
			t.Fatalf("EncodeTopicSearchCursor(%s): %v", tc.name, err)
		}
		cases = append(cases, freshCase{name: "topic search/" + tc.name, op: "topic_search", token: tok,
			check: func(t *testing.T, res cursorChildResult) { topicCursorAssertFresh(t, res, in) }})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0],
				"-test.run=^TestCursorCodec_FreshProcessDecode$", "-test.count=1")
			cmd.Env = append(os.Environ(),
				cursorChildTokenEnv+"="+tc.token,
				cursorChildOpEnv+"="+tc.op,
				"TMPDIR="+t.TempDir(),
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child process failed: %v\n%s", err, out)
			}
			var res cursorChildResult
			found := false
			for _, line := range bytes.Split(out, []byte("\n")) {
				if rest, ok := bytes.CutPrefix(line, []byte(cursorChildMarker)); ok {
					if err := json.Unmarshal(rest, &res); err != nil {
						t.Fatalf("parse child result %q: %v", rest, err)
					}
					found = true
				}
			}
			if !found {
				t.Fatalf("child printed no result line:\n%s", out)
			}
			if res.Err != "" {
				t.Fatalf("child decode failed: %s", res.Err)
			}
			if res.Reencoded != tc.token {
				t.Errorf("child re-encoding not byte-identical:\ngot  %s\nwant %s", res.Reencoded, tc.token)
			}
			tc.check(t, res)
		})
	}
}

// TestCursorCodec_NilPayloadEncodeErrs pins that both encoders reject a
// nil pointer with a plain error (not a *CursorError — the CursorError
// class is decode-side) and do not panic.
func TestCursorCodec_NilPayloadEncodeErrs(t *testing.T) {
	encoders := map[string]func() (string, error){
		"query":         func() (string, error) { return core.EncodeCursor(nil) },
		"poster list":   func() (string, error) { return core.EncodePosterListCursor(nil) },
		"poster lookup": func() (string, error) { return core.EncodePosterLookupCursor(nil) },
		"poster conversations": func() (string, error) {
			return core.EncodePosterConversationsCursor(nil)
		},
		"conversation members": func() (string, error) {
			return core.EncodeConversationMembersCursor(nil)
		},
		"topic get":    func() (string, error) { return core.EncodeTopicGetCursor(nil) },
		"fetch":        func() (string, error) { return core.EncodeFetchCursor(nil) },
		"topic list":   func() (string, error) { return core.EncodeTopicListCursor(nil) },
		"topic owners": func() (string, error) { return core.EncodeTopicOwnersCursor(nil) },
		"topic search": func() (string, error) { return core.EncodeTopicSearchCursor(nil) },
	}
	for name, enc := range encoders {
		t.Run(name, func(t *testing.T) {
			// Recover ensures a panic surfaces as a test failure rather
			// than crashing the runner.
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("encode(nil) panicked: %v", r)
				}
			}()
			tok, err := enc()
			if err == nil {
				t.Fatalf("encode(nil): want error, got token %q", tok)
			}
			var cerr *core.CursorError
			if errors.As(err, &cerr) {
				t.Errorf("encode(nil) returned a decode-side *CursorError: %v", err)
			}
		})
	}
}

// cursorDecoder is one operation's decode entry point, with the payload
// erased so the failure-mode tables can drive both.
type cursorDecoder struct {
	op     string
	decode func(string) (any, error)
}

// cursorDecoders are the decode entry points of every cursor-bearing
// operation. A nil payload is reported as untyped nil so a test can
// assert "no payload alongside the error".
func cursorDecoders() []cursorDecoder {
	return []cursorDecoder{
		{"query", func(tok string) (any, error) {
			p, err := core.DecodeCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"poster_list", func(tok string) (any, error) {
			p, err := core.DecodePosterListCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"poster_lookup", func(tok string) (any, error) {
			p, err := core.DecodePosterLookupCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"poster_conversations", func(tok string) (any, error) {
			p, err := core.DecodePosterConversationsCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"conversation_members", func(tok string) (any, error) {
			p, err := core.DecodeConversationMembersCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"fetch", func(tok string) (any, error) {
			p, err := core.DecodeFetchCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"topic_get", func(tok string) (any, error) {
			p, err := core.DecodeTopicGetCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"topic_list", func(tok string) (any, error) {
			p, err := core.DecodeTopicListCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"topic_owners", func(tok string) (any, error) {
			p, err := core.DecodeTopicOwnersCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
		{"topic_search", func(tok string) (any, error) {
			p, err := core.DecodeTopicSearchCursor(tok)
			if p == nil {
				return nil, err
			}
			return p, err
		}},
	}
}

// assertCursorDecodeError checks the shared shape of every decode-side
// failure: no payload, a *CursorError of the wanted kind, the
// CursorMsgPrefix the surfaces rely on, the re-issue guidance,
// errors.Is(ErrCursor). It returns the *CursorError for
// case-specific checks.
func assertCursorDecodeError(t *testing.T, p any, err error, kind core.CursorErrorKind) *core.CursorError {
	t.Helper()
	if err == nil {
		t.Fatalf("want error, got payload %+v", p)
	}
	if p != nil {
		t.Errorf("payload returned alongside error: %+v", p)
	}
	var cerr *core.CursorError
	if !errors.As(err, &cerr) {
		t.Fatalf("error not a *CursorError: %v (%T)", err, err)
	}
	if cerr.Kind != kind {
		t.Errorf("Kind: got %d want %d (%v)", cerr.Kind, kind, err)
	}
	if !strings.HasPrefix(cerr.Error(), core.CursorMsgPrefix) {
		t.Errorf("error message missing %q prefix: %q", core.CursorMsgPrefix, cerr.Error())
	}
	if !strings.Contains(cerr.Error(), cursorReIssueGuidance) {
		t.Errorf("error message missing re-issue guidance: %q", cerr.Error())
	}
	if !errors.Is(err, core.ErrCursor) {
		t.Errorf("errors.Is(err, ErrCursor) = false; want true")
	}
	return cerr
}

// decodeErrCase enumerates the decode-side failure modes the AC pins.
type decodeErrCase struct {
	name       string
	token      string
	kind       core.CursorErrorKind
	gotVersion byte // populated only when kind == CursorErrVersion
}

// TestCursorCodec_DecodeFailureModes pins every documented decode
// failure mode, at EVERY decode entry point (query, poster list, poster
// lookup, poster conversations, conversation members):
// empty, malformed base64, 0-length payload after the version byte
// (empty input decoded successfully — impossible under rawURL because
// that would need at least 1 byte for the version itself), missing-
// version-byte (input decodes to 0 bytes), version-mismatched (0 or 2),
// bit-flipped payload, random bytes.
//
// Every error case asserts:
//   - errors.As(err, **CursorError) captures a *CursorError;
//   - Kind matches the enumerated failure class;
//   - Error() carries the re-issue guidance;
//   - errors.Is(err, ErrCursor) is true;
//   - the codec does NOT panic (recover shield).
func TestCursorCodec_DecodeFailureModes(t *testing.T) {
	// Build a valid token so we can flip bits for the "bit-flipped
	// payload" and "truncated" cases without recomputing the base64.
	good, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatalf("seed encode: %v", err)
	}

	// Version-mismatched tokens: prepend byte 0x00 or 0x02 before the
	// payload bytes, then re-encode.
	mismatchedVersion := func(ver byte) string {
		body := []byte(`{"Delivered":0}`) // any parseable JSON works
		raw := append([]byte{ver}, body...)
		return base64.RawURLEncoding.EncodeToString(raw)
	}

	// Truncated: a single byte (the version alone), so the payload
	// slice is empty after the version byte → CursorErrMalformed.
	truncOneByte := base64.RawURLEncoding.EncodeToString([]byte{0x01})

	// Random bytes: cryptographic random pool guarantees the leading
	// byte is v1 only 1/256 of runs — we craft a longer random blob
	// with a v1 version and unparseable JSON payload to pin the JSON
	// unmarshal branch specifically.
	unparseablePayload := func() string {
		garbage := make([]byte, 32)
		_, _ = rand.Read(garbage)
		raw := append([]byte{0x01}, garbage...)
		return base64.RawURLEncoding.EncodeToString(raw)
	}()

	// Bit-flip the last character of the base64 encoding of a valid
	// token. rawURLEncoding is base64, so mutating a single character
	// in a valid string usually yields either a decode error or a
	// changed payload that fails JSON parse.
	bitFlipped := func() string {
		b := []byte(good)
		// Flip the LAST base64 character to something different in
		// the alphabet so the string still base64-decodes but yields
		// altered bytes. rawURLEncoding uses [A-Za-z0-9_-]; swap the
		// last char to 'A' unless it already is.
		if b[len(b)-1] == 'A' {
			b[len(b)-1] = 'B'
		} else {
			b[len(b)-1] = 'A'
		}
		return string(b)
	}()

	cases := []decodeErrCase{
		{"empty string", "", core.CursorErrEmpty, 0},
		{"malformed base64", "not*valid*base64!", core.CursorErrMalformed, 0},
		{"truncated to 1 byte (empty payload after version)", truncOneByte, core.CursorErrMalformed, 0},
		{"version-mismatched v0", mismatchedVersion(0x00), core.CursorErrVersion, 0x00},
		{"version-mismatched v2", mismatchedVersion(0x02), core.CursorErrVersion, 0x02},
		{"random-bytes payload (v1 header, garbage body)", unparseablePayload, core.CursorErrMalformed, 0},
		{"bit-flipped valid token", bitFlipped, core.CursorErrMalformed, 0},
	}
	// missing-version-byte is the "raw is empty after decode" case.
	// base64.RawURLEncoding.EncodeToString([]byte{}) == "" — which
	// hits CursorErrEmpty, not CursorErrMalformed. Represent this
	// separately by decoding a base64 that yields zero bytes: the empty
	// string. That's the same as "empty string" case above, so this
	// class is covered.

	for _, dec := range cursorDecoders() {
		for _, tc := range cases {
			t.Run(dec.op+"/"+tc.name, func(t *testing.T) {
				// Panic-shield: any panic below is a bug.
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("decode(%q) panicked: %v", tc.token, r)
					}
				}()
				p, err := dec.decode(tc.token)
				cerr := assertCursorDecodeError(t, p, err, tc.kind)
				if tc.kind == core.CursorErrVersion && cerr.GotVersion != tc.gotVersion {
					t.Errorf("GotVersion: got %d want %d", cerr.GotVersion, tc.gotVersion)
				}
				if errors.Is(err, core.ErrCursorOperation) {
					t.Errorf("a %s failure must not read as an operation mismatch: %v", tc.name, err)
				}
			})
		}
	}
}

// TestCursorCodec_CrossOperationRejected pins operation binding at the
// codec: a decode entry point accepts only its own operation's
// tokens. A poster-list or poster-lookup token at the query entry point,
// a query token (today's or a 237ea59 one) at either poster entry point,
// a poster-list token at the poster-lookup entry point and the reverse,
// a tag no operation owns at any of them, another poster operation's tag
// on a payload shaped like the decoder's own, and an untagged payload of
// either poster shape at its own entry point all fail as a
// CursorErrMalformed *CursorError wrapping ErrCursorOperation, with the
// same re-issue message whichever operation decoded it. The two
// membership reads are crossed the same way: each one's token at every
// other entry point and every other operation's token at each one's, a
// 237ea59 query token and an untagged payload of its own shape at each,
// and each one's tag on the other's payload shape.
func TestCursorCodec_CrossOperationRejected(t *testing.T) {
	posterTok, err := core.EncodePosterListCursor(samplePosterListCursor())
	if err != nil {
		t.Fatalf("EncodePosterListCursor: %v", err)
	}
	lookupTok, err := core.EncodePosterLookupCursor(samplePosterLookupCursor())
	if err != nil {
		t.Fatalf("EncodePosterLookupCursor: %v", err)
	}
	queryTok, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	// A tag no operation owns, on an otherwise valid payload of each
	// shape: a future operation's cursor. The poster shapes also carry
	// each other's tag, so only the tag — not the payload's shape —
	// decides.
	type taggedQuery struct {
		Op string
		core.CursorPayload
	}
	type taggedPosterList struct {
		Op string
		core.PosterListCursor
	}
	type taggedPosterLookup struct {
		Op string
		core.PosterLookupCursor
	}
	type taggedPosterConversations struct {
		Op string
		core.PosterConversationsCursor
	}
	type taggedConversationMembers struct {
		Op string
		core.ConversationMembersCursor
	}
	const unownedOp = "future_operation"
	futureOnQuery := cursorV1Token(t, taggedQuery{Op: unownedOp, CursorPayload: *samplePayload()})
	futureOnPoster := cursorV1Token(t, taggedPosterList{Op: unownedOp, PosterListCursor: *samplePosterListCursor()})
	futureOnLookup := cursorV1Token(t, taggedPosterLookup{Op: unownedOp, PosterLookupCursor: *samplePosterLookupCursor()})
	listTagOnLookup := cursorV1Token(t, taggedPosterLookup{Op: string(core.CursorOpPosterList), PosterLookupCursor: *samplePosterLookupCursor()})
	lookupTagOnList := cursorV1Token(t, taggedPosterList{Op: string(core.CursorOpPosterLookup), PosterListCursor: *samplePosterListCursor()})
	// Poster payloads with no tag: valid in every field, so only the
	// missing tag can reject them.
	untaggedPoster := cursorV1Token(t, samplePosterListCursor())
	untaggedLookup := cursorV1Token(t, samplePosterLookupCursor())

	convsTok, err := core.EncodePosterConversationsCursor(samplePosterConversationsCursor())
	if err != nil {
		t.Fatalf("EncodePosterConversationsCursor: %v", err)
	}
	membersTok, err := core.EncodeConversationMembersCursor(sampleConversationMembersCursor())
	if err != nil {
		t.Fatalf("EncodeConversationMembersCursor: %v", err)
	}
	futureOnConvs := cursorV1Token(t, taggedPosterConversations{Op: unownedOp, PosterConversationsCursor: *samplePosterConversationsCursor()})
	futureOnMembers := cursorV1Token(t, taggedConversationMembers{Op: unownedOp, ConversationMembersCursor: *sampleConversationMembersCursor()})
	membersTagOnConvs := cursorV1Token(t, taggedPosterConversations{Op: string(core.CursorOpConversationMembers), PosterConversationsCursor: *samplePosterConversationsCursor()})
	convsTagOnMembers := cursorV1Token(t, taggedConversationMembers{Op: string(core.CursorOpPosterConversations), ConversationMembersCursor: *sampleConversationMembersCursor()})
	untaggedConvs := cursorV1Token(t, samplePosterConversationsCursor())
	untaggedMembers := cursorV1Token(t, sampleConversationMembersCursor())

	cases := []struct{ name, decode, token string }{
		{"poster-list token at query decode", "query", posterTok},
		{"query token at poster-list decode", "poster_list", queryTok},
		{"237ea59 query token at poster-list decode", "poster_list", golden237ea59Cursors()[0].token},
		{"unowned tag on a query payload at query decode", "query", futureOnQuery},
		{"unowned tag on a poster-list payload at poster-list decode", "poster_list", futureOnPoster},
		{"untagged poster-list payload at poster-list decode", "poster_list", untaggedPoster},
		{"poster-lookup token at query decode", "query", lookupTok},
		{"poster-lookup token at poster-list decode", "poster_list", lookupTok},
		{"query token at poster-lookup decode", "poster_lookup", queryTok},
		{"237ea59 query token at poster-lookup decode", "poster_lookup", golden237ea59Cursors()[0].token},
		{"poster-list token at poster-lookup decode", "poster_lookup", posterTok},
		{"unowned tag on a poster-lookup payload at poster-lookup decode", "poster_lookup", futureOnLookup},
		{"poster-list tag on a poster-lookup payload at poster-lookup decode", "poster_lookup", listTagOnLookup},
		{"poster-lookup tag on a poster-list payload at poster-list decode", "poster_list", lookupTagOnList},
		{"untagged poster-lookup payload at poster-lookup decode", "poster_lookup", untaggedLookup},
	}
	// The membership reads, each against every other operation in both
	// directions.
	foreign := map[string]string{"query": queryTok, "poster_list": posterTok, "poster_lookup": lookupTok,
		"poster_conversations": convsTok, "conversation_members": membersTok}
	for _, own := range []string{"poster_conversations", "conversation_members"} {
		for _, other := range []string{"query", "poster_list", "poster_lookup", "poster_conversations", "conversation_members"} {
			if other == own {
				continue
			}
			cases = append(cases,
				struct{ name, decode, token string }{own + " token at " + other + " decode", other, foreign[own]},
			)
			if other == "query" || other == "poster_list" || other == "poster_lookup" {
				cases = append(cases,
					struct{ name, decode, token string }{other + " token at " + own + " decode", own, foreign[other]},
				)
			}
		}
	}
	cases = append(cases, []struct{ name, decode, token string }{
		{"237ea59 query token at poster-conversations decode", "poster_conversations", golden237ea59Cursors()[0].token},
		{"237ea59 query token at conversation-members decode", "conversation_members", golden237ea59Cursors()[0].token},
		{"unowned tag on a poster-conversations payload at poster-conversations decode", "poster_conversations", futureOnConvs},
		{"unowned tag on a conversation-members payload at conversation-members decode", "conversation_members", futureOnMembers},
		{"conversation-members tag on a poster-conversations payload at poster-conversations decode", "poster_conversations", membersTagOnConvs},
		{"poster-conversations tag on a conversation-members payload at conversation-members decode", "conversation_members", convsTagOnMembers},
		{"untagged poster-conversations payload at poster-conversations decode", "poster_conversations", untaggedConvs},
		{"untagged conversation-members payload at conversation-members decode", "conversation_members", untaggedMembers},
	}...)
	// The Topic cursors: each one's token at every other entry point, and
	// every other cursor's token (and an untagged and an unowned-tag
	// payload of its own shape) at each one's.
	topicToks := topicCursorSampleTokens(t)
	for own, tok := range topicToks {
		foreign[own] = tok
	}
	for _, own := range topicCursorOps {
		cases = append(cases,
			struct{ name, decode, token string }{"untagged " + own + " payload at " + own + " decode", own, topicToks[own+"_untagged"]},
			struct{ name, decode, token string }{"unowned tag on a " + own + " payload at " + own + " decode", own, topicToks[own+"_unowned"]},
		)
		for _, other := range append([]string{"query", "poster_list", "poster_lookup", "poster_conversations", "conversation_members"}, topicCursorOps...) {
			if other == own {
				continue
			}
			cases = append(cases,
				struct{ name, decode, token string }{own + " token at " + other + " decode", other, foreign[own]},
				struct{ name, decode, token string }{other + " token at " + own + " decode", own, foreign[other]},
			)
		}
		cases = append(cases, struct{ name, decode, token string }{"237ea59 query token at " + own + " decode", own, golden237ea59Cursors()[0].token})
	}
	// Fetch crosses every existing decoder in both directions. Reuse this
	// table's shared cause/text checks, including untagged and future tags.
	fetchTok := fetchCursorToken(t, sampleFetchCursor())
	for _, other := range cursorDecoders() {
		if other.op == "fetch" {
			continue
		}
		cases = append(cases,
			struct{ name, decode, token string }{"fetch token at " + other.op + " decode", other.op, fetchTok},
			struct{ name, decode, token string }{other.op + " token at fetch decode", "fetch", foreign[other.op]},
		)
	}
	var fetchWire map[string]json.RawMessage
	if err := json.Unmarshal(cursorWireBody(t, fetchTok), &fetchWire); err != nil {
		t.Fatal(err)
	}
	delete(fetchWire, "Op")
	cases = append(cases,
		struct{ name, decode, token string }{"untagged fetch payload at fetch decode", "fetch", cursorV1Token(t, fetchWire)},
		struct{ name, decode, token string }{"237ea59 query token at fetch decode", "fetch", golden237ea59Cursors()[0].token},
	)
	fetchWire["Op"], err = json.Marshal(unownedOp)
	if err != nil {
		t.Fatal(err)
	}
	cases = append(cases, struct{ name, decode, token string }{
		"unowned tag on fetch payload at fetch decode", "fetch", cursorV1Token(t, fetchWire),
	})
	decoders := map[string]func(string) (any, error){}
	for _, d := range cursorDecoders() {
		decoders[d.op] = d.decode
	}
	var msgs []string
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := decoders[tc.decode](tc.token)
			cerr := assertCursorDecodeError(t, p, err, core.CursorErrMalformed)
			if !errors.Is(err, core.ErrCursorOperation) {
				t.Errorf("errors.Is(err, ErrCursorOperation) = false; want true (%v)", err)
			}
			if !strings.Contains(cerr.Error(), "different operation") {
				t.Errorf("error message does not name the operation mismatch: %q", cerr.Error())
			}
			msgs = append(msgs, cerr.Error())
		})
	}
	// No per-operation wording: the binding failure reads the same at
	// every entry point and for every foreign token.
	if len(msgs) != len(cases) {
		t.Fatalf("collected %d binding messages for %d cases", len(msgs), len(cases))
	}
	for _, m := range msgs[1:] {
		if m != msgs[0] {
			t.Errorf("binding failures differ by operation:\n%q\n%q", msgs[0], m)
		}
	}
}

// TestCursorCodec_InvalidPayloadRejected pins that the poster-list,
// poster-lookup and membership-read entry points reject a correctly
// tagged payload that no page of their operation could have issued — k
// outside 1..MaxK, a budget below 1, a delivered count outside
// 0..budget-1, an empty position, for the lookup an empty query or a
// position score outside (0, 1], and for the membership reads a missing
// or malformed positional or position — as a malformed cursor with the
// re-issue guidance (not as an operation mismatch). The accepted
// boundaries are in the round-trip tables.
func TestCursorCodec_InvalidPayloadRejected(t *testing.T) {
	list := func(mutate func(p *core.PosterListCursor)) func(t *testing.T) string {
		return func(t *testing.T) string {
			p := samplePosterListCursor()
			mutate(p)
			tok, err := core.EncodePosterListCursor(p)
			if err != nil {
				t.Fatalf("EncodePosterListCursor: %v", err)
			}
			return tok
		}
	}
	lookup := func(mutate func(p *core.PosterLookupCursor)) func(t *testing.T) string {
		return func(t *testing.T) string {
			p := samplePosterLookupCursor()
			mutate(p)
			tok, err := core.EncodePosterLookupCursor(p)
			if err != nil {
				t.Fatalf("EncodePosterLookupCursor: %v", err)
			}
			return tok
		}
	}
	convs := func(mutate func(p *core.PosterConversationsCursor)) func(t *testing.T) string {
		return func(t *testing.T) string {
			p := samplePosterConversationsCursor()
			mutate(p)
			tok, err := core.EncodePosterConversationsCursor(p)
			if err != nil {
				t.Fatalf("EncodePosterConversationsCursor: %v", err)
			}
			return tok
		}
	}
	members := func(mutate func(p *core.ConversationMembersCursor)) func(t *testing.T) string {
		return func(t *testing.T) string {
			p := sampleConversationMembersCursor()
			mutate(p)
			tok, err := core.EncodeConversationMembersCursor(p)
			if err != nil {
				t.Fatalf("EncodeConversationMembersCursor: %v", err)
			}
			return tok
		}
	}
	// A malformed identifier: a bare native ID, with no instance.
	malformed := testkit.MembershipSeedMalformedIDs[1].Value
	cases := []struct {
		name   string
		decode string // "poster_list", "poster_lookup", "poster_conversations" or "conversation_members"
		token  func(t *testing.T) string
	}{
		{"k 0", "poster_list", list(func(p *core.PosterListCursor) { p.K = 0 })},
		{"k above MaxK", "poster_list", list(func(p *core.PosterListCursor) { p.K = core.MaxK + 1 })},
		{"budget 0", "poster_list", list(func(p *core.PosterListCursor) { p.MaxTotal = 0; p.Delivered = 0 })},
		{"delivered negative", "poster_list", list(func(p *core.PosterListCursor) { p.Delivered = -1 })},
		{"delivered equals budget", "poster_list", list(func(p *core.PosterListCursor) { p.Delivered = p.MaxTotal })},
		{"empty position", "poster_list", list(func(p *core.PosterListCursor) { p.After = "" })},

		{"k 0", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.K = 0 })},
		{"k above MaxK", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.K = core.MaxK + 1 })},
		{"budget 0", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.MaxTotal = 0; p.Delivered = 0 })},
		{"delivered negative", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.Delivered = -1 })},
		{"delivered equals budget", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.Delivered = p.MaxTotal })},
		{"empty query", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.Query = "" })},
		{"empty position ID", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.AfterID = "" })},
		{"score 0", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.AfterScore = 0 })},
		{"score negative zero", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.AfterScore = math.Copysign(0, -1) })},
		{"score negative", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.AfterScore = -p.AfterScore })},
		{"score one ulp above 1", "poster_lookup", lookup(func(p *core.PosterLookupCursor) { p.AfterScore = math.Nextafter(1, 2) })},

		{"k 0", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.K = 0 })},
		{"k above MaxK", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.K = core.MaxK + 1 })},
		{"budget 0", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.MaxTotal = 0; p.Delivered = 0 })},
		{"delivered negative", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.Delivered = -1 })},
		{"delivered equals budget", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.Delivered = p.MaxTotal })},
		{"empty poster ID", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.PosterID = "" })},
		{"malformed poster ID", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.PosterID = malformed })},
		{"empty position", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.After = "" })},
		{"malformed position", "poster_conversations", convs(func(p *core.PosterConversationsCursor) { p.After = malformed })},

		{"k 0", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.K = 0 })},
		{"k above MaxK", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.K = core.MaxK + 1 })},
		{"budget 0", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.MaxTotal = 0; p.Delivered = 0 })},
		{"delivered negative", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.Delivered = -1 })},
		{"delivered equals budget", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.Delivered = p.MaxTotal })},
		{"empty conversation", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.Conversation = "" })},
		{"malformed conversation", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.Conversation = malformed })},
		{"empty position", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.After = "" })},
		{"malformed position", "conversation_members", members(func(p *core.ConversationMembersCursor) { p.After = malformed })},
	}
	decoders := map[string]func(string) (any, error){}
	for _, d := range cursorDecoders() {
		decoders[d.op] = d.decode
	}
	for _, tc := range cases {
		t.Run(tc.decode+"/"+tc.name, func(t *testing.T) {
			got, err := decoders[tc.decode](tc.token(t))
			cerr := assertCursorDecodeError(t, got, err, core.CursorErrMalformed)
			if errors.Is(err, core.ErrCursorOperation) {
				t.Errorf("an invalid payload must not read as an operation mismatch: %v", err)
			}
			if !strings.Contains(cerr.Error(), "invalid payload") {
				t.Errorf("error message does not name the invalid payload: %q", cerr.Error())
			}
		})
	}
}

// goldenQueryCursor is a query token minted by the 237ea59 encoder (the
// last release before operation tags) together with the payload it was
// minted from.
type goldenQueryCursor struct {
	name  string
	token string
	in    *core.CursorPayload
}

// golden237ea59Cursors returns query tokens produced by EncodeCursor at
// commit 237ea59 (built from that tree, base64 copied verbatim). They
// carry no operation marker and predate the poster filter. The ranked case sets every field, the
// omitempty ones (HalfLifeDays, RequestID) included; the browse case
// leaves those empty so their keys are absent. The filter values are
// neutral strings, not corpus or fixture data, so the pinned bytes
// never move with testkit.
func golden237ea59Cursors() []goldenQueryCursor {
	return []goldenQueryCursor{
		{
			name:  "ranked, every field set",
			token: "AXsiUXVlcnkiOnsiTW9kZSI6Imh5YnJpZCIsIlRleHQiOiJkZXBsb3kgcm9sbGJhY2siLCJGaWx0ZXIiOnsiU291cmNlIjoiZ29sZGVuLXNvdXJjZSIsIlNjb3BlIjoiZ29sZGVuLXNjb3BlIiwiQXV0aG9yIjoiZ29sZGVuLWF1dGhvciIsIkFmdGVyIjoiMjAyNi0wMS0wMVQwMDowMDowMFoiLCJCZWZvcmUiOiIyMDI2LTAyLTAxVDAwOjAwOjAwWiIsIlBhaXJzIjpbeyJLZXkiOiJwdWJsaWMiLCJWYWx1ZSI6IiIsIlZhbHVlU2V0IjpmYWxzZX0seyJLZXkiOiJ0ZWFtIiwiVmFsdWUiOiJpbmZyYSIsIlZhbHVlU2V0Ijp0cnVlfV19LCJLIjo4LCJNYXhUb3RhbCI6MTAwLCJIYWxmTGlmZURheXMiOjMwLjV9LCJSZWZlcmVuY2VUaW1lIjoiMjAyNi0wMy0xNFQxNTowOToyNi41MzU4OTc5MzJaIiwiUG9zaXRpb24iOnsiU29ydEtleSI6MC4xMjM0NTY3ODksIlRpbWVzdGFtcCI6IjAwMDEtMDEtMDFUMDA6MDA6MDBaIiwiSXRlbUlEIjo0Mn0sIkRlbGl2ZXJlZCI6MTcsIlJlcXVlc3RJRCI6IjNmMmExYzhlLTliNDctNGQ2MS1hMmYwLTFlNWM3YjkwZDgzNCJ9",
			in: &core.CursorPayload{
				Query: core.NormalizedQuery{
					Mode: coretype.RetrievalModeHybrid,
					Text: "deploy rollback",
					Filter: core.FilterSpec{
						Source: "golden-source",
						Scope:  "golden-scope",
						Author: "golden-author",
						After:  time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
						Before: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
						Pairs: []core.KV{
							{Key: "public"},
							{Key: "team", Value: "infra", ValueSet: true},
						},
					},
					K:            8,
					MaxTotal:     100,
					HalfLifeDays: 30.5,
				},
				ReferenceTime: time.Date(2026, 3, 14, 15, 9, 26, 535897932, time.UTC),
				Position:      core.KeysetPosition{SortKey: 0.123456789, ItemID: 42},
				Delivered:     17,
				RequestID:     samplePayloadRequestID,
			},
		},
		{
			name:  "browse, omitempty fields absent",
			token: "AXsiUXVlcnkiOnsiTW9kZSI6ImJyb3dzZSIsIlRleHQiOiIiLCJGaWx0ZXIiOnsiU291cmNlIjoiIiwiU2NvcGUiOiIiLCJBdXRob3IiOiIiLCJBZnRlciI6IjAwMDEtMDEtMDFUMDA6MDA6MDBaIiwiQmVmb3JlIjoiMDAwMS0wMS0wMVQwMDowMDowMFoiLCJQYWlycyI6bnVsbH0sIksiOjI1LCJNYXhUb3RhbCI6MTAwfSwiUmVmZXJlbmNlVGltZSI6IjIwMjYtMDMtMTRUMTU6MDk6MjZaIiwiUG9zaXRpb24iOnsiU29ydEtleSI6MCwiVGltZXN0YW1wIjoiMjAyNi0wMS0yNFQxMzo0MTowNy4wODhaIiwiSXRlbUlEIjo3fSwiRGVsaXZlcmVkIjoyNX0",
			in: &core.CursorPayload{
				Query: core.NormalizedQuery{
					Mode:     coretype.RetrievalModeBrowse,
					K:        25,
					MaxTotal: 100,
				},
				ReferenceTime: time.Date(2026, 3, 14, 15, 9, 26, 0, time.UTC),
				Position: core.KeysetPosition{
					Timestamp: time.Date(2026, 1, 24, 13, 41, 7, 88_000_000, time.UTC),
					ItemID:    7,
				},
				Delivered: 25,
			},
		},
	}
}

// TestCursorCodec_PreFeatureQueryCursors pins the additive-v1
// compatibility contract for query cursors minted before a v1 extension
// existed (pagination.go / cursor.go version-byte rule).
// The version byte stays 0x01 and the current decoder accepts them with
// no error:
//   - pre-request-id: a body with no RequestID key decodes with an empty
//     RequestID (the omitempty zero value);
//   - pre-operation-tag and pre-poster-filter (237ea59): tokens with no
//     "Op" key decode as query cursors with every field identical to the
//     payload they were minted from, and today's EncodeCursor of that
//     payload preserves every 237ea59 payload byte except ReferenceTime's
//     fixed-width formatting (no "Op" key is written);
//   - pre-poster-filter: both kinds decode with no poster filter
//     and no frozen poster set, and the otherwise byte-identical re-encoding
//     shows an unused poster filter writes neither key.
func TestCursorCodec_PreFeatureQueryCursors(t *testing.T) {
	t.Run("pre-request-id body decodes with empty RequestID", func(t *testing.T) {
		// A minimal, valid pre-feature payload body: note the ABSENCE of
		// any RequestID key. This is what an old encoder (before the
		// field was added) would have written.
		body := []byte(`{"Query":{"Mode":"semantic","Text":"cost surprise","K":8,"MaxTotal":100},"Delivered":17}`)
		if strings.Contains(string(body), "RequestID") {
			t.Fatalf("test body must omit the RequestID key to model a pre-feature cursor")
		}
		raw := append([]byte{0x01}, body...) // version byte still v1
		token := base64.RawURLEncoding.EncodeToString(raw)

		out, err := core.DecodeCursor(token)
		if err != nil {
			t.Fatalf("DecodeCursor(pre-feature token): unexpected error %v", err)
		}
		if out.RequestID != "" {
			t.Errorf("RequestID: got %q want empty string (pre-feature cursor)", out.RequestID)
		}
		// Sanity: the rest of the pre-feature body still decoded, so we
		// know the decode path ran to completion rather than
		// short-circuiting.
		if out.Delivered != 17 {
			t.Errorf("Delivered: got %d want 17", out.Delivered)
		}
		assertNoPosterFilter(t, out)
	})

	for _, g := range golden237ea59Cursors() {
		t.Run("237ea59 "+g.name, func(t *testing.T) {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(cursorWireBody(t, g.token), &obj); err != nil {
				t.Fatalf("unmarshal golden body: %v", err)
			}
			if _, ok := obj["Op"]; ok {
				t.Fatalf("golden 237ea59 token carries an Op key; it must model a pre-tag cursor")
			}

			out, err := core.DecodeCursor(g.token)
			if err != nil {
				t.Fatalf("DecodeCursor(237ea59 token): %v", err)
			}
			if !reflect.DeepEqual(out, g.in) {
				t.Errorf("237ea59 token decoded with different fields:\ngot  %+v\nwant %+v", *out, *g.in)
			}
			assertNoPosterFilter(t, out)

			minted, err := core.EncodeCursor(g.in)
			if err != nil {
				t.Fatalf("EncodeCursor: %v", err)
			}
			// Replace only the reference-time field in the original bytes:
			// re-marshalling the decoded object could hide other wire changes.
			wantBody := bytes.Replace(cursorWireBody(t, g.token),
				[]byte(`"ReferenceTime":`+string(obj["ReferenceTime"])),
				[]byte(`"ReferenceTime":"`+g.in.ReferenceTime.UTC().Format("2006-01-02T15:04:05.000000000Z")+`"`), 1)
			want := base64.RawURLEncoding.EncodeToString(append([]byte{0x01}, wantBody...))
			if minted != want {
				t.Errorf("query cursor changed beyond ReferenceTime formatting:\ngot  %s\nwant %s",
					cursorWireBody(t, minted), wantBody)
			}
		})
	}
}

// assertNoPosterFilter checks that a decoded pre-feature cursor carries
// no poster filter and no frozen poster set.
func assertNoPosterFilter(t *testing.T, p *core.CursorPayload) {
	t.Helper()
	if p.Query.Filter.Poster != nil {
		t.Errorf("Filter.Poster: got %q want nil (pre-feature cursor)", *p.Query.Filter.Poster)
	}
	if p.Query.MatchedPosters != nil {
		t.Errorf("MatchedPosters: got %+v want nil (pre-feature cursor)", p.Query.MatchedPosters)
	}
}

// TestCursorCodec_EmptyRequestIDOmittedOnWire pins the omitempty wire
// contract: encoding a payload whose RequestID is empty yields a token
// whose decoded JSON body contains NO request-id key at all — "absent",
// not "present-but-empty". This is what makes a fresh v1 encoder produce
// tokens byte-compatible with pre-feature decoders and keeps the wire
// compact for chains that carry no id.
func TestCursorCodec_EmptyRequestIDOmittedOnWire(t *testing.T) {
	p := samplePayload()
	p.RequestID = "" // empty id must vanish from the wire

	tok, err := core.EncodeCursor(p)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}

	// Structural assertion: the marshaled object must not contain a
	// RequestID key. Unmarshal into a generic map and check key presence
	// so the check is robust to field ordering / whitespace.
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(cursorWireBody(t, tok), &obj); err != nil {
		t.Fatalf("unmarshal wire body: %v", err)
	}
	if _, present := obj["RequestID"]; present {
		t.Errorf("wire body carries a RequestID key for an empty id; want it absent. body=%s", cursorWireBody(t, tok))
	}

	// Cross-check with a non-empty id: the SAME encoder MUST emit the key
	// when the id is present, so absence above is caused by omitempty and
	// not by a codec that drops the field unconditionally.
	p.RequestID = samplePayloadRequestID
	tok2, err := core.EncodeCursor(p)
	if err != nil {
		t.Fatalf("EncodeCursor (populated id): %v", err)
	}
	var obj2 map[string]json.RawMessage
	if err := json.Unmarshal(cursorWireBody(t, tok2), &obj2); err != nil {
		t.Fatalf("unmarshal wire body2: %v", err)
	}
	if _, present := obj2["RequestID"]; !present {
		t.Errorf("wire body missing RequestID key for a populated id; want it present. body=%s", cursorWireBody(t, tok2))
	}
}

// cursorObjectKeys returns the keys of the JSON object raw in wire order.
func cursorObjectKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("not a JSON object: %s (%v)", raw, err)
	}
	var keys []string
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			t.Fatalf("read key: %v", err)
		}
		keys = append(keys, k.(string))
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			t.Fatalf("read value of %v: %v", k, err)
		}
	}
	return keys
}

// cursorSortedKeys returns cursorObjectKeys of raw, sorted.
func cursorSortedKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	keys := cursorObjectKeys(t, raw)
	sort.Strings(keys)
	return keys
}

// TestCursorCodec_PayloadKeysCarryNoCallerData pins the
// payload shapes at the wire: with every field populated, each payload
// object has exactly the listed keys — chain parameters and position,
// never visibility, caller identity or any other per-caller data — so a
// field added to any payload has to be added here deliberately. The
// query payload carries no "Op" key; the poster-list, poster-lookup and
// membership-read payloads lead with their own operation tags. A
// matched-poster entry writes all three keys even when a name is null.
func TestCursorCodec_PayloadKeysCarryNoCallerData(t *testing.T) {
	queryIn := golden237ea59Cursors()[0].in
	queryIn.Query.Filter.Poster = cursorStrPtr(testkit.NameLookupQueryShared)
	queryIn.Query.MatchedPosters = []core.MatchedPoster{{PosterID: testkit.NameLookupSharedUpperID}}
	queryTok, err := core.EncodeCursor(queryIn)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	var query struct {
		Query struct {
			Filter         json.RawMessage
			MatchedPosters []json.RawMessage
		}
		Position json.RawMessage
	}
	queryBody := cursorWireBody(t, queryTok)
	if err := json.Unmarshal(queryBody, &query); err != nil {
		t.Fatalf("unmarshal query body: %v", err)
	}
	if len(query.Query.MatchedPosters) != 1 {
		t.Fatalf("query body carries %d matched posters, want 1: %s", len(query.Query.MatchedPosters), queryBody)
	}
	var queryObj map[string]json.RawMessage
	if err := json.Unmarshal(queryBody, &queryObj); err != nil {
		t.Fatalf("unmarshal query body: %v", err)
	}

	posterTok, err := core.EncodePosterListCursor(samplePosterListCursor())
	if err != nil {
		t.Fatalf("EncodePosterListCursor: %v", err)
	}
	posterBody := cursorWireBody(t, posterTok)
	lookupTok, err := core.EncodePosterLookupCursor(samplePosterLookupCursor())
	if err != nil {
		t.Fatalf("EncodePosterLookupCursor: %v", err)
	}
	lookupBody := cursorWireBody(t, lookupTok)
	convsTok, err := core.EncodePosterConversationsCursor(samplePosterConversationsCursor())
	if err != nil {
		t.Fatalf("EncodePosterConversationsCursor: %v", err)
	}
	convsBody := cursorWireBody(t, convsTok)
	membersTok, err := core.EncodeConversationMembersCursor(sampleConversationMembersCursor())
	if err != nil {
		t.Fatalf("EncodeConversationMembersCursor: %v", err)
	}
	membersBody := cursorWireBody(t, membersTok)

	cases := []struct {
		name string
		obj  []byte
		want []string
	}{
		{"query payload", queryBody, []string{"Delivered", "Position", "Query", "ReferenceTime", "RequestID"}},
		{"query.Query", queryObj["Query"], []string{"Filter", "HalfLifeDays", "K", "MatchedPosters", "MaxTotal", "Mode", "Text"}},
		{"query.Query.Filter", query.Query.Filter, []string{"After", "Author", "Before", "Pairs", "Poster", "Scope", "Source"}},
		{"query.Query.MatchedPosters[0]", query.Query.MatchedPosters[0], []string{"current_name", "matched_name", "poster_id"}},
		{"query.Position", query.Position, []string{"ItemID", "SortKey", "Timestamp"}},
		{"poster-list payload", posterBody, []string{"After", "Bot", "Delivered", "IncludeGone", "K", "MaxTotal", "Op", "Source"}},
		{"poster-lookup payload", lookupBody, []string{"AfterID", "AfterScore", "Delivered", "Exact", "K", "MaxTotal", "Op", "Query"}},
		{"poster-conversations payload", convsBody, []string{"After", "Delivered", "K", "MaxTotal", "Op", "PosterID"}},
		{"conversation-members payload", membersBody, []string{"After", "Conversation", "Delivered", "HumansOnly", "K", "MaxTotal", "Op"}},
	}
	packedKey, digestKey := fetchCursorByteKeys(t)
	for _, fc := range fetchCursorCases() {
		keys := []string{"Op", "Position", packedKey}
		if fc.in.Position > 0 {
			keys = append(keys, digestKey)
		}
		sort.Strings(keys)
		cases = append(cases, struct {
			name string
			obj  []byte
			want []string
		}{"fetch/" + fc.name, cursorWireBody(t, fetchCursorToken(t, fc.in)), keys})
	}
	// The Topic payloads: each binding form's closed key set. The binding
	// is the one caller identity a payload carries: an owner's
	// own identity, or the admin marker with, on get and list, the target.
	for _, tc := range topicCursorWireCases(t) {
		cases = append(cases, struct {
			name string
			obj  []byte
			want []string
		}{tc.name, tc.body, tc.keys})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cursorSortedKeys(t, tc.obj); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("wire keys:\ngot  %v\nwant %v\nbody=%s", got, tc.want, tc.obj)
			}
		})
	}

	tagged := []struct {
		name string
		body []byte
		want core.CursorOp
	}{
		{"poster-list", posterBody, core.CursorOpPosterList},
		{"poster-lookup", lookupBody, core.CursorOpPosterLookup},
		{"poster-conversations", convsBody, core.CursorOpPosterConversations},
		{"conversation-members", membersBody, core.CursorOpConversationMembers},
	}
	for _, tc := range topicCursorWireCases(t) {
		tagged = append(tagged, struct {
			name string
			body []byte
			want core.CursorOp
		}{tc.name, tc.body, tc.op})
	}
	for _, tc := range tagged {
		keys := cursorObjectKeys(t, tc.body)
		if keys[0] != "Op" {
			t.Errorf("%s payload does not lead with its operation tag: keys %v", tc.name, keys)
		}
		var tag struct{ Op string }
		if err := json.Unmarshal(tc.body, &tag); err != nil {
			t.Fatalf("unmarshal %s tag: %v", tc.name, err)
		}
		if tag.Op != string(tc.want) || tag.Op == "" {
			t.Errorf("%s tag: got %q want %q", tc.name, tag.Op, tc.want)
		}
	}
}

// --- Topic cursors ------------------------------------

// topicCursorOps are the Topic operation tags, in the order the tables
// below run them.
var topicCursorOps = []string{"topic_get", "topic_list", "topic_owners", "topic_search"}

// The three binding forms a Topic cursor takes: an owner's own identity,
// admin's marker with the target it named (get and list), and admin's
// marker alone (owners). The owner and target are the JSONL bot posters.
func topicCursorOwnerBinding() core.TopicCursorBinding {
	return core.TopicCursorBinding{Owner: testkit.JSONLPosterID(testkit.JSONLBotOne)}
}

func topicCursorAdminTargetBinding() core.TopicCursorBinding {
	return core.TopicCursorBinding{Admin: true, Target: testkit.JSONLPosterID(testkit.JSONLBotTwo)}
}

func topicCursorAdminBinding() core.TopicCursorBinding { return core.TopicCursorBinding{Admin: true} }

func topicCursorSampleGet(b core.TopicCursorBinding) *core.TopicGetCursor {
	return &core.TopicGetCursor{TopicCursorBinding: b, TopicNumber: 3, K: 7, MaxTotal: 40, Delivered: 14, AfterPosition: 13}
}

func topicCursorSampleList(b core.TopicCursorBinding) *core.TopicListCursor {
	return &core.TopicListCursor{TopicCursorBinding: b, K: 7, MaxTotal: 40, Delivered: 14, AfterKey: testkit.TopicReadOrderKeys[1].Folded}
}

func topicCursorSampleOwners() *core.TopicOwnersCursor {
	return &core.TopicOwnersCursor{TopicCursorBinding: topicCursorAdminBinding(), K: 7, MaxTotal: 40, Delivered: 14, AfterOwner: testkit.TopicOwnerIdentityOf(2)}
}

// topicCursorGetCases are the get payloads the round trip carries: every
// binding form, the budget at the largest signed 64-bit integer, a delivered
// count equal to max_total (accepted for Topic cursors only), k at both
// ends and the largest position.
func topicCursorGetCases() []struct {
	name string
	in   *core.TopicGetCursor
} {
	return []struct {
		name string
		in   *core.TopicGetCursor
	}{
		{"owner binding, every field set", topicCursorSampleGet(topicCursorOwnerBinding())},
		{"admin marker with the target", topicCursorSampleGet(topicCursorAdminTargetBinding())},
		{"budget at the largest signed 64-bit integer", &core.TopicGetCursor{
			TopicCursorBinding: topicCursorOwnerBinding(), TopicNumber: math.MaxInt64, K: core.MaxK,
			MaxTotal: math.MaxInt64, Delivered: math.MaxInt64 - 1, AfterPosition: math.MaxInt64}},
		{"delivered equal to max_total", &core.TopicGetCursor{
			TopicCursorBinding: topicCursorAdminTargetBinding(), TopicNumber: 1, K: 1, MaxTotal: math.MaxInt64, Delivered: math.MaxInt64, AfterPosition: 0}},
		{"k 1, budget 1, delivered 0", &core.TopicGetCursor{
			TopicCursorBinding: topicCursorOwnerBinding(), TopicNumber: 1, K: 1, MaxTotal: 1, Delivered: 0, AfterPosition: 0}},
	}
}

// topicCursorListCases are the list payloads: multi-byte folded keys are
// kept byte for byte.
func topicCursorListCases() []struct {
	name string
	in   *core.TopicListCursor
} {
	return []struct {
		name string
		in   *core.TopicListCursor
	}{
		{"owner binding, every field set", topicCursorSampleList(topicCursorOwnerBinding())},
		{"admin marker with the target", topicCursorSampleList(topicCursorAdminTargetBinding())},
		{"a multi-byte folded key", &core.TopicListCursor{
			TopicCursorBinding: topicCursorOwnerBinding(), K: core.MaxK, MaxTotal: math.MaxInt64, Delivered: core.MaxK,
			AfterKey: testkit.TopicReadOrderKeys[3].Folded}},
		{"delivered equal to max_total", &core.TopicListCursor{
			TopicCursorBinding: topicCursorAdminTargetBinding(), K: 1, MaxTotal: 5, Delivered: 5, AfterKey: testkit.TopicReadOrderKeys[0].Folded}},
	}
}

// topicCursorOwnersCases are the owners payloads: the admin marker alone.
func topicCursorOwnersCases() []struct {
	name string
	in   *core.TopicOwnersCursor
} {
	return []struct {
		name string
		in   *core.TopicOwnersCursor
	}{
		{"admin marker, every field set", topicCursorSampleOwners()},
		{"budget at the largest signed 64-bit integer", &core.TopicOwnersCursor{
			TopicCursorBinding: topicCursorAdminBinding(), K: core.MaxK, MaxTotal: math.MaxInt64, Delivered: core.MaxK,
			AfterOwner: testkit.TopicOwnerIdentityOf(1)}},
		{"delivered equal to max_total", &core.TopicOwnersCursor{
			TopicCursorBinding: topicCursorAdminBinding(), K: 1, MaxTotal: 5, Delivered: 5, AfterOwner: testkit.TopicOwnerIdentityOf(0)}},
	}
}

// topicCursorSampleSearch is a valid search payload: one Topic, a lexical
// query, and a last score no decimal rendering at fewer than 17 digits keeps.
func topicCursorSampleSearch(b core.TopicCursorBinding) *core.TopicSearchCursor {
	return &core.TopicSearchCursor{
		TopicCursorBinding: b, TopicNumber: 3, Mode: core.TopicSearchModeLexical,
		Text: testkit.TopicSearchWordA + " " + testkit.TopicSearchWordB,
		K:    7, MaxTotal: 40, Delivered: 14,
		LastScoreBits: math.Float64bits(1.0 / 3.0), LastKey: testkit.TopicReadOrderKeys[1].Folded, LastPosition: 5,
	}
}

// topicCursorSearchCases are the search payloads the round trip carries:
// both scopes, every binding form, multi-byte text and key, every mode,
// text over the embedding bound under lexical, and last scores a decimal
// rendering would alter (the sum of 0.1 and 0.2, the smallest denormal, the
// largest finite, the negative zero) compared by bits.
func topicCursorSearchCases() []struct {
	name string
	in   *core.TopicSearchCursor
} {
	with := func(b core.TopicCursorBinding, mutate func(p *core.TopicSearchCursor)) *core.TopicSearchCursor {
		p := topicCursorSampleSearch(b)
		mutate(p)
		return p
	}
	bits := func(f float64) func(p *core.TopicSearchCursor) {
		return func(p *core.TopicSearchCursor) { p.LastScoreBits = math.Float64bits(f) }
	}
	return []struct {
		name string
		in   *core.TopicSearchCursor
	}{
		{"owner binding, one Topic, every field set", topicCursorSampleSearch(topicCursorOwnerBinding())},
		{"admin marker with the target, one Topic", topicCursorSampleSearch(topicCursorAdminTargetBinding())},
		{"owner binding, every Topic", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) { p.AllTopics, p.TopicNumber = true, 0 })},
		{"admin marker with the target, every Topic", with(topicCursorAdminTargetBinding(), func(p *core.TopicSearchCursor) { p.AllTopics, p.TopicNumber = true, 0 })},
		{"multi-byte text and last key", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) {
			p.Text = testkit.TopicKeyAccented + " " + testkit.TopicKeySharpS
			p.LastKey = testkit.TopicReadOrderKeys[3].Folded
		})},
		{"hybrid mode", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) { p.Mode = core.TopicSearchModeHybrid })},
		{"semantic mode", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) { p.Mode = core.TopicSearchModeSemantic })},
		{"semantic text of exactly the embedding bound", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) {
			p.Mode, p.Text = core.TopicSearchModeSemantic, strings.Repeat("a", core.TopicEmbeddingBound)
		})},
		{"lexical text over the embedding bound", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) {
			p.Text = strings.Repeat(testkit.TopicSearchWordA+" ", core.TopicEmbeddingBound/len(testkit.TopicSearchWordA))
		})},
		{"score of 0.1 plus 0.2", with(topicCursorOwnerBinding(), bits(0.1+0.2))},
		{"score of the smallest denormal", with(topicCursorOwnerBinding(), bits(math.SmallestNonzeroFloat64))},
		{"score of the largest finite number", with(topicCursorOwnerBinding(), bits(math.MaxFloat64))},
		{"score of negative zero", with(topicCursorOwnerBinding(), bits(math.Copysign(0, -1)))},
		{"score of a negative number", with(topicCursorOwnerBinding(), bits(-2.718281828459045))},
		{"budget and Topic number at the largest signed 64-bit integer", with(topicCursorAdminTargetBinding(), func(p *core.TopicSearchCursor) {
			p.TopicNumber, p.K, p.MaxTotal, p.Delivered, p.LastPosition = math.MaxInt64, core.MaxK, math.MaxInt64, math.MaxInt64-1, math.MaxInt64
		})},
		{"delivered equal to max_total", with(topicCursorAdminTargetBinding(), func(p *core.TopicSearchCursor) { p.MaxTotal, p.Delivered = 5, 5 })},
		{"k 1, budget 1, delivered 0, position 0", with(topicCursorOwnerBinding(), func(p *core.TopicSearchCursor) {
			p.K, p.MaxTotal, p.Delivered, p.LastPosition = 1, 1, 0, 0
		})},
	}
}

// topicCursorAssertFresh checks a fresh child's decode of in.
func topicCursorAssertFresh[P any](t *testing.T, res cursorChildResult, in *P) {
	t.Helper()
	var got P
	if err := json.Unmarshal(res.Decoded, &got); err != nil {
		t.Fatalf("unmarshal child payload: %v", err)
	}
	if !reflect.DeepEqual(&got, in) {
		t.Errorf("fresh-process decode drift:\ngot  %+v\nwant %+v", got, *in)
	}
}

// topicCursorRoundTrip checks decode(encode(in)) is field-identical and that
// re-encoding the result reproduces the token.
func topicCursorRoundTrip[P any](t *testing.T, in *P, enc func(*P) (string, error), dec func(string) (*P, error)) {
	t.Helper()
	tok, err := enc(in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := dec(tok)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(got, in) {
		t.Errorf("round trip drift:\ngot  %+v\nwant %+v", *got, *in)
	}
	if again, err := enc(got); err != nil || again != tok {
		t.Errorf("re-encoding differs: %q (%v), want %q", again, err, tok)
	}
}

func TestCursorCodec_TopicRoundTripFieldIdentity(t *testing.T) {
	for _, tc := range topicCursorGetCases() {
		t.Run("topic get/"+tc.name, func(t *testing.T) {
			topicCursorRoundTrip(t, tc.in, core.EncodeTopicGetCursor, core.DecodeTopicGetCursor)
		})
	}
	for _, tc := range topicCursorListCases() {
		t.Run("topic list/"+tc.name, func(t *testing.T) {
			topicCursorRoundTrip(t, tc.in, core.EncodeTopicListCursor, core.DecodeTopicListCursor)
		})
	}
	for _, tc := range topicCursorOwnersCases() {
		t.Run("topic owners/"+tc.name, func(t *testing.T) {
			topicCursorRoundTrip(t, tc.in, core.EncodeTopicOwnersCursor, core.DecodeTopicOwnersCursor)
		})
	}
	for _, tc := range topicCursorSearchCases() {
		t.Run("topic search/"+tc.name, func(t *testing.T) {
			topicCursorRoundTrip(t, tc.in, core.EncodeTopicSearchCursor, core.DecodeTopicSearchCursor)
			tok, err := core.EncodeTopicSearchCursor(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			got, err := core.DecodeTopicSearchCursor(tok)
			if err != nil {
				t.Fatal(err)
			}
			if math.Float64bits(got.LastScore()) != tc.in.LastScoreBits {
				t.Errorf("last score bits %#x, want %#x", math.Float64bits(got.LastScore()), tc.in.LastScoreBits)
			}
		})
	}
}

// topicCursorSampleTokens mints one token per Topic tag, plus, for each, the
// same payload untagged and under a tag no operation owns.
func topicCursorSampleTokens(t *testing.T) map[string]string {
	t.Helper()
	get, list, owners := topicCursorSampleGet(topicCursorOwnerBinding()), topicCursorSampleList(topicCursorOwnerBinding()), topicCursorSampleOwners()
	search := topicCursorSampleSearch(topicCursorOwnerBinding())
	searchTok, err := core.EncodeTopicSearchCursor(search)
	if err != nil {
		t.Fatalf("EncodeTopicSearchCursor: %v", err)
	}
	getTok, err := core.EncodeTopicGetCursor(get)
	if err != nil {
		t.Fatalf("EncodeTopicGetCursor: %v", err)
	}
	listTok, err := core.EncodeTopicListCursor(list)
	if err != nil {
		t.Fatalf("EncodeTopicListCursor: %v", err)
	}
	ownersTok, err := core.EncodeTopicOwnersCursor(owners)
	if err != nil {
		t.Fatalf("EncodeTopicOwnersCursor: %v", err)
	}
	const unownedOp = "future_operation"
	type taggedGet struct {
		Op string
		core.TopicGetCursor
	}
	type taggedList struct {
		Op string
		core.TopicListCursor
	}
	type taggedOwners struct {
		Op string
		core.TopicOwnersCursor
	}
	type taggedSearch struct {
		Op string
		core.TopicSearchCursor
	}
	return map[string]string{
		"topic_get": getTok, "topic_list": listTok, "topic_owners": ownersTok, "topic_search": searchTok,
		"topic_get_untagged": cursorV1Token(t, get), "topic_list_untagged": cursorV1Token(t, list), "topic_owners_untagged": cursorV1Token(t, owners),
		"topic_search_untagged": cursorV1Token(t, search),
		"topic_get_unowned":     cursorV1Token(t, taggedGet{Op: unownedOp, TopicGetCursor: *get}),
		"topic_list_unowned":    cursorV1Token(t, taggedList{Op: unownedOp, TopicListCursor: *list}),
		"topic_owners_unowned":  cursorV1Token(t, taggedOwners{Op: unownedOp, TopicOwnersCursor: *owners}),
		"topic_search_unowned":  cursorV1Token(t, taggedSearch{Op: unownedOp, TopicSearchCursor: *search}),
	}
}

// topicCursorWireCase is one binding form's wire body, its tag and its
// closed key set.
type topicCursorWireCase struct {
	name string
	body []byte
	op   core.CursorOp
	keys []string
}

// topicCursorWireCases mints every binding form of every Topic payload with
// every field populated.
func topicCursorWireCases(t *testing.T) []topicCursorWireCase {
	t.Helper()
	body := func(tok string, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cursorWireBody(t, tok)
	}
	getOwner, getAdmin := topicCursorSampleGet(topicCursorOwnerBinding()), topicCursorSampleGet(topicCursorAdminTargetBinding())
	listOwner, listAdmin := topicCursorSampleList(topicCursorOwnerBinding()), topicCursorSampleList(topicCursorAdminTargetBinding())
	var cases []topicCursorWireCase
	add := func(name string, b []byte, op core.CursorOp, keys ...string) {
		cases = append(cases, topicCursorWireCase{name: name, body: b, op: op, keys: keys})
	}
	tok, err := core.EncodeTopicGetCursor(getOwner)
	add("topic-get payload, owner binding", body(tok, err), core.CursorOpTopicGet, "AfterPosition", "Delivered", "K", "MaxTotal", "Op", "Owner", "TopicNumber")
	tok, err = core.EncodeTopicGetCursor(getAdmin)
	add("topic-get payload, admin binding", body(tok, err), core.CursorOpTopicGet, "Admin", "AfterPosition", "Delivered", "K", "MaxTotal", "Op", "Target", "TopicNumber")
	tok, err = core.EncodeTopicListCursor(listOwner)
	add("topic-list payload, owner binding", body(tok, err), core.CursorOpTopicList, "AfterKey", "Delivered", "K", "MaxTotal", "Op", "Owner")
	tok, err = core.EncodeTopicListCursor(listAdmin)
	add("topic-list payload, admin binding", body(tok, err), core.CursorOpTopicList, "Admin", "AfterKey", "Delivered", "K", "MaxTotal", "Op", "Target")
	tok, err = core.EncodeTopicOwnersCursor(topicCursorSampleOwners())
	add("topic-owners payload", body(tok, err), core.CursorOpTopicOwners, "Admin", "AfterOwner", "Delivered", "K", "MaxTotal", "Op")
	// No search key is an internal row ID, value number, internal owner
	// number, key version, stage, phase number or global counter: the Topic
	// is its owner-local number, the position is the value's own.
	tok, err = core.EncodeTopicSearchCursor(topicCursorSampleSearch(topicCursorOwnerBinding()))
	add("topic-search payload, owner binding", body(tok, err), core.CursorOpTopicSearch,
		"AllTopics", "Delivered", "K", "LastKey", "LastPosition", "LastScoreBits", "MaxTotal", "Mode", "Op", "Owner", "Text", "TopicNumber")
	tok, err = core.EncodeTopicSearchCursor(topicCursorSampleSearch(topicCursorAdminTargetBinding()))
	add("topic-search payload, admin binding", body(tok, err), core.CursorOpTopicSearch,
		"Admin", "AllTopics", "Delivered", "K", "LastKey", "LastPosition", "LastScoreBits", "MaxTotal", "Mode", "Op", "Target", "Text", "TopicNumber")
	return cases
}

// TestCursorCodec_TopicAdminMarkerIsAFlag pins that the admin marker on the
// wire is the JSON value true and nothing else: no secret, no declaration
// text, in any Topic payload.
func TestCursorCodec_TopicAdminMarkerIsAFlag(t *testing.T) {
	var admin int
	for _, tc := range topicCursorWireCases(t) {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(tc.body, &obj); err != nil {
			t.Fatalf("%s: unmarshal: %v", tc.name, err)
		}
		marker, ok := obj["Admin"]
		if !ok {
			continue
		}
		admin++
		if string(marker) != "true" {
			t.Errorf("%s: admin marker is %s, want the flag true", tc.name, marker)
		}
		if _, owner := obj["Owner"]; owner {
			t.Errorf("%s: an admin payload also carries an owner", tc.name)
		}
	}
	if admin != 4 {
		t.Errorf("%d admin-marked payloads checked, want 4", admin)
	}
}

// topicCursorFields addresses the fields every Topic payload shares.
type topicCursorFields struct {
	binding             *core.TopicCursorBinding
	k                   *int
	maxTotal, delivered *int64
}

// topicCursorMint encodes one Topic operation's valid sample, shaped by
// mutate, through the encoder (which validates nothing).
type topicCursorMint func(t *testing.T, mutate func(topicCursorFields)) string

func topicCursorMinters() map[string]topicCursorMint {
	return map[string]topicCursorMint{
		"topic_get": func(t *testing.T, mutate func(topicCursorFields)) string {
			p := topicCursorSampleGet(topicCursorOwnerBinding())
			mutate(topicCursorFields{&p.TopicCursorBinding, &p.K, &p.MaxTotal, &p.Delivered})
			tok, err := core.EncodeTopicGetCursor(p)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		},
		"topic_list": func(t *testing.T, mutate func(topicCursorFields)) string {
			p := topicCursorSampleList(topicCursorOwnerBinding())
			mutate(topicCursorFields{&p.TopicCursorBinding, &p.K, &p.MaxTotal, &p.Delivered})
			tok, err := core.EncodeTopicListCursor(p)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		},
		"topic_owners": func(t *testing.T, mutate func(topicCursorFields)) string {
			p := topicCursorSampleOwners()
			mutate(topicCursorFields{&p.TopicCursorBinding, &p.K, &p.MaxTotal, &p.Delivered})
			tok, err := core.EncodeTopicOwnersCursor(p)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		},
		"topic_search": func(t *testing.T, mutate func(topicCursorFields)) string {
			p := topicCursorSampleSearch(topicCursorOwnerBinding())
			mutate(topicCursorSearchFields(p))
			tok, err := core.EncodeTopicSearchCursor(p)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		},
	}
}

func topicCursorSearchFields(p *core.TopicSearchCursor) topicCursorFields {
	return topicCursorFields{&p.TopicCursorBinding, &p.K, &p.MaxTotal, &p.Delivered}
}

// topicCursorInvalidCase is one mutation of the fields every Topic payload
// shares that no page could have issued.
type topicCursorInvalidCase struct {
	name string
	// ops limits the case to those operations; empty means all four.
	ops    []string
	mutate func(f topicCursorFields)
}

// topicCursorSharedInvalidCases are the shared-field mutations every Topic
// entry point rejects (the binding rows name the operations they apply to).
func topicCursorSharedInvalidCases() []topicCursorInvalidCase {
	other := testkit.JSONLPosterID(testkit.JSONLBotTwo)
	return []topicCursorInvalidCase{
		{"k zero", nil, func(f topicCursorFields) { *f.k = 0 }},
		{"k negative", nil, func(f topicCursorFields) { *f.k = -1 }},
		{"k above MaxK", nil, func(f topicCursorFields) { *f.k = core.MaxK + 1 }},
		{"budget zero", nil, func(f topicCursorFields) { *f.maxTotal, *f.delivered = 0, 0 }},
		{"budget negative", nil, func(f topicCursorFields) { *f.maxTotal, *f.delivered = -1, 0 }},
		{"delivered negative", nil, func(f topicCursorFields) { *f.delivered = -1 }},
		{"delivered one above the budget", nil, func(f topicCursorFields) { *f.maxTotal, *f.delivered = 5, 6 }},
		{"no binding", nil, func(f topicCursorFields) { *f.binding = core.TopicCursorBinding{} }},
		{"owner and admin marker", nil, func(f topicCursorFields) {
			*f.binding = core.TopicCursorBinding{Owner: other, Admin: true, Target: other}
		}},
		{"owner with a target", []string{"topic_get", "topic_list", "topic_search"}, func(f topicCursorFields) {
			*f.binding = core.TopicCursorBinding{Owner: other, Target: other}
		}},
		{"admin marker with no target", []string{"topic_get", "topic_list", "topic_search"}, func(f topicCursorFields) {
			*f.binding = topicCursorAdminBinding()
		}},
		{"admin marker with a malformed target", []string{"topic_get", "topic_list", "topic_search"}, func(f topicCursorFields) {
			*f.binding = core.TopicCursorBinding{Admin: true, Target: "no-separator"}
		}},
		{"owner binding on owners, which is admin only", []string{"topic_owners"}, func(f topicCursorFields) {
			*f.binding = topicCursorOwnerBinding()
		}},
		{"admin marker with a target on owners", []string{"topic_owners"}, func(f topicCursorFields) {
			*f.binding = topicCursorAdminTargetBinding()
		}},
	}
}

// TestCursorCodec_TopicInvalidPayloadRejected pins that each Topic entry
// point rejects a correctly tagged payload no page could have issued as a
// malformed cursor (not an operation mismatch): k outside 1..MaxK, a budget
// below 1, a delivered count outside 0..max_total (one above it included), a
// missing last key, a negative position and a binding that does not fit.
// Delivered equal to max_total is accepted (the round-trip tables). The
// search-only fields are TestCursorCodec_TopicSearchInvalidPayloadRejected's.
func TestCursorCodec_TopicInvalidPayloadRejected(t *testing.T) {
	cases := topicCursorSharedInvalidCases()
	decoders := map[string]func(string) (any, error){}
	for _, d := range cursorDecoders() {
		decoders[d.op] = d.decode
	}
	minters := topicCursorMinters()
	run := func(t *testing.T, op, tok string) {
		t.Helper()
		p, err := decoders[op](tok)
		assertCursorDecodeError(t, p, err, core.CursorErrMalformed)
		if errors.Is(err, core.ErrCursorOperation) {
			t.Errorf("an invalid payload must not read as an operation mismatch: %v", err)
		}
	}
	for _, op := range topicCursorOps {
		for _, tc := range cases {
			if len(tc.ops) > 0 && !slices.Contains(tc.ops, op) {
				continue
			}
			t.Run(op+"/"+tc.name, func(t *testing.T) { run(t, op, minters[op](t, tc.mutate)) })
		}
	}
	// Payload fields the shared table cannot reach.
	get := func(mutate func(p *core.TopicGetCursor)) string {
		p := topicCursorSampleGet(topicCursorOwnerBinding())
		mutate(p)
		tok, err := core.EncodeTopicGetCursor(p)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	t.Run("topic_get/negative Topic number", func(t *testing.T) {
		run(t, "topic_get", get(func(p *core.TopicGetCursor) { p.TopicNumber = -1 }))
	})
	t.Run("topic_get/negative position", func(t *testing.T) {
		run(t, "topic_get", get(func(p *core.TopicGetCursor) { p.AfterPosition = -1 }))
	})
	t.Run("topic_list/no last key", func(t *testing.T) {
		p := topicCursorSampleList(topicCursorOwnerBinding())
		p.AfterKey = ""
		tok, err := core.EncodeTopicListCursor(p)
		if err != nil {
			t.Fatal(err)
		}
		run(t, "topic_list", tok)
	})
	t.Run("topic_owners/no last owner", func(t *testing.T) {
		p := topicCursorSampleOwners()
		p.AfterOwner = ""
		tok, err := core.EncodeTopicOwnersCursor(p)
		if err != nil {
			t.Fatal(err)
		}
		run(t, "topic_owners", tok)
	})
	// Unparseable payloads: right tag, wrong shapes.
	for _, op := range topicCursorOps {
		t.Run(op+"/a wrong-typed field", func(t *testing.T) {
			run(t, op, cursorV1Token(t, map[string]any{"Op": op, "K": "seven"}))
		})
		t.Run(op+"/only the tag", func(t *testing.T) {
			run(t, op, cursorV1Token(t, map[string]any{"Op": op}))
		})
	}
}

// TestCursorCodec_TopicCursorCarriesAdminMarker pins the tier-4 probe: true
// only for a well-formed Topic cursor of any Topic tag holding the admin
// marker; false for an owner's, a malformed one and any other operation's.
func TestCursorCodec_TopicCursorCarriesAdminMarker(t *testing.T) {
	toks := topicCursorSampleTokens(t)
	mint := topicCursorMinters()
	malformedAdmin := mint["topic_get"](t, func(f topicCursorFields) { *f.binding = core.TopicCursorBinding{Admin: true, Target: "no-separator"} })
	queryTok, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatal(err)
	}
	getAdmin, _ := core.EncodeTopicGetCursor(topicCursorSampleGet(topicCursorAdminTargetBinding()))
	listAdmin, _ := core.EncodeTopicListCursor(topicCursorSampleList(topicCursorAdminTargetBinding()))
	searchAdmin, _ := core.EncodeTopicSearchCursor(topicCursorSampleSearch(topicCursorAdminTargetBinding()))
	badScore := topicCursorSampleSearch(topicCursorAdminTargetBinding())
	badScore.LastScoreBits = math.Float64bits(math.NaN())
	searchAdminBadScore, _ := core.EncodeTopicSearchCursor(badScore)
	cases := []struct {
		name, token string
		want        bool
	}{
		{"get cursor of admin", getAdmin, true},
		{"list cursor of admin", listAdmin, true},
		{"owners cursor", toks["topic_owners"], true},
		{"search cursor of admin", searchAdmin, true},
		{"search cursor of an owner", toks["topic_search"], false},
		{"search cursor of admin with a score that is not a number", searchAdminBadScore, false},
		{"get cursor of an owner", toks["topic_get"], false},
		{"list cursor of an owner", toks["topic_list"], false},
		{"admin marker with a malformed target", malformedAdmin, false},
		{"admin-marked cursor with k out of range", mint["topic_owners"](t, func(f topicCursorFields) { *f.k = 0 }), false},
		{"untagged payload", toks["topic_owners_untagged"], false},
		{"unowned tag", toks["topic_owners_unowned"], false},
		{"query cursor", queryTok, false},
		{"empty", "", false},
		{"not base64", "not*valid*base64!", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := core.TopicCursorCarriesAdminMarker(tc.token); got != tc.want {
				t.Errorf("TopicCursorCarriesAdminMarker = %v, want %v", got, tc.want)
			}
		})
	}
}

// searchInvalidCaseCU is one mutation of a search payload only the search
// entry point can refuse: its scope, mode, text, last score, last key and
// position.
type searchInvalidCaseCU struct {
	name   string
	mutate func(p *core.TopicSearchCursor)
}

func searchInvalidCasesCU() []searchInvalidCaseCU {
	over := strings.Repeat("a", core.TopicEmbeddingBound+1)
	nonFinite := func(f float64) func(p *core.TopicSearchCursor) {
		return func(p *core.TopicSearchCursor) { p.LastScoreBits = math.Float64bits(f) }
	}
	cases := []searchInvalidCaseCU{
		{"blank text, empty", func(p *core.TopicSearchCursor) { p.Text = "" }},
		{"blank text, whitespace only", func(p *core.TopicSearchCursor) { p.Text = testkit.TopicSearchTextBlank }},
		{"semantic text over the embedding bound", func(p *core.TopicSearchCursor) {
			p.Mode, p.Text = core.TopicSearchModeSemantic, over
		}},
		{"hybrid text over the embedding bound", func(p *core.TopicSearchCursor) {
			p.Mode, p.Text = core.TopicSearchModeHybrid, over
		}},
		{"every Topic with a Topic number", func(p *core.TopicSearchCursor) { p.AllTopics, p.TopicNumber = true, 3 }},
		{"one Topic with Topic number 0", func(p *core.TopicSearchCursor) { p.AllTopics, p.TopicNumber = false, 0 }},
		{"negative Topic number", func(p *core.TopicSearchCursor) { p.AllTopics, p.TopicNumber = false, -1 }},
		{"negative position", func(p *core.TopicSearchCursor) { p.LastPosition = -1 }},
		{"score NaN", nonFinite(math.NaN())},
		{"score positive infinity", nonFinite(math.Inf(1))},
		{"score negative infinity", nonFinite(math.Inf(-1))},
		{"empty last key", func(p *core.TopicSearchCursor) { p.LastKey = "" }},
	}
	for _, m := range testkit.TopicSearchBadModes {
		cases = append(cases, searchInvalidCaseCU{"mode: " + m.Name, func(p *core.TopicSearchCursor) { p.Mode = m.Mode }})
	}
	return cases
}

// TestCursorCodec_TopicSearchInvalidPayloadRejected pins that the search
// decode entry point rejects, as one malformed cursor (never an operation
// mismatch), the payloads only a search could get wrong: a scope that is
// neither every Topic with number 0 nor one Topic with a number of at least
// 1, a mode that is not a Topic search mode, blank text, semantic or hybrid
// text over the embedding bound, a last score that is not a finite number, an
// empty last key and a negative position. The shared fields are
// TestCursorCodec_TopicInvalidPayloadRejected's. Text that is not valid UTF-8
// is not here: JSON decoding turns such bytes into U+FFFD before the check
// sees them, so no token reaches it (reported to the Engineer).
func TestCursorCodec_TopicSearchInvalidPayloadRejected(t *testing.T) {
	mint := func(mutate func(p *core.TopicSearchCursor)) string {
		p := topicCursorSampleSearch(topicCursorOwnerBinding())
		mutate(p)
		tok, err := core.EncodeTopicSearchCursor(p)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	check := func(t *testing.T, tok string) {
		t.Helper()
		p, err := core.DecodeTopicSearchCursor(tok)
		if p != nil {
			t.Errorf("payload returned for an invalid cursor: %+v", p)
		}
		var payload any
		if p != nil {
			payload = p
		}
		assertCursorDecodeError(t, payload, err, core.CursorErrMalformed)
		if errors.Is(err, core.ErrCursorOperation) {
			t.Errorf("an invalid payload must not read as an operation mismatch: %v", err)
		}
	}
	for _, tc := range searchInvalidCasesCU() {
		t.Run(tc.name, func(t *testing.T) { check(t, mint(tc.mutate)) })
	}
}

// TestCursorCodec_TopicSearchAcceptsASpentBudget pins that the search decode
// accepts a delivered count equal to max_total (the chain's last page, not an
// error), for an owner's cursor and admin's, byte for byte through a
// re-encode. A real chain's cursor is decoded, set to the spent budget and
// re-encoded; the empty final page it earns is test ..._SpentBudgetCursor's.
func TestCursorCodec_TopicSearchAcceptsASpentBudget(t *testing.T) {
	e := newSearchEnvTQ(t)
	for _, who := range []string{"bot", "admin"} {
		t.Run(who, func(t *testing.T) {
			tok := searchCursorTE(t, e, who, func(c *core.TopicSearchCursor) { c.Delivered = c.MaxTotal })
			got, err := core.DecodeTopicSearchCursor(tok)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.Delivered != got.MaxTotal || got.MaxTotal < 1 {
				t.Errorf("delivered %d, max_total %d, want them equal and at least 1", got.Delivered, got.MaxTotal)
			}
			if again, err := core.EncodeTopicSearchCursor(got); err != nil || again != tok {
				t.Errorf("re-encoding differs: %q (%v), want %q", again, err, tok)
			}
		})
	}
}

// TestCursorCodec_TopicSearchRefusedByCore pins that core's search maps every
// payload the decode entry point refuses, shared fields and search-only
// fields alike, to the one invalid-cursor error, for a bot and for admin on
// both core forms (never the missing-owner refusal, never an embedder-down
// refusal, though a semantic or hybrid cursor is otherwise subject to it).
func TestCursorCodec_TopicSearchRefusedByCore(t *testing.T) {
	e := newSearchEnvTQ(t)
	type refused struct {
		name string
		tok  func(t *testing.T, who string) string
	}
	rows := []refused{{"fetch cursor", func(t *testing.T, _ string) string {
		return fetchCursorToken(t, sampleFetchCursor())
	}}}
	mutated := func(mutate func(p *core.TopicSearchCursor)) func(t *testing.T, who string) string {
		return func(t *testing.T, who string) string { return searchCursorTE(t, e, who, mutate) }
	}
	for _, tc := range searchInvalidCasesCU() {
		rows = append(rows, refused{tc.name, mutated(tc.mutate)})
	}
	for _, tc := range topicCursorSharedInvalidCases() {
		if len(tc.ops) > 0 && !slices.Contains(tc.ops, "topic_search") {
			continue
		}
		rows = append(rows, refused{tc.name, mutated(func(p *core.TopicSearchCursor) { tc.mutate(topicCursorSearchFields(p)) })})
	}
	for _, f := range searchFormsTQ {
		for _, who := range []string{"bot", "admin"} {
			for _, row := range rows {
				t.Run(f.name+"/"+who+"/"+row.name, func(t *testing.T) {
					r := core.TopicSearchRequest{
						TopicRequest:    core.TopicRequest{Caller: e.baseTE(t, who).Caller},
						TopicPageParams: core.TopicPageParams{Cursor: row.tok(t, who), CursorSupplied: true},
					}
					res, err := f.call(e, r)
					assertReadRefusedTE(t, row.name, res, err, core.ErrTopicCursorInvalid, submittedSearchTE(r), e.fx.secrets.admin, e.fx.secrets.wrong)
				})
			}
		}
	}
}

// TestCursorCodec_TopicSearchBinding pins who may continue a search chain
// through core's search, on both forms: a bot its own cursor and admin an
// admin cursor; another bot's cursor, a bot-issued cursor at admin and a
// malformed admin-marked cursor are the invalid-cursor text byte for byte
// (admin never meets the missing-owner refusal); a non-admin presenting a
// well-formed admin cursor, of the search tag or any other Topic tag, is
// refused as a non-admin.
func TestCursorCodec_TopicSearchBinding(t *testing.T) {
	e := newSearchEnvTQ(t)
	adminGet, err := core.EncodeTopicGetCursor(topicCursorSampleGet(topicCursorAdminTargetBinding()))
	if err != nil {
		t.Fatal(err)
	}
	rows := []struct {
		name   string
		presen string
		cursor func(t *testing.T) string
		want   *core.TopicError
	}{
		{"a bot continues its own cursor", "bot", func(t *testing.T) string { return searchCursorTE(t, e, "bot", nil) }, nil},
		{"admin continues an admin cursor", "admin", func(t *testing.T) string { return searchCursorTE(t, e, "admin", nil) }, nil},
		{"a bot presents the other bot's cursor", "other bot", func(t *testing.T) string { return searchCursorTE(t, e, "bot", nil) }, core.ErrTopicCursorInvalid},
		{"admin presents a bot-issued cursor", "admin", func(t *testing.T) string { return searchCursorTE(t, e, "bot", nil) }, core.ErrTopicCursorInvalid},
		{"a bot presents an admin search cursor", "bot", func(t *testing.T) string { return searchCursorTE(t, e, "admin", nil) }, core.ErrTopicAdminCallerRequired},
		{"the other bot presents an admin search cursor", "other bot", func(t *testing.T) string { return searchCursorTE(t, e, "admin", nil) }, core.ErrTopicAdminCallerRequired},
		{"a bot presents an admin get cursor", "bot", func(*testing.T) string { return adminGet }, core.ErrTopicAdminCallerRequired},
		{"a bot presents a malformed admin-marked search cursor", "bot", func(t *testing.T) string {
			return searchCursorTE(t, e, "bot", func(c *core.TopicSearchCursor) {
				c.TopicCursorBinding = core.TopicCursorBinding{Admin: true, Target: "no-separator"}
			})
		}, core.ErrTopicCursorInvalid},
		{"a bot presents a cursor naming no owner", "bot", func(t *testing.T) string {
			return searchCursorTE(t, e, "bot", func(c *core.TopicSearchCursor) { c.TopicCursorBinding = core.TopicCursorBinding{} })
		}, core.ErrTopicCursorInvalid},
	}
	for _, f := range searchFormsTQ {
		for _, row := range rows {
			t.Run(f.name+"/"+row.name, func(t *testing.T) {
				var r core.TopicSearchRequest
				switch row.presen {
				case "other bot":
					r = cursorReqTQ(e.other, row.cursor(t))
				default:
					r = core.TopicSearchRequest{
						TopicRequest:    core.TopicRequest{Caller: e.baseTE(t, row.presen).Caller},
						TopicPageParams: core.TopicPageParams{Cursor: row.cursor(t), CursorSupplied: true},
					}
				}
				res, err := f.call(e, r)
				if row.want == nil {
					if err != nil {
						t.Fatalf("refused: %v", err)
					}
					if len(res.Results) == 0 {
						t.Errorf("the continued chain returned no page: %+v", res)
					}
					return
				}
				assertReadRefusedTE(t, row.name, res, err, row.want, submittedSearchTE(r), e.fx.secrets.admin, e.fx.secrets.wrong)
			})
		}
	}
}

// The additive filter leaves unfiltered v1 payloads unchanged, and legacy
// payloads with no field decode to the unfiltered mode.
func TestCursorCodec_MembershipHumansOnlyLegacy(t *testing.T) {
	p := sampleConversationMembersCursor()
	p.HumansOnly = false
	tok, err := core.EncodeConversationMembersCursor(p)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(cursorWireBody(t, tok), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["HumansOnly"]; ok {
		t.Fatal("false filter must not add a cursor field")
	}
	// Build the legacy body independently of the current cursor type.
	legacy := cursorV1Token(t, struct {
		Op                     core.CursorOp
		Conversation           string
		K, MaxTotal, Delivered int
		After                  string
	}{core.CursorOpConversationMembers, p.Conversation, p.K, p.MaxTotal, p.Delivered, p.After})
	got, err := core.DecodeConversationMembersCursor(legacy)
	if err != nil || !reflect.DeepEqual(got, p) {
		t.Fatalf("legacy decode = %+v, %v; want %+v", got, err, p)
	}
}
