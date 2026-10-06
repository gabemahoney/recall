package core_test

// Cursor codec unit tests (t3.o7w.4z.ez.ae, t3.4oh.6b.yp.eo). The codec
// boundary of every cursor-bearing operation — query (EncodeCursor /
// DecodeCursor) and poster list (EncodePosterListCursor /
// DecodePosterListCursor). Cover:
//   - decode(encode(payload)) is field-identical for both operations,
//     including nanosecond ReferenceTime and Delivered (query) and every
//     frozen filter, k, max_total, delivered count and last poster ID
//     (poster list);
//   - a token minted in this process decodes, and re-encodes
//     byte-identically, in a fresh process of the test binary (restart
//     survival, no hidden in-process state);
//   - output uses only the URL-safe base64 alphabet, no `=` padding;
//   - every failure mode returns a *CursorError (errors.As-detectable)
//     whose message carries the re-issue guidance, none panic, and
//     errors.Is(err, ErrCursor) holds — at both decode entry points;
//   - operation binding (SR-8.8): each decode entry point rejects
//     another operation's token (and an untagged token, for the poster
//     list) as CursorErrMalformed wrapping ErrCursorOperation, and the
//     poster-list entry point rejects payloads no page could have issued;
//   - pre-feature query cursors (SR-8.8, SR-17): a pre-request-id body
//     and tokens minted by the 237ea59 encoder (no operation marker)
//     decode as query cursors, and today's encoder reproduces the
//     237ea59 bytes exactly;
//   - no payload carries visibility or caller data (SR-12.5): the wire
//     keys of both payloads are a closed set.
//
// Not here: cross-operation rejection through the CLI and MCP surfaces
// (a later Task), and poster-list chains through core.PosterList (the
// poster read tests).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// samplePayloadRequestID is the request-id the round-trip fixture pins.
// It is a canonical lowercase RFC 4122 v4 UUID (the shape core.newRequestID
// mints, SR-2.1) — NOT corpus data (no channel/author/external-id/text
// fragment), so it lives inline here rather than in testkit: the request-id
// is chain-identity metadata, outside the SR-10.1 corpus-literal deny-set.
const samplePayloadRequestID = "3f2a1c8e-9b47-4d61-a2f0-1e5c7b90d834"

// cursorReIssueGuidance is the stable substring every decode failure carries.
const cursorReIssueGuidance = "re-issue the query from page 1"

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

// cursorBoolPtr returns a pointer to b, for the poster list's tri-state bot
// filter.
func cursorBoolPtr(b bool) *bool { return &b }

// samplePosterListCursor returns a poster-list payload with every field
// set to a non-zero value, so a dropped or mis-tagged field shows up as
// a diff. Instances and poster IDs are the testkit contract
// placeholders (REQ-0, SR-10.1).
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
	// RequestID (SR-2.1/2.2): round-tripped verbatim alongside every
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
	for name, tok := range map[string]string{"query": queryTok, "poster list": posterTok} {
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

// cursorChildResult is the child's report: the decoded payload as JSON
// and the token re-encoded from it.
type cursorChildResult struct {
	Decoded   json.RawMessage
	Reencoded string
	Err       string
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
// parent's token. Covered for both operations; the poster-list cases
// span every filter shape.
func TestCursorCodec_FreshProcessDecode(t *testing.T) {
	if tok := os.Getenv(cursorChildTokenEnv); tok != "" {
		runCursorChild(tok, os.Getenv(cursorChildOpEnv))
		return
	}

	type freshCase struct {
		name, op, token string
		// check compares the child's decoded JSON with the input.
		check func(t *testing.T, decoded []byte)
	}
	queryIn := samplePayload()
	queryTok, err := core.EncodeCursor(queryIn)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	cases := []freshCase{{
		name: "query", op: "query", token: queryTok,
		check: func(t *testing.T, decoded []byte) {
			var got core.CursorPayload
			if err := json.Unmarshal(decoded, &got); err != nil {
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
	for _, pc := range posterListCursorCases() {
		in := pc.in
		tok, err := core.EncodePosterListCursor(in)
		if err != nil {
			t.Fatalf("EncodePosterListCursor(%s): %v", pc.name, err)
		}
		cases = append(cases, freshCase{
			name: "poster list/" + pc.name, op: "poster_list", token: tok,
			check: func(t *testing.T, decoded []byte) {
				var got core.PosterListCursor
				if err := json.Unmarshal(decoded, &got); err != nil {
					t.Fatalf("unmarshal child payload: %v", err)
				}
				if !reflect.DeepEqual(&got, in) {
					t.Errorf("fresh-process decode drift:\ngot  %s\nwant %s",
						fmtPosterListCursor(&got), fmtPosterListCursor(in))
				}
			},
		})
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
			tc.check(t, res.Decoded)
		})
	}
}

// TestCursorCodec_NilPayloadEncodeErrs pins that both encoders reject a
// nil pointer with a plain error (not a *CursorError — the CursorError
// class is decode-side) and do not panic.
func TestCursorCodec_NilPayloadEncodeErrs(t *testing.T) {
	encoders := map[string]func() (string, error){
		"query":       func() (string, error) { return core.EncodeCursor(nil) },
		"poster list": func() (string, error) { return core.EncodePosterListCursor(nil) },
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
	}
}

// assertCursorDecodeError checks the shared shape of every decode-side
// failure: no payload, a *CursorError of the wanted kind, the re-issue
// guidance, errors.Is(ErrCursor). It returns the *CursorError for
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
// failure mode, at BOTH decode entry points (query and poster list):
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
// codec (SR-8.8): a decode entry point accepts only its own operation's
// tokens. A poster-list token at the query entry point, a query token
// (today's or a 237ea59 one) at the poster-list entry point, a tag no
// operation owns at either, and an untagged poster-list-shaped payload
// at the poster-list entry point all fail as a CursorErrMalformed
// *CursorError wrapping ErrCursorOperation, with the same re-issue
// message whichever operation decoded it.
func TestCursorCodec_CrossOperationRejected(t *testing.T) {
	posterTok, err := core.EncodePosterListCursor(samplePosterListCursor())
	if err != nil {
		t.Fatalf("EncodePosterListCursor: %v", err)
	}
	queryTok, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	// A tag no operation owns, on an otherwise valid payload of each
	// shape: a future operation's cursor.
	type taggedQuery struct {
		Op string
		core.CursorPayload
	}
	type taggedPosterList struct {
		Op string
		core.PosterListCursor
	}
	const unownedOp = "conversation_members"
	futureOnQuery := cursorV1Token(t, taggedQuery{Op: unownedOp, CursorPayload: *samplePayload()})
	futureOnPoster := cursorV1Token(t, taggedPosterList{Op: unownedOp, PosterListCursor: *samplePosterListCursor()})
	// A poster-list payload with no tag: valid in every field, so only
	// the missing tag can reject it.
	untaggedPoster := cursorV1Token(t, samplePosterListCursor())

	cases := []struct {
		name   string
		decode string // "query" or "poster_list"
		token  string
	}{
		{"poster-list token at query decode", "query", posterTok},
		{"query token at poster-list decode", "poster_list", queryTok},
		{"237ea59 query token at poster-list decode", "poster_list", golden237ea59Cursors()[0].token},
		{"unowned tag on a query payload at query decode", "query", futureOnQuery},
		{"unowned tag on a poster-list payload at poster-list decode", "poster_list", futureOnPoster},
		{"untagged poster-list payload at poster-list decode", "poster_list", untaggedPoster},
	}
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

// TestCursorCodec_PosterListInvalidPayloadRejected pins that the
// poster-list entry point rejects a correctly tagged payload that no
// poster-list page could have issued — k outside 1..MaxK, a budget
// below 1, a delivered count outside 0..budget-1, an empty position —
// as a malformed cursor with the re-issue guidance (not as an
// operation mismatch). The accepted boundaries are in the round-trip
// table.
func TestCursorCodec_PosterListInvalidPayloadRejected(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(p *core.PosterListCursor)
	}{
		{"k 0", func(p *core.PosterListCursor) { p.K = 0 }},
		{"k above MaxK", func(p *core.PosterListCursor) { p.K = core.MaxK + 1 }},
		{"budget 0", func(p *core.PosterListCursor) { p.MaxTotal = 0; p.Delivered = 0 }},
		{"delivered negative", func(p *core.PosterListCursor) { p.Delivered = -1 }},
		{"delivered equals budget", func(p *core.PosterListCursor) { p.Delivered = p.MaxTotal }},
		{"empty position", func(p *core.PosterListCursor) { p.After = "" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := samplePosterListCursor()
			tc.mutate(in)
			tok, err := core.EncodePosterListCursor(in)
			if err != nil {
				t.Fatalf("EncodePosterListCursor: %v", err)
			}
			p, err := core.DecodePosterListCursor(tok)
			var got any
			if p != nil {
				got = p
			}
			cerr := assertCursorDecodeError(t, got, err, core.CursorErrMalformed)
			if errors.Is(err, core.ErrCursorOperation) {
				t.Errorf("an invalid poster-list payload must not read as an operation mismatch: %v", err)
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
// carry no operation marker. The ranked case sets every field, the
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
// existed (pagination.go / cursor.go version-byte rule; SR-8.8, SR-17).
// The version byte stays 0x01 and the current decoder accepts them with
// no error:
//   - pre-request-id: a body with no RequestID key decodes with an empty
//     RequestID (the omitempty zero value);
//   - pre-operation-tag (237ea59): tokens with no "Op" key decode as
//     query cursors with every field identical to the payload they were
//     minted from, and today's EncodeCursor of that payload reproduces
//     the 237ea59 token byte for byte (no "Op" key is written).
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

			minted, err := core.EncodeCursor(g.in)
			if err != nil {
				t.Fatalf("EncodeCursor: %v", err)
			}
			if minted != g.token {
				t.Errorf("query cursor bytes changed since 237ea59:\ngot  %s\nwant %s",
					cursorWireBody(t, minted), cursorWireBody(t, g.token))
			}
		})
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

// TestCursorCodec_PayloadKeysCarryNoCallerData pins SR-12.5 and the
// payload shapes at the wire: with every field populated, each payload
// object has exactly the listed keys — chain parameters and position,
// never visibility, caller identity or any other per-caller data — so a
// field added to either payload has to be added here deliberately. The
// query payload carries no "Op" key; the poster-list payload leads with
// its "poster_list" tag.
func TestCursorCodec_PayloadKeysCarryNoCallerData(t *testing.T) {
	queryTok, err := core.EncodeCursor(golden237ea59Cursors()[0].in)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	var query struct {
		Query struct {
			Filter json.RawMessage
		}
		Position json.RawMessage
	}
	queryBody := cursorWireBody(t, queryTok)
	if err := json.Unmarshal(queryBody, &query); err != nil {
		t.Fatalf("unmarshal query body: %v", err)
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

	cases := []struct {
		name string
		obj  []byte
		want []string
	}{
		{"query payload", queryBody, []string{"Delivered", "Position", "Query", "ReferenceTime", "RequestID"}},
		{"query.Query", queryObj["Query"], []string{"Filter", "HalfLifeDays", "K", "MaxTotal", "Mode", "Text"}},
		{"query.Query.Filter", query.Query.Filter, []string{"After", "Author", "Before", "Pairs", "Scope", "Source"}},
		{"query.Position", query.Position, []string{"ItemID", "SortKey", "Timestamp"}},
		{"poster-list payload", posterBody, []string{"After", "Bot", "Delivered", "IncludeGone", "K", "MaxTotal", "Op", "Source"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := cursorSortedKeys(t, tc.obj); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("wire keys:\ngot  %v\nwant %v\nbody=%s", got, tc.want, tc.obj)
			}
		})
	}

	keys := cursorObjectKeys(t, posterBody)
	if keys[0] != "Op" {
		t.Errorf("poster-list payload does not lead with its operation tag: keys %v", keys)
	}
	var tag struct{ Op string }
	if err := json.Unmarshal(posterBody, &tag); err != nil {
		t.Fatalf("unmarshal poster-list tag: %v", err)
	}
	if tag.Op != string(core.CursorOpPosterList) || tag.Op == "" {
		t.Errorf("poster-list tag: got %q want %q", tag.Op, core.CursorOpPosterList)
	}
}
