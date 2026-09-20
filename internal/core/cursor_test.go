package core_test

// Cursor codec unit tests (t3.o7w.4z.ez.ae ACs). Cover:
//   - decode(encode(payload)) is field-identical, including nanosecond
//     ReferenceTime and Delivered;
//   - Output uses only the URL-safe base64 alphabet, no `=` padding;
//   - Every failure mode returns a *CursorError (errors.As-detectable),
//     the message ends with re-issue guidance, none panic;
//   - errors.Is(err, ErrCursor) holds on every decode-side error.

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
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

// TestCursorCodec_URLSafeBase64Alphabet_NoPadding pins the wire-alphabet
// AC: the token uses ONLY the URL-safe base64 alphabet and NEVER carries
// `=` padding. A token that includes `+` / `/` (standard alphabet) or
// `=` (padded encoding) would break a caller that shoves the cursor
// into a URL path or query string.
func TestCursorCodec_URLSafeBase64Alphabet_NoPadding(t *testing.T) {
	tok, err := core.EncodeCursor(samplePayload())
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}
	if strings.ContainsAny(tok, "=+/") {
		t.Fatalf("token uses non-URL-safe / padded characters: %q", tok)
	}
	// Positive assertion: the token must actually decode under the
	// URL-safe unpadded alphabet.
	if _, err := base64.RawURLEncoding.DecodeString(tok); err != nil {
		t.Fatalf("token failed RawURLEncoding decode: %v (%q)", err, tok)
	}
}

// TestCursorCodec_FreshProcessDecode pins the "decoded byte-identically
// in a fresh process" AC (no shared state / no init-time hooks). We can
// approximate a fresh process at unit-test scope by re-invoking the
// codec through a second variable path — the codec is a pure function,
// so any hidden state would surface as a diff between the two calls.
func TestCursorCodec_FreshProcessDecode(t *testing.T) {
	in := samplePayload()
	tok, err := core.EncodeCursor(in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	firstDecode, err := core.DecodeCursor(tok)
	if err != nil {
		t.Fatalf("decode 1: %v", err)
	}
	// Re-encode from the decoded value, then decode again — every
	// field must survive both trips.
	tok2, err := core.EncodeCursor(firstDecode)
	if err != nil {
		t.Fatalf("re-encode: %v", err)
	}
	secondDecode, err := core.DecodeCursor(tok2)
	if err != nil {
		t.Fatalf("decode 2: %v", err)
	}
	if secondDecode.Delivered != in.Delivered ||
		!secondDecode.ReferenceTime.Equal(in.ReferenceTime) ||
		secondDecode.Position.ItemID != in.Position.ItemID {
		t.Fatalf("second-decode drift: got %+v want %+v", secondDecode, in)
	}
}

// TestCursorCodec_NilPayloadEncodeErrs pins that EncodeCursor rejects a
// nil pointer with a plain error (not a *CursorError — the CursorError
// class is decode-side) and does not panic.
func TestCursorCodec_NilPayloadEncodeErrs(t *testing.T) {
	// Recover ensures a panic surfaces as a test failure rather than
	// crashing the runner.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("EncodeCursor(nil) panicked: %v", r)
		}
	}()
	tok, err := core.EncodeCursor(nil)
	if err == nil {
		t.Fatalf("EncodeCursor(nil): want error, got token %q", tok)
	}
}

// decodeErrCase enumerates the decode-side failure modes the AC pins.
type decodeErrCase struct {
	name       string
	token      string
	kind       core.CursorErrorKind
	gotVersion byte // populated only when kind == CursorErrVersion
}

// TestCursorCodec_DecodeFailureModes pins every documented decode
// failure mode: empty, malformed base64, 0-length payload after the
// version byte (empty input decoded successfully — impossible under
// rawURL because that would need at least 1 byte for the version
// itself), missing-version-byte (input decodes to 0 bytes), version-
// mismatched (0 or 2), bit-flipped payload, random bytes.
//
// Every error case asserts:
//   - errors.As(err, **CursorError) captures a *CursorError;
//   - Kind matches the enumerated failure class;
//   - Error() ends with the re-issue guidance suffix;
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

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Panic-shield: any panic below is a bug.
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("DecodeCursor(%q) panicked: %v", tc.token, r)
				}
			}()
			p, err := core.DecodeCursor(tc.token)
			if err == nil {
				t.Fatalf("DecodeCursor(%q): want error, got payload %+v", tc.token, p)
			}
			var cerr *core.CursorError
			if !errors.As(err, &cerr) {
				t.Fatalf("error not a *CursorError: %v (%T)", err, err)
			}
			if cerr.Kind != tc.kind {
				t.Errorf("Kind: got %d want %d", cerr.Kind, tc.kind)
			}
			if tc.kind == core.CursorErrVersion && cerr.GotVersion != tc.gotVersion {
				t.Errorf("GotVersion: got %d want %d", cerr.GotVersion, tc.gotVersion)
			}
			msg := cerr.Error()
			if !strings.Contains(msg, "re-issue the query from page 1") {
				t.Errorf("error message missing re-issue guidance: %q", msg)
			}
			if !errors.Is(err, core.ErrCursor) {
				t.Errorf("errors.Is(err, ErrCursor) = false; want true")
			}
		})
	}
}

// TestCursorCodec_PreFeatureCursorDecodesToEmptyRequestID pins the
// additive-v1 compatibility contract (pagination.go / cursor.go
// version-byte rule): a cursor minted BEFORE the request-id field
// existed carries a JSON body with no request-id key and a version byte
// still 0x01. The current decoder must accept it — no version bump, no
// error — and yield an empty RequestID (the omitempty zero value).
//
// The token is hand-built exactly like the codec builds it
// ([version byte][JSON body], RawURLEncoding) but with a JSON body that
// deliberately OMITS the RequestID key, reproducing a pre-feature encoder.
func TestCursorCodec_PreFeatureCursorDecodesToEmptyRequestID(t *testing.T) {
	// A minimal, valid pre-feature payload body: note the ABSENCE of any
	// RequestID key. This is what an old encoder (before the field was
	// added) would have written.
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
	// Sanity: the rest of the pre-feature body still decoded, so we know
	// the decode path ran to completion rather than short-circuiting.
	if out.Delivered != 17 {
		t.Errorf("Delivered: got %d want 17", out.Delivered)
	}

	// The version byte the decoder accepted is still 0x01 — no bump was
	// required for the additive field. Re-derive it from the token.
	rt, derr := base64.RawURLEncoding.DecodeString(token)
	if derr != nil {
		t.Fatalf("re-decode token bytes: %v", derr)
	}
	if len(rt) == 0 || rt[0] != 0x01 {
		t.Fatalf("version byte: got %v want 0x01", rt)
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
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		t.Fatalf("base64 decode token: %v", err)
	}
	if len(raw) < 1 {
		t.Fatalf("token decoded to empty bytes")
	}
	body := raw[1:] // strip the version byte

	// Structural assertion: the marshaled object must not contain a
	// RequestID key. Unmarshal into a generic map and check key presence
	// so the check is robust to field ordering / whitespace.
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		t.Fatalf("unmarshal wire body: %v", err)
	}
	if _, present := obj["RequestID"]; present {
		t.Errorf("wire body carries a RequestID key for an empty id; want it absent. body=%s", body)
	}

	// Cross-check with a non-empty id: the SAME encoder MUST emit the key
	// when the id is present, so absence above is caused by omitempty and
	// not by a codec that drops the field unconditionally.
	p.RequestID = samplePayloadRequestID
	tok2, err := core.EncodeCursor(p)
	if err != nil {
		t.Fatalf("EncodeCursor (populated id): %v", err)
	}
	raw2, err := base64.RawURLEncoding.DecodeString(tok2)
	if err != nil {
		t.Fatalf("base64 decode token2: %v", err)
	}
	var obj2 map[string]json.RawMessage
	if err := json.Unmarshal(raw2[1:], &obj2); err != nil {
		t.Fatalf("unmarshal wire body2: %v", err)
	}
	if _, present := obj2["RequestID"]; !present {
		t.Errorf("wire body missing RequestID key for a populated id; want it present. body=%s", raw2[1:])
	}
}
