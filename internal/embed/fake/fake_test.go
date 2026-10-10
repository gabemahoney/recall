// Tests: deterministic fake embedder (t3.o7w.cc.v8.vj part 1).
//
// These tests pin the fake's CONTRACT — not its internals — so a
// future redesign that preserves the contract does not require test
// changes, and a redesign that BREAKS the contract fails loudly here
// rather than downstream in ranking suites. Every semantic-ranking
// test in E3–E6 leans on the properties this file asserts.
//
// It also pins the paused-file seam (EnvFakePausedFile, b.6d6), the
// signal acceptance tests wait on to know an Embed call is held by the
// pause, and the no-truncation controls (t3.f43.u8.j3.cw): the input
// byte limit, failure injection and its release, and the call log's
// no-truncation flag.
package fake

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// smallConceptTable builds a tiny fixed ConceptTable used by tests
// in this file. The specific concept set does not matter — the tests
// assert properties (determinism, dimension, finiteness) that hold
// for any well-formed table. Kept small so a table validation error
// surfaces here rather than dragging in the whole testkit table.
func smallConceptTable(t *testing.T) *ConceptTable {
	t.Helper()
	tbl, err := NewConceptTable(map[string][]string{
		"animal":    {"dog", "cat", "bird"},
		"vehicle":   {"car", "truck", "plane"},
		"structure": {"house", "bridge", "tower"},
	})
	if err != nil {
		t.Fatalf("NewConceptTable: %v", err)
	}
	return tbl
}

// TestEmbedder_ImplementsCoreInterface is a compile-time-flavored
// runtime assertion. The var _ line in fake.go already guarantees
// this at build time; keeping it in the test file makes the
// interface pin visible to anyone reading the test surface.
func TestEmbedder_ImplementsCoreInterface(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var _ core.Embedder = e
}

// TestEmbedOne_DeterministicAcrossCalls verifies successive calls on
// the same instance yield bit-identical vectors. No wall-clock, no
// map iteration order, no allocation-address dependence.
func TestEmbedOne_DeterministicAcrossCalls(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	const text = "the quick brown dog jumps"
	first, err := e.EmbedOne(ctx, text)
	if err != nil {
		t.Fatalf("EmbedOne(1): %v", err)
	}
	for i := 0; i < 25; i++ {
		got, err := e.EmbedOne(ctx, text)
		if err != nil {
			t.Fatalf("EmbedOne(%d): %v", i, err)
		}
		assertBitIdentical(t, first, got)
	}
}

// TestEmbedOne_DeterministicAcrossFreshInstances is the second
// determinism assertion: a fresh instance built from an
// equivalently-constructed concept table produces the same vector
// for the same input. Together with the across-calls test, this
// rules out per-instance state (a hidden counter, an
// allocation-address-derived seed, etc.).
func TestEmbedOne_DeterministicAcrossFreshInstances(t *testing.T) {
	ctx := context.Background()
	texts := []string{
		"a dog barks near the bridge",
		"the plane and the tower",
		"nothing here about known concepts today",
	}
	a, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New(a): %v", err)
	}
	b, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New(b): %v", err)
	}
	for _, txt := range texts {
		va, err := a.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("a.EmbedOne(%q): %v", txt, err)
		}
		vb, err := b.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("b.EmbedOne(%q): %v", txt, err)
		}
		assertBitIdentical(t, va, vb)
	}
}

// TestEmbed_MatchesEmbedOne verifies the batch path yields byte-
// identical rows to the query hot-path shape. That's how downstream
// code assumes a batched ingest and a single-query embed compare
// equal for the same text.
func TestEmbed_MatchesEmbedOne(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	texts := []string{"a cat on a bridge", "trucks and towers", "unknown text"}
	batch, err := e.Embed(ctx, texts)
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(batch) != len(texts) {
		t.Fatalf("Embed returned %d rows, want %d", len(batch), len(texts))
	}
	for i, txt := range texts {
		single, err := e.EmbedOne(ctx, txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		assertBitIdentical(t, single, batch[i])
	}
}

// TestEmbed_PreservesOrder verifies the batch path returns rows in
// the same order the inputs were given. A subtle reordering (e.g.
// alphabetical sort inside the fake) would silently break rankers.
func TestEmbed_PreservesOrder(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	texts := []string{"first dog", "second car", "third house"}
	forward, err := e.Embed(ctx, texts)
	if err != nil {
		t.Fatalf("Embed(forward): %v", err)
	}
	// Reversed input → reversed output.
	rev := make([]string, len(texts))
	for i, s := range texts {
		rev[len(texts)-1-i] = s
	}
	backward, err := e.Embed(ctx, rev)
	if err != nil {
		t.Fatalf("Embed(reversed): %v", err)
	}
	for i := range texts {
		assertBitIdentical(t, forward[i], backward[len(texts)-1-i])
	}
}

// TestEmbedOne_DimensionMatchesStoreConstant is the acceptance-
// criterion pin: the fake's dimension is asserted against the
// single source of truth (store.EmbeddingDim), NOT a duplicated
// 1024 literal. If the vec0 schema's dimension ever changes, the
// fake must follow — and this test forces the check to happen in
// one place.
func TestEmbedOne_DimensionMatchesStoreConstant(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	v, err := e.EmbedOne(context.Background(), "any text")
	if err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	if len(v) != store.EmbeddingDim {
		t.Fatalf("dim = %d, want store.EmbeddingDim = %d",
			len(v), store.EmbeddingDim)
	}
}

// TestProbe_ReportsDimensionFromStoreConstant likewise pins the
// probed dimension to the shared constant. Fake.Probe never errors
// (there is no backend), so the assertion is straightforward.
func TestProbe_ReportsDimensionFromStoreConstant(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, err := e.Probe(context.Background())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if got.Dim != store.EmbeddingDim {
		t.Fatalf("Probe.Dim = %d, want %d", got.Dim, store.EmbeddingDim)
	}
	if got.ModelID == "" {
		t.Fatal("Probe.ModelID = \"\", want a stable fake identity")
	}
	// A specific stable identity: unit-tier tests exercise the
	// active-model-ID plumbing under this exact string.
	if got.ModelID != ModelID {
		t.Fatalf("Probe.ModelID = %q, want %q", got.ModelID, ModelID)
	}
}

// TestEmbedOne_Finite asserts every output element is a finite
// float (no NaN, no ±Inf). A single NaN would corrupt a vec0 index
// silently — this is the smoke alarm.
func TestEmbedOne_Finite(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	texts := []string{
		"",  // empty text — only hash component
		" ", // whitespace — no tokens
		"dog",
		"dog cat bird car truck plane house bridge tower",
		"totally unrelated wording without a single concept keyword",
		"Mixed CASE and Punct-uation! and: symbols?",
	}
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		for i, x := range v {
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				t.Fatalf("EmbedOne(%q)[%d] = %v (not finite)", txt, i, x)
			}
		}
	}
}

// TestEmbedOne_NonZero asserts no input embeds to the zero vector.
// The design guarantees this via the hash component; a regression
// (e.g. dropping the hash tail for "unknown" texts) would cause
// texts with no concept matches to collapse to zero and break
// cosine similarity.
func TestEmbedOne_NonZero(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// "empty concept" texts are the interesting case — no basis
	// vector contributes, so only the hash tail keeps them from
	// being zero.
	texts := []string{
		"",
		"nothing here",
		"words that match no concept in the table today",
		"aaaaaaaa",
	}
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		if isZero(v) {
			t.Fatalf("EmbedOne(%q) = zero vector; hash component missing?", txt)
		}
	}
}

// TestEmbedOne_DistinctInputsDistinctVectors asserts different
// inputs produce different vectors — even when they share the same
// concept activation set (the hash tail is the tiebreaker).
func TestEmbedOne_DistinctInputsDistinctVectors(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// Deliberately construct several pairs:
	//   - one concept vs. another concept
	//   - same concept set, different surface text (tie broken by hash)
	//   - no concepts, different surface text (hash-only)
	pairs := [][2]string{
		{"dog", "car"},
		{"dog barks", "dog runs"}, // same concept "animal", different text
		{"random alpha", "random beta"},
		{"", "a"},
	}
	for _, p := range pairs {
		a, err := e.EmbedOne(context.Background(), p[0])
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", p[0], err)
		}
		b, err := e.EmbedOne(context.Background(), p[1])
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", p[1], err)
		}
		if bitIdentical(a, b) {
			t.Fatalf("EmbedOne(%q) == EmbedOne(%q); distinct inputs must yield distinct vectors",
				p[0], p[1])
		}
	}
}

// TestEmbedOne_Normalized verifies the output is L2-normalised
// (norm ≈ 1). Downstream cosine similarity depends on this — the
// vec0 store also stores unit vectors — and a regression that
// dropped the final normalise call would go unnoticed until a
// ranker suite produced surprising numbers.
func TestEmbedOne_Normalized(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	texts := []string{"dog", "no concepts here", "bridge car house"}
	const eps = 1e-5
	for _, txt := range texts {
		v, err := e.EmbedOne(context.Background(), txt)
		if err != nil {
			t.Fatalf("EmbedOne(%q): %v", txt, err)
		}
		var sum float64
		for _, x := range v {
			sum += float64(x) * float64(x)
		}
		if math.Abs(math.Sqrt(sum)-1.0) > eps {
			t.Errorf("EmbedOne(%q) norm = %v, want ≈ 1", txt, math.Sqrt(sum))
		}
	}
}

// TestEmbed_EmptyBatchIsProgrammerError verifies the fake's batch
// path validates its input consistently with the TEI client — an
// empty batch is a programmer error, not a backend error.
func TestEmbed_EmptyBatchIsProgrammerError(t *testing.T) {
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := e.Embed(context.Background(), nil); err == nil {
		t.Fatal("Embed(nil) returned nil error")
	}
}

// TestEmbedOne_NoNetwork asserts nothing about the fake talks to
// the network. There is no backend to speak to, so the strongest
// version of this test is a compile-time property: the fake
// package must not import net/http, net, or net/url. Because we
// cannot easily reflect on imports from a Go test file, we
// approximate by asserting successful calls with the default
// PATH/HTTP_PROXY environment perturbed. Anything that tries to
// reach the network under this configuration will surface as a
// dial failure, but the fake succeeds — so no dial was attempted.
//
// (The one-line grep-audit lives in the package documentation:
// nothing outside internal/embed/tei may speak HTTP for embeddings.)
func TestEmbedOne_NoNetwork(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := e.EmbedOne(context.Background(), "text"); err != nil {
		t.Fatalf("EmbedOne under blocked proxy env: %v — network path suspected", err)
	}
	if _, err := e.Probe(context.Background()); err != nil {
		t.Fatalf("Probe under blocked proxy env: %v — network path suspected", err)
	}
}

// TestNew_NilTable and TestNew_EmptyTable pin the constructor's
// input validation. Errors here are programmer errors, not
// backend errors.
func TestNew_NilTable(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("New(nil) returned nil error")
	}
}

func TestNew_EmptyTable(t *testing.T) {
	// NewConceptTable rejects an empty map, so we reach into the
	// zero value directly.
	if _, err := New(&ConceptTable{}); err == nil {
		t.Fatal("New(empty) returned nil error")
	}
}

// TestEmbed_PausedFile_CreatedOnceWhenACallPauses pins EnvFakePausedFile
// with the pause armed to ignore cancellation, the combination a test
// uses to know an Embed call is held: the call that enters the pause
// creates the file while it is held, a cancel after that does not
// release the call (only the unblock file does), and a later call that
// enters the pause does not create the file again. Runs in a synctest
// bubble, so "still held" is checked after a minute of bubble time, not
// by a wall-clock wait.
func TestEmbed_PausedFile_CreatedOnceWhenACallPauses(t *testing.T) {
	dir := t.TempDir()
	unblock := filepath.Join(dir, "unblock")
	paused := filepath.Join(dir, "paused")
	t.Setenv(EnvFakePauseAfterN, "1")
	t.Setenv(EnvFakeUnblockFile, unblock)
	t.Setenv(EnvFakePauseIgnoresCancel, "1")
	t.Setenv(EnvFakePausedFile, paused)
	texts := []string{"a dog on a bridge"}

	synctest.Test(t, func(t *testing.T) {
		e, err := New(smallConceptTable(t))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := e.Embed(context.Background(), texts); err != nil {
			t.Fatalf("first Embed: %v", err)
		}
		assertNoFile(t, paused, "after the first call, which the pause does not hold")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		held := make(chan error, 1)
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			_, err := e.Embed(ctx, texts)
			held <- err
		}()
		// On an early failure, release the held call so the bubble can end.
		t.Cleanup(func() {
			_ = os.WriteFile(unblock, nil, 0o600)
			<-returned
		})
		synctest.Wait() // the second call is blocked in the pause
		if _, err := os.Stat(paused); err != nil {
			t.Fatalf("paused file while the second call is held: %v; want it created", err)
		}

		cancel()
		time.Sleep(time.Minute) // bubble time; the held call polls throughout
		select {
		case err := <-held:
			t.Fatalf("held call returned (err=%v) after its context was cancelled; want it held until the unblock file exists", err)
		default:
		}
		if err := os.WriteFile(unblock, nil, 0o600); err != nil {
			t.Fatalf("create the unblock file: %v", err)
		}
		if err := <-held; err != nil {
			t.Fatalf("held call after the unblock file appeared: %v; want success", err)
		}

		if err := os.Remove(paused); err != nil {
			t.Fatalf("remove the paused file: %v", err)
		}
		if _, err := e.Embed(context.Background(), texts); err != nil {
			t.Fatalf("third Embed: %v", err)
		}
		assertNoFile(t, paused, "after a later call entered the pause (want it created once per Embedder)")
	})
}

// TestEmbed_PausedFile_NotCreatedWithoutAPause pins that the fake
// creates no paused file when no call enters the pause, and no file at
// all when EnvFakePausedFile is unset. Each case makes three Embed calls,
// then expects the test dir to hold nothing but the unblock file, which
// exists from the start so a call that does pause passes at once
// instead of hanging the test.
func TestEmbed_PausedFile_NotCreatedWithoutAPause(t *testing.T) {
	const calls = 3
	cases := []struct {
		name        string
		pauseAfterN string
		unblockSet  bool // EnvFakeUnblockFile names the (existing) unblock file
		pausedSet   bool // EnvFakePausedFile names a file in the test dir
		failFrom    int  // the first call (1-based) to fail with the wiring error; 0 for none
	}{
		{name: "pause not armed", pauseAfterN: "0", unblockSet: true, pausedSet: true},
		{name: "no call reaches the pause", pauseAfterN: "3", unblockSet: true, pausedSet: true},
		{name: "unblock file unset, so the pausing call fails before the pause", pauseAfterN: "1", pausedSet: true, failFrom: 2},
		{name: "paused file unset", pauseAfterN: "1", unblockSet: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var wantFiles []string
			t.Setenv(EnvFakePauseAfterN, tc.pauseAfterN)
			t.Setenv(EnvFakeUnblockFile, "")
			if tc.unblockSet {
				unblock := filepath.Join(dir, "unblock")
				if err := os.WriteFile(unblock, nil, 0o600); err != nil {
					t.Fatalf("create the unblock file: %v", err)
				}
				t.Setenv(EnvFakeUnblockFile, unblock)
				wantFiles = append(wantFiles, "unblock")
			}
			t.Setenv(EnvFakePausedFile, "")
			if tc.pausedSet {
				t.Setenv(EnvFakePausedFile, filepath.Join(dir, "paused"))
			}

			e, err := New(smallConceptTable(t))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for call := 1; call <= calls; call++ {
				_, err := e.Embed(context.Background(), []string{"a dog on a bridge"})
				switch {
				case tc.failFrom == 0 || call < tc.failFrom:
					if err != nil {
						t.Fatalf("Embed call %d: %v", call, err)
					}
				case err == nil || !strings.Contains(err.Error(), EnvFakeUnblockFile):
					t.Fatalf("Embed call %d: err=%v; want the error naming %s", call, err, EnvFakeUnblockFile)
				}
			}

			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("read the test dir: %v", err)
			}
			var gotFiles []string
			for _, ent := range entries {
				gotFiles = append(gotFiles, ent.Name())
			}
			if !slices.Equal(gotFiles, wantFiles) {
				t.Errorf("files in the test dir after %d calls = %v; want %v (no paused file)", calls, gotFiles, wantFiles)
			}
		})
	}
}

// --- no-truncation controls: input byte limit, failure injection, call-log flag ---

// Named values for the no-truncation tests below. This file cannot
// import testkit (testkit imports this package), so every limit,
// marker and status these tests use is declared once here and
// assertions refer to it by name.
const (
	// testInputByteLimit is the per-input byte limit the limit tests set.
	testInputByteLimit = 32
	// testRefuseMarker and testChargedMarker are the injection markers.
	// Neither occurs in any other input these tests embed.
	testRefuseMarker  = "zqrefusewholezq"
	testChargedMarker = "zqchargedfailzq"
	// statusRefusedWhole is TEI's 422 (Unprocessable Entity), the status
	// of a call refused whole; statusCharged is the status-0 form the TEI
	// client gives a malformed 2xx answer.
	statusRefusedWhole = 422
	statusCharged      = 0
	// wantOp is the Op every Embed and EmbedOne error carries.
	wantOp = "embed"
)

// Inputs for the no-truncation tests. Each is at most
// testInputByteLimit bytes unless its name says otherwise, and none is
// a substring of any error text the fake writes, so the
// no-input-in-error checks cannot pass or fail by chance.
const (
	inputDogBridge   = "a dog on a bridge"
	inputTruckTower  = "trucks near a tower"
	inputHouseRiver  = "a house by the river"
	inputRefuseMark  = "a dog " + testRefuseMarker
	inputChargedMark = "a truck " + testChargedMarker
)

// atLimitInput is exactly testInputByteLimit bytes long.
func atLimitInput() string { return strings.Repeat("q", testInputByteLimit) }

// overLimitInput is one byte longer than testInputByteLimit.
func overLimitInput() string { return strings.Repeat("q", testInputByteLimit+1) }

// multiByteOverLimitInput is over testInputByteLimit in bytes but not in
// runes: every rune is two bytes of UTF-8.
func multiByteOverLimitInput(t *testing.T) string {
	t.Helper()
	s := strings.Repeat("é", testInputByteLimit/2+1)
	if runes := utf8.RuneCountInString(s); runes > testInputByteLimit || len(s) <= testInputByteLimit {
		t.Fatalf("multi-byte input has %d runes and %d bytes; want runes <= %d < bytes",
			runes, len(s), testInputByteLimit)
	}
	return s
}

// TestEmbed_InputByteLimit pins the in-process byte limit
// (SetInputByteLimit): a no-truncation call holding any input longer
// than the limit is refused whole with TEI's 422 and no vectors; a
// no-truncation call at or under it, every call while no limit is set,
// and every call that allows truncation get the vectors a fake with no
// limit gives. Single-input cases run through Embed and EmbedOne.
func TestEmbed_InputByteLimit(t *testing.T) {
	unsetNoTruncationSeams(t)
	ref := newFake(t)
	over := overLimitInput()
	farOver := strings.Repeat("q", 10*testInputByteLimit)
	multiByte := multiByteOverLimitInput(t)
	cases := []struct {
		name        string
		limits      []int // passed to SetInputByteLimit in order; nil for no call
		noTrunc     bool
		texts       []string
		wantRefused bool
	}{
		{name: "no limit set, no-truncation inputs of any length embed", noTrunc: true,
			texts: []string{over, farOver}},
		{name: "limit removed by zero, no-truncation over-limit input embeds",
			limits: []int{testInputByteLimit, 0}, noTrunc: true, texts: []string{over}},
		{name: "limit removed by a negative value, no-truncation over-limit input embeds",
			limits: []int{testInputByteLimit, -testInputByteLimit}, noTrunc: true, texts: []string{over}},
		{name: "no-truncation input exactly at the limit embeds",
			limits: []int{testInputByteLimit}, noTrunc: true, texts: []string{atLimitInput()}},
		{name: "no-truncation batch at or under the limit embeds",
			limits: []int{testInputByteLimit}, noTrunc: true, texts: []string{inputDogBridge, atLimitInput()}},
		{name: "no-truncation input one byte over the limit is refused whole",
			limits: []int{testInputByteLimit}, noTrunc: true, texts: []string{over}, wantRefused: true},
		{name: "no-truncation batch with one input one byte over is refused whole",
			limits: []int{testInputByteLimit}, noTrunc: true,
			texts: []string{inputDogBridge, over, inputTruckTower}, wantRefused: true},
		{name: "no-truncation multi-byte input over by bytes but not runes is refused whole",
			limits: []int{testInputByteLimit}, noTrunc: true, texts: []string{multiByte}, wantRefused: true},
		{name: "plain batch with over-limit inputs embeds as with no limit",
			limits: []int{testInputByteLimit},
			texts:  []string{inputDogBridge, over, multiByte, farOver}},
		{name: "plain over-limit input embeds as with no limit",
			limits: []int{testInputByteLimit}, texts: []string{farOver}},
	}
	for _, tc := range cases {
		for _, viaOne := range viasFor(tc.texts) {
			t.Run(tc.name+"/"+viaName(viaOne), func(t *testing.T) {
				e := newFake(t)
				for _, n := range tc.limits {
					e.SetInputByteLimit(n)
				}
				got, err := embedVia(ctxFor(tc.noTrunc), e, viaOne, tc.texts)
				if tc.wantRefused {
					assertLimitRefusal(t, got, err, tc.texts...)
					return
				}
				assertEmbedded(t, got, err, plainVectors(t, ref, tc.texts, viaOne))
			})
		}
	}
}

// TestEnvSeam_InputByteLimit pins EnvFakeInputByteLimit: a positive
// base-10 integer arms the same limit SetInputByteLimit sets, and an
// unset, malformed or non-positive value leaves the fake with no limit.
func TestEnvSeam_InputByteLimit(t *testing.T) {
	limit := strconv.Itoa(testInputByteLimit)
	cases := []struct {
		name      string
		value     string
		wantLimit bool
	}{
		{name: "positive integer arms the limit", value: limit, wantLimit: true},
		{name: "unset", value: ""},
		{name: "zero", value: "0"},
		{name: "negative", value: "-" + limit},
		{name: "not a number", value: "banana"},
		{name: "hex literal", value: "0x" + strconv.FormatInt(testInputByteLimit, 16)},
		{name: "fractional", value: limit + ".5"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unsetNoTruncationSeams(t)
			ref := newFake(t)
			t.Setenv(EnvFakeInputByteLimit, tc.value)
			e := newFake(t)
			ctx := core.WithNoTruncation(context.Background())

			at := []string{atLimitInput()}
			got, err := e.Embed(ctx, at)
			assertEmbedded(t, got, err, plainVectors(t, ref, at, false))

			over := []string{overLimitInput()}
			got, err = e.Embed(ctx, over)
			if tc.wantLimit {
				assertLimitRefusal(t, got, err, over...)
				return
			}
			assertEmbedded(t, got, err, plainVectors(t, ref, over, false))
		})
	}
}

// TestInjection_InProcess pins both injection kinds armed in process:
// any Embed or EmbedOne call holding an input that contains the armed
// marker fails whole with no vectors, whatever its no-truncation
// choice. The refusal marker gives a 422 *core.BackendRejectedInputError
// ("refused whole"); the charged marker a status-0 one (the TEI
// client's malformed-2xx form), and neither is a
// *core.BackendUnreachableError. A call with no marked input still
// embeds.
func TestInjection_InProcess(t *testing.T) {
	unsetNoTruncationSeams(t)
	ref := newFake(t)
	kinds := []struct {
		name       string
		marker     string
		arm        func(*Embedder, string)
		wantStatus int
	}{
		{name: "refused whole", marker: testRefuseMarker, arm: (*Embedder).ArmRefusal, wantStatus: statusRefusedWhole},
		{name: "charged failure", marker: testChargedMarker, arm: (*Embedder).ArmChargedFailure, wantStatus: statusCharged},
	}
	calls := []struct {
		name   string
		viaOne bool
		texts  func(marker string) []string
	}{
		{name: "Embed with one marked input", texts: func(m string) []string { return []string{inputDogBridge + " " + m} }},
		{name: "EmbedOne with a marked input", viaOne: true, texts: func(m string) []string { return []string{m + " " + inputTruckTower} }},
		{name: "Embed batch mixing marked and unmarked inputs", texts: func(m string) []string {
			return []string{inputDogBridge, inputHouseRiver + " " + m, inputTruckTower}
		}},
	}
	unmarked := []string{inputDogBridge, inputTruckTower}
	for _, kind := range kinds {
		for _, call := range calls {
			for _, noTrunc := range []bool{false, true} {
				t.Run(kind.name+"/"+call.name+"/"+truncName(noTrunc), func(t *testing.T) {
					e := newFake(t)
					kind.arm(e, kind.marker)
					texts := call.texts(kind.marker)
					got, err := embedVia(ctxFor(noTrunc), e, call.viaOne, texts)
					assertRejected(t, got, err, kind.wantStatus, append(texts, kind.marker)...)

					got, err = e.Embed(ctxFor(noTrunc), unmarked)
					assertEmbedded(t, got, err, plainVectors(t, ref, unmarked, false))
				})
			}
		}
	}
}

// TestInjection_CheckOrder pins the order of the new checks: the input
// limit before injection (TEI validates inputs before it answers), and
// the refusal marker before the charged-failure marker.
func TestInjection_CheckOrder(t *testing.T) {
	unsetNoTruncationSeams(t)
	overAndCharged := testChargedMarker + overLimitInput()
	cases := []struct {
		name       string
		noTrunc    bool
		texts      []string
		wantLimit  bool // refused by the input limit
		wantStatus int  // otherwise, the injected status
	}{
		{name: "no-truncation over-limit marked input is refused by the limit",
			noTrunc: true, texts: []string{overAndCharged}, wantLimit: true},
		{name: "plain over-limit marked input gets the injected failure",
			texts: []string{overAndCharged}, wantStatus: statusCharged},
		{name: "input holding both markers is refused whole",
			texts: []string{testChargedMarker + " " + testRefuseMarker}, wantStatus: statusRefusedWhole},
		{name: "batch with a charged-marked input before a refusal-marked one is refused whole",
			noTrunc: true, texts: []string{inputChargedMark, inputRefuseMark}, wantStatus: statusRefusedWhole},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newFake(t)
			e.SetInputByteLimit(testInputByteLimit)
			e.ArmRefusal(testRefuseMarker)
			e.ArmChargedFailure(testChargedMarker)
			got, err := e.Embed(ctxFor(tc.noTrunc), tc.texts)
			unquoted := append(slices.Clone(tc.texts), testRefuseMarker, testChargedMarker)
			if tc.wantLimit {
				assertLimitRefusal(t, got, err, unquoted...)
				return
			}
			assertRejected(t, got, err, tc.wantStatus, unquoted...)
		})
	}
}

// TestInjection_ReleaseInProcess pins the in-process release:
// ReleaseInjection stops both kinds from the next call on, so marked
// inputs get their usual vectors; arming again afterwards re-arms; and
// arming one kind with an empty marker disarms that kind only.
func TestInjection_ReleaseInProcess(t *testing.T) {
	unsetNoTruncationSeams(t)
	ref := newFake(t)
	ctx := context.Background()
	refused := []string{inputRefuseMark}
	charged := []string{inputChargedMark}
	both := []string{inputRefuseMark, inputChargedMark}

	e := newFake(t)
	e.ArmRefusal(testRefuseMarker)
	e.ArmChargedFailure(testChargedMarker)
	got, err := e.Embed(ctx, refused)
	assertRejected(t, got, err, statusRefusedWhole, inputRefuseMark, testRefuseMarker)
	got, err = e.Embed(ctx, charged)
	assertRejected(t, got, err, statusCharged, inputChargedMark, testChargedMarker)

	e.ReleaseInjection()
	got, err = e.Embed(ctx, both)
	assertEmbedded(t, got, err, plainVectors(t, ref, both, false))

	e.ArmChargedFailure(testChargedMarker)
	got, err = e.Embed(ctx, charged)
	assertRejected(t, got, err, statusCharged, inputChargedMark, testChargedMarker)
	got, err = e.Embed(ctx, refused)
	assertEmbedded(t, got, err, plainVectors(t, ref, refused, false))

	e.ArmRefusal(testRefuseMarker)
	e.ArmRefusal("")
	got, err = e.Embed(ctx, refused)
	assertEmbedded(t, got, err, plainVectors(t, ref, refused, false))
	got, err = e.Embed(ctx, charged)
	assertRejected(t, got, err, statusCharged, inputChargedMark, testChargedMarker)

	e.ArmChargedFailure("")
	got, err = e.Embed(ctx, both)
	assertEmbedded(t, got, err, plainVectors(t, ref, both, false))
}

// TestInjection_EnvSeamsAndReleaseFile pins the subprocess form: the
// marker seams arm the same two kinds the in-process methods do, the
// release file's appearance releases both for good (they stay released
// after the file is removed), and while the file exists an in-process
// re-arm is released again on the next call.
func TestInjection_EnvSeamsAndReleaseFile(t *testing.T) {
	unsetNoTruncationSeams(t)
	ref := newFake(t)
	release := filepath.Join(t.TempDir(), "release")
	t.Setenv(EnvFakeRefuseMarker, testRefuseMarker)
	t.Setenv(EnvFakeChargedFailureMarker, testChargedMarker)
	t.Setenv(EnvFakeInjectionReleaseFile, release)
	e := newFake(t)
	both := []string{inputRefuseMark, inputChargedMark}

	for _, noTrunc := range []bool{false, true} {
		ctx := ctxFor(noTrunc)
		got, err := embedVia(ctx, e, true, []string{inputRefuseMark})
		assertRejected(t, got, err, statusRefusedWhole, inputRefuseMark, testRefuseMarker)
		got, err = e.Embed(ctx, []string{inputDogBridge, inputChargedMark})
		assertRejected(t, got, err, statusCharged, inputDogBridge, inputChargedMark, testChargedMarker)
	}
	assertNoFile(t, release, "after armed calls (the fake must not create the release file)")

	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatalf("create the release file: %v", err)
	}
	got, err := e.Embed(context.Background(), both)
	assertEmbedded(t, got, err, plainVectors(t, ref, both, false))

	e.ArmRefusal(testRefuseMarker)
	got, err = embedVia(core.WithNoTruncation(context.Background()), e, true, []string{inputRefuseMark})
	assertEmbedded(t, got, err, plainVectors(t, ref, []string{inputRefuseMark}, true))

	if err := os.Remove(release); err != nil {
		t.Fatalf("remove the release file: %v", err)
	}
	got, err = e.Embed(core.WithNoTruncation(context.Background()), both)
	assertEmbedded(t, got, err, plainVectors(t, ref, both, false))
}

// TestNewSeams_ReadOnceAtNew pins that the new seams are read once, at
// New: setting or clearing one afterwards changes nothing, and a
// marker seam set to the empty string is unset.
func TestNewSeams_ReadOnceAtNew(t *testing.T) {
	dir := t.TempDir()
	existingRelease := filepath.Join(dir, "release")
	if err := os.WriteFile(existingRelease, nil, 0o600); err != nil {
		t.Fatalf("create the release file: %v", err)
	}
	limit := strconv.Itoa(testInputByteLimit)
	const embeds = -1 // wantStatus for a call that must embed
	cases := []struct {
		name       string
		atNew      map[string]string
		afterNew   map[string]string
		noTrunc    bool
		text       string
		wantStatus int
	}{
		{name: "limit set after New has no effect",
			afterNew: map[string]string{EnvFakeInputByteLimit: limit},
			noTrunc:  true, text: overLimitInput(), wantStatus: embeds},
		{name: "limit cleared after New stays armed",
			atNew:    map[string]string{EnvFakeInputByteLimit: limit},
			afterNew: map[string]string{EnvFakeInputByteLimit: ""},
			noTrunc:  true, text: overLimitInput(), wantStatus: statusRefusedWhole},
		{name: "refusal marker set after New has no effect",
			afterNew: map[string]string{EnvFakeRefuseMarker: testRefuseMarker},
			text:     inputRefuseMark, wantStatus: embeds},
		{name: "refusal marker cleared after New stays armed",
			atNew:    map[string]string{EnvFakeRefuseMarker: testRefuseMarker},
			afterNew: map[string]string{EnvFakeRefuseMarker: ""},
			text:     inputRefuseMark, wantStatus: statusRefusedWhole},
		{name: "charged marker set after New has no effect",
			afterNew: map[string]string{EnvFakeChargedFailureMarker: testChargedMarker},
			text:     inputChargedMark, wantStatus: embeds},
		{name: "charged marker cleared after New stays armed",
			atNew:    map[string]string{EnvFakeChargedFailureMarker: testChargedMarker},
			afterNew: map[string]string{EnvFakeChargedFailureMarker: ""},
			text:     inputChargedMark, wantStatus: statusCharged},
		{name: "release file named after New does not release",
			atNew:    map[string]string{EnvFakeRefuseMarker: testRefuseMarker},
			afterNew: map[string]string{EnvFakeInjectionReleaseFile: existingRelease},
			text:     inputRefuseMark, wantStatus: statusRefusedWhole},
		{name: "empty markers are unset",
			atNew: map[string]string{EnvFakeRefuseMarker: "", EnvFakeChargedFailureMarker: ""},
			text:  inputRefuseMark + " " + inputChargedMark, wantStatus: embeds},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unsetNoTruncationSeams(t)
			ref := newFake(t)
			for name, v := range tc.atNew {
				t.Setenv(name, v)
			}
			e := newFake(t)
			for name, v := range tc.afterNew {
				t.Setenv(name, v)
			}
			texts := []string{tc.text}
			got, err := e.Embed(ctxFor(tc.noTrunc), texts)
			if tc.wantStatus == embeds {
				assertEmbedded(t, got, err, plainVectors(t, ref, texts, false))
				return
			}
			assertRejected(t, got, err, tc.wantStatus, tc.text, testRefuseMarker, testChargedMarker)
		})
	}
}

// TestNewSeams_UnsetBehaviourUnchanged pins default-off: with every new
// seam unset, inputs that would trip an armed limit or marker embed
// through Embed and EmbedOne, with or without the no-truncation option,
// to the vectors of a plain call; plain calls write exactly the pre-flag
// call-log lines (raw text and a newline); and the embed and probe
// counters move as before.
func TestNewSeams_UnsetBehaviourUnchanged(t *testing.T) {
	unsetNoTruncationSeams(t)
	ref := newFake(t)
	logPath := filepath.Join(t.TempDir(), "calls.log")
	t.Setenv(EnvFakeCallLogFile, logPath)
	e := newFake(t)
	texts := []string{inputDogBridge, overLimitInput(), multiByteOverLimitInput(t), inputRefuseMark, inputChargedMark}
	want := plainVectors(t, ref, texts, false)

	got, err := e.Embed(context.Background(), texts)
	assertEmbedded(t, got, err, want)
	var wantLog strings.Builder
	for _, s := range texts {
		wantLog.WriteString(s + "\n")
	}
	assertFileContent(t, logPath, wantLog.String())

	calls := int64(1)
	got, err = e.Embed(core.WithNoTruncation(context.Background()), texts)
	assertEmbedded(t, got, err, want)
	calls++
	for i, s := range texts {
		for _, noTrunc := range []bool{false, true} {
			v, err := e.EmbedOne(ctxFor(noTrunc), s)
			assertEmbedded(t, wrapOne(v), err, want[i:i+1])
			calls++
		}
	}
	if n := e.embedCalls.Load(); n != calls {
		t.Errorf("embed counter = %d after %d calls; want %d", n, calls, calls)
	}
	if n := e.probeCalls.Load(); n != 0 {
		t.Errorf("probe counter = %d with no Probe call; want 0", n)
	}
}

// TestCallLog_NoTruncationFlag pins the call log's flag: a plain call
// writes its raw lines unchanged; every physical line a no-truncation
// call writes (an input holding a newline spans two) starts with
// CallLogNoTruncationPrefix and parses back, through ParseCallLogLine,
// to its text with the flag set; and a call refused by the limit or
// failed by either injection kind writes no line.
func TestCallLog_NoTruncationFlag(t *testing.T) {
	unsetNoTruncationSeams(t)
	logPath := filepath.Join(t.TempDir(), "calls.log")
	t.Setenv(EnvFakeCallLogFile, logPath)
	e := newFake(t)
	e.SetInputByteLimit(testInputByteLimit)
	e.ArmRefusal(testRefuseMarker)
	e.ArmChargedFailure(testChargedMarker)
	plain := context.Background()
	noTrunc := core.WithNoTruncation(context.Background())
	const (
		plainMultiLine   = "line one\nline two"
		noTruncMultiLine = "first line\nsecond line"
	)

	mustEmbed := func(ctx context.Context, viaOne bool, texts ...string) {
		t.Helper()
		if _, err := embedVia(ctx, e, viaOne, texts); err != nil {
			t.Fatalf("embed %d input(s): %v; want success", len(texts), err)
		}
	}
	mustFail := func(ctx context.Context, viaOne bool, texts ...string) {
		t.Helper()
		if got, err := embedVia(ctx, e, viaOne, texts); err == nil || got != nil {
			t.Fatalf("embed %d input(s): %d vectors, err=%v; want a refused call", len(texts), len(got), err)
		}
	}
	mustEmbed(plain, false, inputDogBridge, plainMultiLine)
	mustFail(noTrunc, false, inputDogBridge, overLimitInput())
	mustFail(plain, false, inputTruckTower, inputRefuseMark)
	mustFail(noTrunc, true, inputChargedMark)
	mustEmbed(noTrunc, false, inputTruckTower, noTruncMultiLine)
	mustFail(plain, true, inputRefuseMark)
	mustEmbed(noTrunc, true, inputHouseRiver)
	mustEmbed(plain, true, overLimitInput())

	wantLines := []struct {
		text         string
		noTruncation bool
	}{
		{inputDogBridge, false},
		{"line one", false},
		{"line two", false},
		{inputTruckTower, true},
		{"first line", true},
		{"second line", true},
		{inputHouseRiver, true},
		{overLimitInput(), false},
	}
	var wantLog strings.Builder
	for _, l := range wantLines {
		if l.noTruncation {
			wantLog.WriteString(CallLogNoTruncationPrefix)
		}
		wantLog.WriteString(l.text + "\n")
	}
	content := assertFileContent(t, logPath, wantLog.String())

	lines := strings.Split(strings.TrimSuffix(content, "\n"), "\n")
	if len(lines) != len(wantLines) {
		t.Fatalf("call log has %d lines; want %d", len(lines), len(wantLines))
	}
	for i, line := range lines {
		text, flag := ParseCallLogLine(line)
		if text != wantLines[i].text || flag != wantLines[i].noTruncation {
			t.Errorf("ParseCallLogLine(line %d) = (%q, %v); want (%q, %v)",
				i+1, text, flag, wantLines[i].text, wantLines[i].noTruncation)
		}
		if got := strings.HasPrefix(line, CallLogNoTruncationPrefix); got != wantLines[i].noTruncation {
			t.Errorf("line %d starts with CallLogNoTruncationPrefix = %v; want %v", i+1, got, wantLines[i].noTruncation)
		}
	}
}

// TestNewChecks_FailAfterProbeGateFirst is the one interaction case
// with the existing seams: the fail-after-probe gate runs before the
// input limit and injection, so with all three armed an over-limit
// no-truncation call and a marked call still fail with
// *core.BackendUnreachableError, not a rejected-input error. The pause
// and slow gates fail nothing, so no result of theirs can mask or be
// masked by the new checks.
func TestNewChecks_FailAfterProbeGateFirst(t *testing.T) {
	unsetNoTruncationSeams(t)
	t.Setenv(EnvFakeFailAfterProbe, "1")
	t.Setenv(EnvFakeInputByteLimit, strconv.Itoa(testInputByteLimit))
	t.Setenv(EnvFakeRefuseMarker, testRefuseMarker)
	t.Setenv(EnvFakeChargedFailureMarker, testChargedMarker)
	e := newFake(t)
	cases := []struct {
		name    string
		noTrunc bool
		viaOne  bool
		text    string
	}{
		{name: "over-limit no-truncation call", noTrunc: true, text: overLimitInput()},
		{name: "refusal-marked call", viaOne: true, text: inputRefuseMark},
		{name: "charged-marked call", text: inputChargedMark},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := embedVia(ctxFor(tc.noTrunc), e, tc.viaOne, []string{tc.text})
			if got != nil {
				t.Fatalf("got %d vectors; want none", len(got))
			}
			var unreachable *core.BackendUnreachableError
			if !errors.As(err, &unreachable) {
				t.Fatalf("err = %v (%T); want *core.BackendUnreachableError from the fail-after-probe gate", err, err)
			}
			if core.IsBackendRejectedInput(err) {
				t.Fatalf("err = %v; want no *core.BackendRejectedInputError in the chain", err)
			}
		})
	}
}

// --- helpers ---

// unsetNoTruncationSeams clears the seams the no-truncation tests
// control, so a value in the developer's environment cannot leak in.
// Uses t.Setenv, so callers must not be parallel.
func unsetNoTruncationSeams(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		EnvFakeInputByteLimit,
		EnvFakeRefuseMarker,
		EnvFakeChargedFailureMarker,
		EnvFakeInjectionReleaseFile,
		EnvFakeCallLogFile,
	} {
		t.Setenv(name, "")
	}
}

// newFake builds a fake over smallConceptTable from the current env.
func newFake(t *testing.T) *Embedder {
	t.Helper()
	e, err := New(smallConceptTable(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e
}

// ctxFor returns a context carrying core.WithNoTruncation when noTrunc
// is set, else a plain one.
func ctxFor(noTrunc bool) context.Context {
	if noTrunc {
		return core.WithNoTruncation(context.Background())
	}
	return context.Background()
}

// truncName and viaName label subtests.
func truncName(noTrunc bool) string {
	if noTrunc {
		return "no-truncation"
	}
	return "plain"
}

func viaName(viaOne bool) string {
	if viaOne {
		return "EmbedOne"
	}
	return "Embed"
}

// viasFor returns the call shapes a case runs through: Embed always,
// and EmbedOne as well when the case has a single input.
func viasFor(texts []string) []bool {
	if len(texts) == 1 {
		return []bool{false, true}
	}
	return []bool{false}
}

// embedVia makes one call on e: EmbedOne on texts[0] when viaOne, else
// Embed on texts. The vectors come back in Embed's shape, nil when the
// call returned none.
func embedVia(ctx context.Context, e *Embedder, viaOne bool, texts []string) ([][]float32, error) {
	if !viaOne {
		return e.Embed(ctx, texts)
	}
	v, err := e.EmbedOne(ctx, texts[0])
	return wrapOne(v), err
}

// wrapOne puts an EmbedOne vector in Embed's shape; nil stays nil.
func wrapOne(v []float32) [][]float32 {
	if v == nil {
		return nil
	}
	return [][]float32{v}
}

// plainVectors returns the vectors ref gives texts on a plain call
// through the same shape (Embed, or EmbedOne when viaOne). ref must have
// no limit and no marker armed.
func plainVectors(t *testing.T, ref *Embedder, texts []string, viaOne bool) [][]float32 {
	t.Helper()
	want, err := embedVia(context.Background(), ref, viaOne, texts)
	if err != nil {
		t.Fatalf("reference embed: %v", err)
	}
	return want
}

// assertEmbedded fails t unless the call succeeded with vectors
// bit-identical to want, row for row.
func assertEmbedded(t *testing.T, got [][]float32, err error, want [][]float32) {
	t.Helper()
	if err != nil {
		t.Fatalf("embed: %v; want success", err)
	}
	if len(got) != len(want) {
		t.Fatalf("embed returned %d vectors; want %d", len(got), len(want))
	}
	for i := range want {
		assertBitIdentical(t, got[i], want[i])
	}
}

// assertRejected fails t unless the call returned no vectors and a
// *core.BackendRejectedInputError with Op wantOp and wantStatus that is
// not a *core.BackendUnreachableError, and whose text quotes none of
// unquoted (the call's inputs and the armed markers).
func assertRejected(t *testing.T, got [][]float32, err error, wantStatus int, unquoted ...string) {
	t.Helper()
	if got != nil {
		t.Fatalf("refused call returned %d vectors; want none", len(got))
	}
	var rejected *core.BackendRejectedInputError
	if !errors.As(err, &rejected) {
		t.Fatalf("err = %v (%T); want *core.BackendRejectedInputError", err, err)
	}
	if rejected.StatusCode != wantStatus {
		t.Errorf("StatusCode = %d; want %d", rejected.StatusCode, wantStatus)
	}
	if rejected.Op != wantOp {
		t.Errorf("Op = %q; want %q", rejected.Op, wantOp)
	}
	var unreachable *core.BackendUnreachableError
	if errors.As(err, &unreachable) {
		t.Errorf("err = %v; want no *core.BackendUnreachableError in the chain", err)
	}
	msg := err.Error()
	for _, s := range unquoted {
		if s != "" && strings.Contains(msg, s) {
			t.Errorf("error text quotes an input or marker (%d bytes); want neither in %q", len(s), msg)
		}
	}
}

// assertLimitRefusal is assertRejected for a refusal by the input
// limit: a 422 whose text names testInputByteLimit.
func assertLimitRefusal(t *testing.T, got [][]float32, err error, unquoted ...string) {
	t.Helper()
	assertRejected(t, got, err, statusRefusedWhole, unquoted...)
	if limit := strconv.Itoa(testInputByteLimit); !strings.Contains(err.Error(), limit) {
		t.Errorf("limit refusal %q does not name the limit %s", err.Error(), limit)
	}
}

// assertFileContent fails t unless the file at path holds exactly want,
// and returns its content.
func assertFileContent(t *testing.T, path, want string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(b) != want {
		t.Fatalf("%s = %q; want %q", filepath.Base(path), b, want)
	}
	return string(b)
}

// assertNoFile fails t unless path does not exist; when says at which
// point of the test.
func assertNoFile(t *testing.T, path, when string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s exists or cannot be checked %s (stat err=%v); want it absent", path, when, err)
	}
}

// bitIdentical reports whether a and b agree bit-for-bit.
func bitIdentical(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			return false
		}
	}
	return true
}

// assertBitIdentical fails t if a and b differ.
func assertBitIdentical(t *testing.T, a, b []float32) {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("vectors differ in length: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			t.Fatalf("vectors differ at index %d: %v vs %v (bits %#x vs %#x)",
				i, a[i], b[i], math.Float32bits(a[i]), math.Float32bits(b[i]))
		}
	}
}

// isZero reports whether every element of v is exactly 0.
func isZero(v []float32) bool {
	for _, x := range v {
		if x != 0 {
			return false
		}
	}
	return true
}
