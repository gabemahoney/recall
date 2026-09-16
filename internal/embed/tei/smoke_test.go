// Real-TEI smoke test (t3.o7w.cc.v8.5m). This is the PRE-E16
// real-backend contact point: the unit tier normally runs with no TEI
// and no GPU, so without this file the first real-backend contact
// would be E16 — risking a late discovery of wire / model-name /
// dimension mismatches. When RECALL_TEI_SMOKE_URL is unset the test
// skips cleanly and the no-network guarantee still holds. When set to
// a loopback TEI endpoint serving Qwen3-Embedding-0.6B, the test
// probes identity + dimension and embeds a single text plus a small
// batch, asserting shape, finiteness, and batch-order preservation.
//
// Failure messages name the endpoint AND the mismatched field so an
// operator sees "http://127.0.0.1:8080: served dim=768, want 1024"
// rather than a bare assertion diff.
package tei

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// smokeEnvVar is the env var the test consults. Keeping it out of the
// config package on purpose: the config package speaks about the
// production TEI endpoint (RECALL_TEI_ENDPOINT); the smoke test uses
// its own knob so an operator can point at a scratch instance without
// influencing the running service.
const smokeEnvVar = "RECALL_TEI_SMOKE_URL"

// expectedSmokeModelSubstring is the substring the smoke test asserts
// against Probe().ModelID when the endpoint is up. TEI's /info reports
// the served model identifier verbatim, and E3's contract names
// Qwen3-Embedding-0.6B. A substring match tolerates HF path prefixes
// ("Qwen/Qwen3-Embedding-0.6B") without hard-coding the exact form.
const expectedSmokeModelSubstring = "Qwen3-Embedding-0.6B"

func TestSmoke_RealTEI(t *testing.T) {
	endpoint := os.Getenv(smokeEnvVar)
	if endpoint == "" {
		t.Skipf("%s not set; smoke test skipped (unit tier: no TEI, no GPU, no network)", smokeEnvVar)
	}

	c, err := New(Options{BaseURL: endpoint, RequestTimeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("New(%q): %v", endpoint, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Probe: model identity + served dimension.
	probe, err := c.Probe(ctx)
	if err != nil {
		t.Fatalf("Probe(%q): %v", endpoint, err)
	}
	if !containsFold(probe.ModelID, expectedSmokeModelSubstring) {
		t.Fatalf("%s: model_id=%q, want substring %q",
			endpoint, probe.ModelID, expectedSmokeModelSubstring)
	}
	if probe.Dim != store.EmbeddingDim {
		t.Fatalf("%s: served dim=%d, want %d (store.EmbeddingDim)",
			endpoint, probe.Dim, store.EmbeddingDim)
	}

	// Single embed: shape + finiteness.
	single, err := c.EmbedOne(ctx, "smoke test single input")
	if err != nil {
		t.Fatalf("EmbedOne(%q): %v", endpoint, err)
	}
	if len(single) != store.EmbeddingDim {
		t.Fatalf("%s: single-embed dim=%d, want %d", endpoint, len(single), store.EmbeddingDim)
	}
	assertFinite(t, endpoint, "single", single)

	// Small batch: shape + finiteness + order preservation. The
	// order-preservation assertion uses batch-vs-single equality —
	// if TEI's server ever reordered we'd see the single-embed of
	// the same text land at a different batch position.
	batch := []string{
		"smoke test single input",
		"a second distinct sentence for the batch",
		"third and unrelated payload",
	}
	vecs, err := c.Embed(ctx, batch)
	if err != nil {
		t.Fatalf("Embed(%q, batch): %v", endpoint, err)
	}
	if len(vecs) != len(batch) {
		t.Fatalf("%s: batch returned %d rows, want %d", endpoint, len(vecs), len(batch))
	}
	for i, v := range vecs {
		if len(v) != store.EmbeddingDim {
			t.Fatalf("%s: batch[%d] dim=%d, want %d",
				endpoint, i, len(v), store.EmbeddingDim)
		}
		assertFinite(t, endpoint, "batch", v)
	}
	// Order preservation: batch[0] equals the single embed above
	// to within numerical noise (TEI is deterministic for the same
	// input on the same server).
	if !approxEqualVec(single, vecs[0], 1e-4) {
		t.Fatalf("%s: batch[0] disagrees with single embed of same text — order not preserved or server nondeterministic", endpoint)
	}
}

// assertFinite fails the test if any element of v is NaN or ±Inf.
// The label distinguishes single vs batch in the failure message.
func assertFinite(t *testing.T, endpoint, label string, v []float32) {
	t.Helper()
	for i, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			t.Fatalf("%s: %s vector element [%d] = %v (not finite)", endpoint, label, i, x)
		}
	}
}

// approxEqualVec reports whether a and b agree elementwise within
// eps. Used for the batch-order-preservation assertion where TEI is
// expected to be deterministic but low-order bits may differ.
func approxEqualVec(a, b []float32, eps float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Abs(float64(a[i]-b[i])) > eps {
			return false
		}
	}
	return true
}

// containsFold is a tiny local case-insensitive substring check —
// kept local to avoid pulling strings for one call.
func containsFold(haystack, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	if len(haystack) < len(needle) {
		return false
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := 0; j < len(needle); j++ {
			if lowerASCII(haystack[i+j]) != lowerASCII(needle[j]) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func lowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}
