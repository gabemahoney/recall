//go:build release

package acceptance

// Topics release-tier tests (SR-17.5).
//
// Topic behaviour pinned against the real sidecars `make release-validate`
// names, never run by the untagged suite. Each test names the SR or the
// SRD's verified behaviour it pins; sizes, limits and endpoints come from
// testkit, never from literals here.

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/testkit"
)

// TestTopicsRelease_TEINoTruncation pins the SRD's verified behaviour
// "TEI truncation" (SR-10.8, SR-10.7's refused-whole class) against this
// host's TEI, through the TEI client a Topic embed call uses:
//   - a no-truncation batch holding one over-limit input is refused whole
//     with 422, a message naming the per-input limit, and no vectors;
//   - the same batch with truncation allowed gets one vector per input;
//   - a single over-limit input with no truncation is refused with 422;
//   - a no-truncation batch of short inputs gets vectors, so the field
//     alone does not break a normal request.
//
// It logs the per-input limit TEI reports so the agent can record it in
// the ticket. An unset RECALL_TEI_ENDPOINT fails the test.
func TestTopicsRelease_TEINoTruncation(t *testing.T) {
	endpoint, err := testkit.ReleaseTEIEndpoint()
	if err != nil {
		t.Fatalf("%v", err)
	}
	client, err := tei.New(tei.Options{BaseURL: endpoint})
	if err != nil {
		t.Fatalf("tei.New(%s): %v", endpoint, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
	defer cancel()
	limit, err := testkit.ReleaseTEIMaxInputLength(ctx, endpoint)
	if err != nil {
		t.Fatalf("%v", err)
	}
	served, err := client.Probe(ctx)
	if err != nil {
		t.Fatalf("tei.Client.Probe: %v", err)
	}
	if served.Dim <= 0 {
		t.Fatalf("tei.Client.Probe: served dimension %d, want positive", served.Dim)
	}
	t.Logf("TEI at %s (model %s): per-input limit %d tokens (/info max_input_length), served dimension %d",
		endpoint, served.ModelID, limit, served.Dim)

	short := testkit.TEIShortInputs()
	overLimit := testkit.TEIOverLimitInput(limit)
	mixed := []string{short[0], overLimit}

	t.Run("no-truncation batch with an over-limit input is refused whole", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), mixed)
		requireTEIRefusedWhole(t, vecs, err, limit)
	})

	t.Run("same batch with truncation allowed gets a vector per input", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(ctx, mixed)
		requireTEIVectors(t, vecs, err, len(mixed), served.Dim)
	})

	t.Run("single over-limit input with no truncation is refused", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), []string{overLimit})
		requireTEIRefusedWhole(t, vecs, err, limit)
	})

	t.Run("no-truncation batch of short inputs gets vectors", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), short)
		requireTEIVectors(t, vecs, err, len(short), served.Dim)
	})
}

// requireTEIRefusedWhole fails t unless an embed call was refused whole:
// a *core.BackendRejectedInputError with HTTP 422 whose message names the
// per-input limit, and no vectors at all. It logs TEI's message, which
// carries the limit TEI enforced.
func requireTEIRefusedWhole(t *testing.T, vecs [][]float32, err error, limit int) {
	t.Helper()
	if err == nil {
		t.Fatalf("embed succeeded with %d vectors, want a 422 refusal of the whole request", len(vecs))
	}
	var rejected *core.BackendRejectedInputError
	if !errors.As(err, &rejected) {
		t.Fatalf("embed error %v (%T), want *core.BackendRejectedInputError", err, err)
	}
	if rejected.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("embed refused with status %d (%v), want %d", rejected.StatusCode, err, http.StatusUnprocessableEntity)
	}
	if !strings.Contains(rejected.Err.Error(), strconv.Itoa(limit)) {
		t.Fatalf("422 message %q does not name the per-input limit %d", rejected.Err.Error(), limit)
	}
	if len(vecs) != 0 {
		t.Fatalf("refused request returned %d vectors, want none", len(vecs))
	}
	t.Logf("refused whole with 422: %v", rejected.Err)
}

// requireTEIVectors fails t unless an embed call returned want vectors,
// each of the served dimension dim.
func requireTEIVectors(t *testing.T, vecs [][]float32, err error, want, dim int) {
	t.Helper()
	if err != nil {
		t.Fatalf("embed: %v, want %d vectors", err, want)
	}
	if len(vecs) != want {
		t.Fatalf("embed returned %d vectors, want %d (one per input)", len(vecs), want)
	}
	for i, v := range vecs {
		if len(v) != dim {
			t.Fatalf("vector %d has dimension %d, want the served dimension %d", i, len(v), dim)
		}
	}
}
