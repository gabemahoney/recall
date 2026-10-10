//go:build release

package testkit

// Release-tier TEI no-truncation probe kit (SR-17.5, SR-10.8; Epic 13).
//
// test/acceptance/topics_release_test.go pins the SRD's verified behaviour
// "TEI truncation" against the real TEI that `make release-validate` names:
// a no-truncation batch holding one over-limit input is refused whole, and
// the same batch with truncation allowed gets one vector per input. This
// file gives that probe its endpoint and its inputs, so the test file
// holds no endpoint, size or limit literal:
//
//   - ReleaseTEIEndpoint reads RECALL_TEI_ENDPOINT with the release
//     harness's required-env error (requiredEnv), so an unset variable
//     fails the test rather than dialling a default, and refuses a
//     non-loopback host;
//   - ReleaseTEIMaxInputLength reads the per-input token limit the TEI
//     deployment reports in GET /info (max_input_length), so no test
//     hard-codes one VM's limit;
//   - TEIOverLimitInput and TEIShortInputs build the inputs. The over-limit
//     input is sized from that limit with a clear margin.
//
// The probe makes no Topic transaction and starts no recall process; it
// builds a tei.Client in process.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// ReleaseTEICallTimeout bounds each call the probe makes to TEI (the
// /info read and each embed). It is above the TEI client's own request
// time-out (tei.DefaultRequestTimeout), so that time-out, which SR-10.8
// says a no-truncation call keeps, is the one that fires on a wedged TEI.
const ReleaseTEICallTimeout = 30 * time.Second

// teiOverLimitFactor is how many times the reported per-input limit the
// over-limit input's word count is. Every whitespace-separated word
// tokenizes to at least one token, so the input holds at least this many
// times the limit in tokens: far past it, whatever the tokenizer.
const teiOverLimitFactor = 2

// teiOverLimitWord is the word the over-limit input repeats: a plain
// English word, so the input is ordinary text and only its length is
// unusual.
const teiOverLimitWord = "token"

// teiShortInputs are the probe's short inputs: a few words each, far
// below any per-input limit a TEI deployment reports.
var teiShortInputs = []string{
	"release probe short input one",
	"release probe short input two",
	"release probe short input three",
}

// ReleaseTEIEndpoint returns the TEI base URL from RECALL_TEI_ENDPOINT
// (config.TEIEndpointEnvVar). An unset or empty variable is the release
// harness's required-env error: the release tier never falls back to a
// default endpoint. The URL must be http or https with a loopback host
// (SR-7.1; tei.New refuses any other).
func ReleaseTEIEndpoint() (string, error) {
	endpoint, err := requiredEnv(config.TEIEndpointEnvVar)
	if err != nil {
		return "", err
	}
	if _, err := config.ResolveTEIEndpoint(endpoint); err != nil {
		return "", fmt.Errorf("release TEI probe: invalid %s: %w", config.TEIEndpointEnvVar, err)
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("release TEI probe: parse %s: %w", config.TEIEndpointEnvVar, err)
	}
	if !config.IsLoopbackHost(u.Host) {
		return "", fmt.Errorf("release TEI probe: %s=%s is not a loopback host", config.TEIEndpointEnvVar, endpoint)
	}
	return endpoint, nil
}

// ReleaseTEIMaxInputLength does one GET /info against endpoint and
// returns the per-input token limit TEI reports (max_input_length): the
// length above which a no-truncation input is refused. A missing or
// non-positive value is an error, never a default.
func ReleaseTEIMaxInputLength(ctx context.Context, endpoint string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/")+"/info", nil)
	if err != nil {
		return 0, fmt.Errorf("release TEI probe: build /info request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("release TEI probe: GET /info: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("release TEI probe: read /info body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("release TEI probe: GET /info: HTTP %d: %s", resp.StatusCode, string(body))
	}
	var info struct {
		MaxInputLength *int `json:"max_input_length"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return 0, fmt.Errorf("release TEI probe: decode /info: %w", err)
	}
	if info.MaxInputLength == nil {
		return 0, errors.New("release TEI probe: /info response missing max_input_length")
	}
	if *info.MaxInputLength <= 0 {
		return 0, fmt.Errorf("release TEI probe: /info max_input_length is %d, want a positive token count", *info.MaxInputLength)
	}
	return *info.MaxInputLength, nil
}

// TEIOverLimitInput returns one input over maxInputLength tokens with a
// clear margin: teiOverLimitFactor × maxInputLength words, each at least
// one token. Pass the limit ReleaseTEIMaxInputLength reports.
func TEIOverLimitInput(maxInputLength int) string {
	words := make([]string, teiOverLimitFactor*maxInputLength)
	for i := range words {
		words[i] = teiOverLimitWord
	}
	return strings.Join(words, " ")
}

// TEIShortInputs returns a fresh copy of the probe's short inputs, each a
// few words long, far below any per-input limit.
func TEIShortInputs() []string {
	return append([]string(nil), teiShortInputs...)
}
