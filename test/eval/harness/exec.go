package harness

// Plan execution over the recall CLI (the chosen transport for the
// whole eval: one surface, no resident server, and the CLI exercises
// the same core query engine + SR-8 availability gate as serve).
// The subprocess env pins the fake embedder tier so semantic/hybrid
// queries embed with the SAME concept table the corpus was drained
// with, and pins the config isolation (XDG_CONFIG_HOME to a fresh
// per-run directory, RECALL_SECRETS_FILE empty) so the child can never
// read the developer's real secrets file.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit/sidecarpin"
)

// Envelope is the subset of the CLI's --json result shape the grader
// consumes (see coretype.Envelope for the full contract).
type Envelope struct {
	Source       string    `json:"source"`
	Scope        string    `json:"scope"`
	Author       string    `json:"author"`
	Text         string    `json:"text"`
	Timestamp    time.Time `json:"timestamp"`
	Score        float64   `json:"score"`
	Mode         string    `json:"mode"`
	Constituents []struct {
		ItemID    int64  `json:"item_id"`
		SourceRef string `json:"source_ref"`
	} `json:"constituents"`
	// MatchedConstituents is the precision-filtered subset of Constituents
	// populated by the chunk retrieval path (b.dog). For FTS chunk hits it
	// contains only the constituents whose own text matched the query tokens;
	// for KNN chunk hits it contains all constituents. Empty for singleton
	// (item) envelopes in the legacy path — callers fall back to Constituents.
	MatchedConstituents []struct {
		ItemID    int64  `json:"item_id"`
		SourceRef string `json:"source_ref"`
	} `json:"matched_constituents"`
}

// page mirrors the CLI's SR-5.4 JSON page shape.
type page struct {
	Results []Envelope `json:"results"`
	HasMore bool       `json:"has_more"`
	Cursor  string     `json:"cursor"`
}

// Executor runs plans against one state directory.
type Executor struct {
	BinPath      string
	StateDir     string
	ConceptsPath string
	// Resolve turns planner-facing names into store-facing IDs.
	ResolveChannel func(name string) (string, bool)
	ResolveAuthor  func(name string) (string, bool)
}

// queryTimeout bounds one CLI invocation.
const queryTimeout = 60 * time.Second

// Args renders the CLI argument list for a plan (also captured in the
// report so a human can replay any query by hand).
func (e *Executor) Args(p Plan) ([]string, error) {
	args := []string{"--state-dir", e.StateDir, "query"}
	text := strings.TrimSpace(p.Text)
	if text != "" {
		args = append(args, text)
	}
	mode := strings.TrimSpace(p.Mode)
	if mode != "" && mode != "browse" {
		if text == "" {
			return nil, fmt.Errorf("harness: plan has mode %q but no text", mode)
		}
		args = append(args, "--mode", mode)
	}
	if p.Channel != "" {
		id, ok := e.ResolveChannel(strings.TrimPrefix(p.Channel, "#"))
		if !ok {
			return nil, fmt.Errorf("harness: plan names unknown channel %q", p.Channel)
		}
		args = append(args, "--scope", id)
	}
	if p.Author != "" {
		id, ok := e.ResolveAuthor(strings.TrimPrefix(p.Author, "@"))
		if !ok {
			return nil, fmt.Errorf("harness: plan names unknown author %q", p.Author)
		}
		args = append(args, "--author", id)
	}
	if p.After != "" {
		args = append(args, "--after", p.After)
	}
	if p.Before != "" {
		args = append(args, "--before", p.Before)
	}
	if p.K > 0 {
		args = append(args, "--k", fmt.Sprintf("%d", p.K))
	}
	if p.HalfLifeDays != "" {
		args = append(args, "--half-life-days", p.HalfLifeDays)
	}
	if p.Intent != "" {
		args = append(args, "--intent", p.Intent)
	}
	for _, f := range p.Filter {
		args = append(args, "--filter", f)
	}
	if p.Source != "" {
		args = append(args, "--source", p.Source)
	}
	// Emit --max-total whenever it is non-zero so authored negatives reach
	// the CLI and fail there (must be >= 1), rather than being silently
	// dropped and graded on results the real invocation would never
	// produce. An explicit --max-total 0 stays unrepresentable because 0 is
	// the absent sentinel (see Plan.MaxTotal in planner.go).
	if p.MaxTotal != 0 {
		args = append(args, "--max-total", fmt.Sprintf("%d", p.MaxTotal))
	}
	if p.Cursor != "" {
		args = append(args, "--cursor", p.Cursor)
	}
	args = append(args, "--json")
	return args, nil
}

// Run executes the plan and returns the result envelopes plus the
// exact argv used.
func (e *Executor) Run(ctx context.Context, p Plan) ([]Envelope, []string, error) {
	args, err := e.Args(p)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	configHome, err := os.MkdirTemp("", "eval-confighome-")
	if err != nil {
		return nil, args, fmt.Errorf("harness: config home: %w", err)
	}
	defer func() { _ = os.RemoveAll(configHome) }()

	cmd := exec.CommandContext(ctx, e.BinPath, args...)
	cmd.Env = append(sanitizedEnv(configHome),
		"RECALL_EMBEDDER=fake",
		"RECALL_FAKE_CONCEPT_TABLE="+e.ConceptsPath,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, args, fmt.Errorf("harness: recall %s: %w\nstderr: %s",
			strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	var pg page
	if err := json.Unmarshal(stdout.Bytes(), &pg); err != nil {
		return nil, args, fmt.Errorf("harness: decode query JSON: %w", err)
	}
	return pg.Results, args, nil
}

// sanitizedEnv strips recall tier knobs from the inherited env so the
// executor's explicit fake-tier pins are authoritative, and replaces the
// secrets-file locators with the config isolation pins: XDG_CONFIG_HOME
// set to configHome (a test-owned directory) and RECALL_SECRETS_FILE
// set empty, so the secrets path resolves inside configHome, where no
// file exists. The default state directory is pinned the same way:
// RECALL_STATE_DIR is dropped and XDG_DATA_HOME set to configHome/data,
// so a child that ever resolved the state directory without the
// --state-dir flag Args always passes would land inside configHome,
// never the developer's real ~/.local/share/recall. The sidecar
// endpoints (RECALL_TEI_ENDPOINT, RECALL_LLM_ENDPOINT) are pinned to
// sidecarpin.ClosedEndpoint, testkit.ClosedSidecarEndpoint's value
// (this file is built into the eval binary, so it does not import
// testkit; the eval agent's `recall` wrapper script, wrapper.go, pins the
// same value): `recall query` probes the chunker whatever the embedder
// tier, and unset it would probe the production default, the host's live
// chunker. A query never needs the chunker, so the closed endpoint
// changes no result.
//
// It is not testkit.HermeticRecallEnv: the eval pins its own per-run
// config home and data home and its own concept table (Executor.Run),
// and nothing appended after it touches a sidecar variable, so the pin
// is the child's final value.
func sanitizedEnv(configHome string) []string {
	drop := map[string]struct{}{
		"RECALL_EMBEDDER":           {},
		config.TEIEndpointEnvVar:    {},
		config.LLMEndpointEnvVar:    {},
		"RECALL_FAKE_CONCEPT_TABLE": {},
		config.ConfigHomeEnvVar:     {},
		config.SecretsFileEnvVar:    {},
		config.StateDirEnvVar:       {},
		"XDG_DATA_HOME":             {},
	}
	var out []string
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		if _, skip := drop[key]; !skip {
			out = append(out, kv)
		}
	}
	return append(out,
		config.TEIEndpointEnvVar+"="+sidecarpin.ClosedEndpoint,
		config.LLMEndpointEnvVar+"="+sidecarpin.ClosedEndpoint,
		config.ConfigHomeEnvVar+"="+configHome,
		config.SecretsFileEnvVar+"=",
		"XDG_DATA_HOME="+filepath.Join(configHome, "data"),
	)
}

// BuildRecallBinary compiles cmd/recall once into dir and returns the
// binary path.
func BuildRecallBinary(ctx context.Context, dir string) (string, error) {
	bin := filepath.Join(dir, "recall")
	root, err := findModuleRoot()
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/recall")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("harness: go build ./cmd/recall: %w\n%s", err, out)
	}
	return bin, nil
}

// findModuleRoot walks up from the working directory to the go.mod.
func findModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("harness: no go.mod above %s", dir)
		}
		dir = parent
	}
}
