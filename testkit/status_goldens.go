package testkit

// Status byte-identity baseline. With no supervisor
// state, `recall status` output on both surfaces must be byte-identical
// to commit 237ea59's. testdata/status_237ea59/ holds that commit's
// exact bytes for the cross-surface status scenarios (see its
// README.md for how they were captured).
// Semantic-off bytes live separately in testdata/status_semantic_off/;
// they pin the new public block and line without changing the on baseline.
//
// With supervisor state, the only permitted difference is the
// supervisor block. StripSupervisorJSON and StripSupervisorTable cut
// the block out at the byte level, without decoding and re-encoding, so
// what is left can be compared with the golden byte for byte.

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
)

//go:embed testdata/status_237ea59/*.golden testdata/status_semantic_off/*.golden testdata/status_catch_up/*.golden
var statusGoldenFS embed.FS

// statusGoldenDir is statusGoldenFS's sub-path.
const statusGoldenDir = "testdata/status_237ea59"

// Status golden scenarios. Each names one scenario in
// test/acceptance/cross_surface_status_test.go.
const (
	// StatusScenarioHealthy: fake embedder tier, reachable fake
	// llama-server.
	StatusScenarioHealthy = "healthy"

	// StatusScenarioEmbedderDown: TEI tier pointed at a closed loopback
	// port, reachable fake llama-server.
	StatusScenarioEmbedderDown = "embedder_down"

	// StatusScenarioSemanticOff is open mode with semantic search disabled.
	// Its new byte contract lives separately from the historical on goldens.
	StatusScenarioSemanticOff = "semantic_off"

	// Catch-Up contracts are synthetic, stable inputs shared by both bindings.
	StatusScenarioCatchUpFull     = "catch_up_full"
	StatusScenarioCatchUpWithheld = "catch_up_withheld"
)

// Status golden surfaces: which output a golden holds.
const (
	// StatusGoldenCLIJSON is the stdout of `recall status --json`.
	StatusGoldenCLIJSON = "cli_json"

	// StatusGoldenCLITable is the stdout of `recall status`.
	StatusGoldenCLITable = "cli_table"

	// StatusGoldenMCPText is the recall_status TextContent.
	StatusGoldenMCPText = "mcp_text"
)

// StatusGolden returns the exact bytes for scenario on surface: the historical
// on baseline or the separate semantic-off contract.
func StatusGolden(scenario, surface string) ([]byte, error) {
	dir := statusGoldenDir
	if scenario == StatusScenarioSemanticOff {
		dir = "testdata/status_semantic_off"
	}
	if scenario == StatusScenarioCatchUpFull || scenario == StatusScenarioCatchUpWithheld {
		dir = "testdata/status_catch_up"
	}
	b, err := statusGoldenFS.ReadFile(dir + "/" + scenario + "_" + surface + ".golden")
	if err != nil {
		return nil, fmt.Errorf("testkit.StatusGolden(%q, %q): %w", scenario, surface, err)
	}
	return b, nil
}

// supervisorJSONMarker opens the supervisor block in the indented
// status JSON both surfaces emit: the block is the last top-level
// field, so it follows the previous field's closing brace.
var supervisorJSONMarker = []byte(",\n  \"" + StatusFieldSupervisor + "\": ")

// StripSupervisorJSON returns raw (status JSON from either surface)
// with the supervisor block cut out at the byte level, so the rest can
// be compared byte for byte with a golden. It fails when raw has no
// block, has more than one, or when either the remainder or the cut-out
// block is not valid JSON.
func StripSupervisorJSON(raw []byte) ([]byte, error) {
	start := bytes.Index(raw, supervisorJSONMarker)
	if start < 0 {
		return nil, errors.New("testkit.StripSupervisorJSON: no supervisor block")
	}
	if bytes.Count(raw, supervisorJSONMarker) != 1 {
		return nil, errors.New("testkit.StripSupervisorJSON: more than one supervisor block")
	}
	end := bytes.LastIndex(raw, []byte("\n}"))
	if end < start {
		return nil, errors.New("testkit.StripSupervisorJSON: no closing brace after the supervisor block")
	}
	block := append([]byte("{"), raw[start+1:end]...)
	block = append(block, "\n}"...)
	var only map[string]json.RawMessage
	if err := json.Unmarshal(block, &only); err != nil {
		return nil, fmt.Errorf("testkit.StripSupervisorJSON: cut-out block is not JSON: %w", err)
	}
	if _, ok := only[StatusFieldSupervisor]; !ok || len(only) != 1 {
		return nil, fmt.Errorf("testkit.StripSupervisorJSON: cut-out block holds %d fields, want only %q", len(only), StatusFieldSupervisor)
	}
	out := append(append([]byte(nil), raw[:start]...), raw[end:]...)
	if !json.Valid(out) {
		return nil, fmt.Errorf("testkit.StripSupervisorJSON: remainder is not JSON:\n%s", out)
	}
	return out, nil
}

// StripSupervisorTable returns out (`recall status` table output) with
// the supervisor block (the verdict line and any child table after it)
// cut off, so the rest can be compared byte for byte with a golden. It
// fails when out has no supervisor verdict line.
func StripSupervisorTable(out []byte) ([]byte, error) {
	i, err := supervisorTableStart(out)
	if err != nil {
		return nil, fmt.Errorf("testkit.StripSupervisorTable: %w", err)
	}
	return append([]byte(nil), out[:i]...), nil
}

// supervisorTableStart returns the offset of the supervisor verdict
// line in table output.
func supervisorTableStart(out []byte) (int, error) {
	prefix := []byte(SupervisorTableLinePrefix)
	if bytes.HasPrefix(out, prefix) {
		return 0, nil
	}
	i := bytes.Index(out, append([]byte("\n"), prefix...))
	if i < 0 {
		return 0, errors.New("no supervisor verdict line")
	}
	if bytes.Count(out, append([]byte("\n"), prefix...)) != 1 {
		return 0, errors.New("more than one supervisor verdict line")
	}
	return i + 1, nil
}
