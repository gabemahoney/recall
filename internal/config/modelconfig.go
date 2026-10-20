package config

// model_config.yaml loader (SR-4.2, E15 t3.o7w.zn.3b.fy).
//
// # Role
//
// This file is startup's earliest failure gate: it fires BEFORE any DB
// access and BEFORE any upgrade routing decision. It reads the operator-
// edited `model_config.yaml` from the state directory, parses it, probes
// the configured TEI backend, and refuses cleanly on any of four faults.
// Each fault produces a human-readable error the main wiring maps to a
// non-zero exit; the process NEVER enters upgrade mode on a fault and
// NEVER writes upgrade state.
//
// # Four faults
//
//   i.   file missing         — names the expected absolute path.
//   ii.  unparsable YAML      — names the file location and parse error.
//   iii. unservable model     — names the requested model and the backend
//                                response (probe error text OR the ID the
//                                backend is actually serving if it differs
//                                from the configured one).
//   iv.  dimension mismatch   — names the model, its probed dimension,
//                                and the required dimension. Fault iv
//                                fires BEFORE any upgrade state is
//                                written; a dimension-changing model
//                                requires a vec0 table rebuild which is
//                                currently unsupported.
//
// # Why in internal/config
//
// The subtask spec ("internal/config/modelconfig.go — schema, loader, TEI
// model probe") pins the location. To keep config's clean import posture
// (config imports only stdlib today), the loader accepts a Prober
// abstraction rather than reaching into internal/embed/tei directly. The
// caller (cmd/recall/serve.go) wires a TEI client as the Prober.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// ModelConfigFileName is the fixed filename under the state directory.
// Operators edit this file to declare the active embedding model; a
// serve restart re-reads it.
const ModelConfigFileName = "model_config.yaml"

// ModelConfigPath returns the absolute path where the model_config.yaml
// lives for a given resolved state directory. The one helper keeps every
// caller — loader, error messages, tests, documentation — on the same
// path spelling.
func ModelConfigPath(stateDir string) string {
	return filepath.Join(stateDir, ModelConfigFileName)
}

// ModelConfig is the parsed model_config.yaml body. It carries exactly
// the active embedding model name; future fields (e.g. rerank model)
// land here as additional YAML keys without a schema-version dance.
type ModelConfig struct {
	// EmbeddingModel is the canonical model ID the operator asks TEI to
	// serve. Compared byte-for-byte against the backend's probed model
	// ID (fault iii) and against the DB's active model ID (Task 2's
	// startup routing).
	EmbeddingModel string `yaml:"embedding_model"`
}

// Prober is the narrow probe seam the loader consumes. Any backend that
// can report its served model identity + dimension satisfies it — in
// production the TEI client, in tests a fake. Defined here (not imported
// from core) so the config package stays free of internal deps.
//
// # Reachable vs unreachable
//
// The loader treats a probe error as fault iii (unservable model) ONLY
// when the error represents a definitive backend response (a served
// identity that does not match the request, or a rejected request that
// names the backend's message). A pure transport failure — DNS refused,
// connection refused, 5xx, timeout — or no resolved client is
// INDETERMINATE and must not refuse startup: E14's availability
// aggregator will report the embedder down at runtime. The adapter
// that wraps a real backend
// signals that case by returning a Prober error that wraps
// ErrProbeUnreachable; the loader detects it via errors.Is and skips
// faults iii/iv for the boot.
type Prober interface {
	// ProbeModel returns the model ID the backend is currently serving
	// and the embedding dimension it produces. Errors that wrap
	// ErrProbeUnreachable are treated as "backend unreachable at
	// startup" and DO NOT refuse; all other errors surface as fault
	// iii.
	ProbeModel(ctx context.Context) (modelID string, dim int, err error)
}

// ErrProbeUnreachable is the sentinel a Prober returns for an unavailable
// backend (transport failure or no resolved client) so the loader can
// distinguish "indeterminate" from "reachable but wrong model".
// Adapters over core.Embedder translate core.BackendUnreachableError
// into this sentinel; the loader checks errors.Is and defers the
// model/dim validation to E14's runtime availability surface.
var ErrProbeUnreachable = errors.New("modelconfig: probe backend unreachable")

// LoadModelConfigFault classifies each of the four refusal cases. The
// enum lives on the exported *Fault so the main wiring (and acceptance
// tests) can branch or grep on the kind without stringifying.
type LoadModelConfigFault int

const (
	// FaultMissingFile — the model_config.yaml file does not exist.
	FaultMissingFile LoadModelConfigFault = iota + 1
	// FaultUnparsable — the file exists but is not valid YAML, or is
	// structurally wrong (missing embedding_model, empty value).
	FaultUnparsable
	// FaultUnservable — the TEI backend cannot serve the configured
	// model: probe failed, or probe returned a different model ID.
	FaultUnservable
	// FaultDimensionMismatch — the probed dimension differs from the
	// vec0 table's required dimension.
	FaultDimensionMismatch
)

// String is the operator-facing fault label used in errors and tests.
func (f LoadModelConfigFault) String() string {
	switch f {
	case FaultMissingFile:
		return "missing-file"
	case FaultUnparsable:
		return "unparsable"
	case FaultUnservable:
		return "unservable-model"
	case FaultDimensionMismatch:
		return "dimension-mismatch"
	default:
		return fmt.Sprintf("unknown(%d)", int(f))
	}
}

// LoadModelConfigError is the typed refusal returned by
// LoadModelConfig for each of the four fault cases. Kind is set so main
// wiring / acceptance tests can classify without string matching; Msg is
// the human-readable, stderr-ready explanation.
//
// The error message is what stderr will show — it names the state-
// directory absolute path (i), file + parse-failure location (ii), the
// requested model and backend response (iii), and the model + probed
// dimension + required dimension (iv). Callers surface it verbatim.
type LoadModelConfigError struct {
	Kind LoadModelConfigFault
	Msg  string
}

// Error returns the human-readable stderr line.
func (e *LoadModelConfigError) Error() string { return e.Msg }

// IsLoadModelConfigFault reports whether err is (or wraps) a
// LoadModelConfigError with the given fault kind.
func IsLoadModelConfigFault(err error, kind LoadModelConfigFault) bool {
	var lce *LoadModelConfigError
	if !errors.As(err, &lce) {
		return false
	}
	return lce.Kind == kind
}

// LoadModelConfigResult carries the accepted config plus the probed
// backend identity. Task 2's startup routing consumes ProbedModelID
// against the DB's active model ID, and ProbedDim is retained purely for
// diagnostics — fault iv has already run by the time this returns.
//
// # ProbeUnreachable
//
// When the probe adapter returned ErrProbeUnreachable, the loader
// accepts the config without running faults iii/iv (backend cannot be
// interrogated so the identity/dim comparison is indeterminate) and
// sets ProbeUnreachable=true. Startup wiring surfaces the condition
// through E14's availability aggregator; callers should NOT treat this
// as an error.
type LoadModelConfigResult struct {
	Config           ModelConfig
	ProbedModelID    string
	ProbedDim        int
	ProbeUnreachable bool
}

// LoadModelConfig reads, parses, and validates the model_config.yaml
// under stateDir. requiredDim is the vec0 table dimension (typically
// store.EmbeddingDim = 1024); prober is the backend seam. Returns a
// *LoadModelConfigError for any of the four faults and a plain error for
// filesystem read failures that are neither "missing" (i) nor
// "unparsable" (ii) — e.g. permission denied. Those bubble up to main as
// non-fault startup errors and still exit non-zero without touching the
// DB.
//
// # Never enters upgrade mode
//
// The loader NEVER writes upgrade state and NEVER opens the DB. That
// discipline is the acceptance criterion "no fault case touches the DB
// or writes upgrade state" (subtask t3.o7w.zn.3b.fy).
func LoadModelConfig(ctx context.Context, stateDir string, requiredDim int, prober Prober) (*LoadModelConfigResult, error) {
	if stateDir == "" {
		return nil, errors.New("modelconfig: state directory is required")
	}
	if prober == nil {
		return nil, errors.New("modelconfig: prober is required")
	}
	abs, err := filepath.Abs(stateDir)
	if err != nil {
		return nil, fmt.Errorf("modelconfig: resolve state directory %q: %w", stateDir, err)
	}
	path := ModelConfigPath(abs)

	// Fault i — file missing.
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, &LoadModelConfigError{
				Kind: FaultMissingFile,
				Msg: fmt.Sprintf(
					"model_config.yaml is missing: expected at %s",
					path,
				),
			}
		}
		// Non-fault read error (permissions, IO, etc.). Surface as-is;
		// main wiring exits non-zero without ever touching the DB.
		return nil, fmt.Errorf("modelconfig: read %s: %w", path, err)
	}

	// Fault ii — unparsable YAML or structural refusal (missing field).
	var mc ModelConfig
	if err := yaml.Unmarshal(data, &mc); err != nil {
		return nil, &LoadModelConfigError{
			Kind: FaultUnparsable,
			Msg: fmt.Sprintf(
				"model_config.yaml at %s is unparsable: %v",
				path, err,
			),
		}
	}
	mc.EmbeddingModel = strings.TrimSpace(mc.EmbeddingModel)
	if mc.EmbeddingModel == "" {
		return nil, &LoadModelConfigError{
			Kind: FaultUnparsable,
			Msg: fmt.Sprintf(
				"model_config.yaml at %s is unparsable: missing or empty 'embedding_model' field",
				path,
			),
		}
	}

	// Fault iii — backend RESPONDS and cannot serve the configured
	// model. A pure transport failure (adapter wrapped
	// ErrProbeUnreachable) is INDETERMINATE, not a fault: accept the
	// config, mark ProbeUnreachable=true, and let E14's runtime
	// availability aggregator report the embedder-down state at
	// runtime. A probe error that does not wrap ErrProbeUnreachable
	// (protocol error, malformed response, backend-rejected input) IS
	// fault iii. A probe that succeeds with a different model ID than
	// requested is also fault iii — the backend definitively cannot
	// serve mc.EmbeddingModel.
	probedID, probedDim, err := prober.ProbeModel(ctx)
	if err != nil {
		if errors.Is(err, ErrProbeUnreachable) {
			return &LoadModelConfigResult{
				Config:           mc,
				ProbeUnreachable: true,
			}, nil
		}
		return nil, &LoadModelConfigError{
			Kind: FaultUnservable,
			Msg: fmt.Sprintf(
				"embedding model %q is not servable: backend responded: %v",
				mc.EmbeddingModel, err,
			),
		}
	}
	if probedID != mc.EmbeddingModel {
		return nil, &LoadModelConfigError{
			Kind: FaultUnservable,
			Msg: fmt.Sprintf(
				"embedding model %q is not servable: backend is serving %q",
				mc.EmbeddingModel, probedID,
			),
		}
	}

	// Fault iv — dimension mismatch. A dimension-changing model
	// requires a vec0 table rebuild, currently unsupported (documented as
	// an operator limitation in the E16 upgrade runbook). This fires
	// BEFORE any upgrade state is written.
	if probedDim != requiredDim {
		return nil, &LoadModelConfigError{
			Kind: FaultDimensionMismatch,
			Msg: fmt.Sprintf(
				"embedding model %q produces dimension %d but the embeddings table requires dimension %d: "+
					"a dimension-changing model requires rebuilding the vec0 embeddings table, "+
					"which is currently unsupported — pick a model with dimension %d or plan a full rebuild",
				mc.EmbeddingModel, probedDim, requiredDim, requiredDim,
			),
		}
	}

	return &LoadModelConfigResult{
		Config:        mc,
		ProbedModelID: probedID,
		ProbedDim:     probedDim,
	}, nil
}
