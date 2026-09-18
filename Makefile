# semantic-search / recall — Makefile
#
# The ONE documented release-validation entry point (Epic E16 / SR-10.3):
#
#   make release-validate
#
# Runs the release-tier acceptance suite against real TEI + llama-server
# sidecars that MUST already be running on the loopback interface. The
# target NEVER launches or manages sidecars — per Epic E16 design decision
# D1 they are expected running; this target validates their reachability
# and fails fast (within ~10s) naming the missing backend when it cannot
# reach one.
#
# ---------------------------------------------------------------------------
# Usage
# ---------------------------------------------------------------------------
#
#   # Defaults (TEI at 127.0.0.1:8080, llama-server at 127.0.0.1:8081):
#   make release-validate
#
#   # Override endpoints:
#   make release-validate RECALL_TEI_ENDPOINT=http://127.0.0.1:9080 \
#                         RECALL_LLM_ENDPOINT=http://127.0.0.1:9081
#
# Exit codes: zero if every release-tagged acceptance test passes; non-zero
# on any failure (sidecar unreachable, build failure, test failure).
#
# Runtime: the reachability probe returns in ~1s on a warm loopback backend
# and fails fast within ~10s when a backend is missing. Full test-suite
# runtime depends on the corpus + real backend throughput:
#
#   - GPU-backed sidecars (TEI on L40, llama-server GPU-offloaded):
#     ~5-10 minutes end to end.
#   - CPU-backed sidecars (TEI CPU float32, llama-cpp CPU-only): observed
#     1m37s wall-clock on this box (2026-09-18; TEI v1.9.4 CPU float32
#     Qwen3-Embedding-0.6B on :8080, llama.cpp llama-server Qwen2.5-7B-
#     Instruct Q5_K_M on :8081; test phase 97s, 370 subtests). Runtime
#     scales with corpus size and backend throughput; the RELEASE_TEST_TIMEOUT
#     ceiling below is deliberately generous to accommodate slower boxes
#     or larger corpora.
#
# Drain-budget override: set RECALL_RELEASE_DRAIN_TIMEOUT (Go duration
# string, e.g. "1h", "45m") to override the testkit default at process
# scope. Prefer this over editing constants when tuning on a specific box.
#
# ---------------------------------------------------------------------------
# Build-tag isolation
# ---------------------------------------------------------------------------
#
# The release-tier acceptance tests carry `//go:build release` at their file
# heads. Untagged `go test ./...` NEVER dials real backends nor creates
# release state dirs — the release tag is an opt-in gate this target flips.

# Endpoints (fail-fast probe + subprocess env). Override on the make CLI or
# from the shell. Loopback defaults match the upstream sidecar defaults
# (TEI = 8080, llama-server = 8081).
RECALL_TEI_ENDPOINT ?= http://127.0.0.1:8080
RECALL_LLM_ENDPOINT ?= http://127.0.0.1:8081

# Probe timeout (seconds) applied to each reachability check independently.
# 5s per backend keeps the fail-fast budget at ~10s worst case.
RELEASE_PROBE_TIMEOUT ?= 5

# Test timeout for the release-tagged suite. Real backends do real work per
# query so the budget is generous; a wedged test still surfaces via this
# ceiling rather than hanging CI indefinitely. The target requires real local
# sidecars and is NOT part of untagged CI runs (untagged `go test ./...`
# never dials backends). Observed CPU-sidecar runtime is ~1m37s on reference
# hardware (see Runtime note above); 90m is deliberately generous so slower
# boxes or larger corpora do not false-trip the timeout.
RELEASE_TEST_TIMEOUT ?= 90m

# The release-tagged acceptance package.
RELEASE_TEST_PKG ?= ./test/acceptance/

.PHONY: release-validate release-validate-probe release-validate-build \
	release-validate-run help

help:
	@echo "Targets:"
	@echo "  release-validate         Run the release-tier acceptance suite."
	@echo "                           Sidecars (TEI + llama-server) MUST be"
	@echo "                           running; the probe fails fast otherwise."
	@echo ""
	@echo "Env vars (override on the make CLI):"
	@echo "  RECALL_TEI_ENDPOINT   default $(RECALL_TEI_ENDPOINT)"
	@echo "  RECALL_LLM_ENDPOINT   default $(RECALL_LLM_ENDPOINT)"
	@echo "  RELEASE_PROBE_TIMEOUT default $(RELEASE_PROBE_TIMEOUT) (seconds)"
	@echo "  RELEASE_TEST_TIMEOUT  default $(RELEASE_TEST_TIMEOUT) (go test -timeout)"
	@echo "  RECALL_RELEASE_DRAIN_TIMEOUT   Go duration string (e.g. \"1h\") — overrides"
	@echo "                                 the testkit corpus load-and-drain default."

# release-validate is the ONE documented release-tier entry point.
# Sequenced: reachability probe (fail-fast) → build recall binary →
# release-tagged acceptance suite. Failure at any stage aborts the run
# with a non-zero exit; make's default -e discipline flows the exit code
# up unmodified.
release-validate: release-validate-probe release-validate-build release-validate-run
	@echo "release-validate: OK"

# release-validate-probe is the fail-fast sidecar reachability check. Uses
# curl with a per-request timeout so a missing backend surfaces within
# $(RELEASE_PROBE_TIMEOUT) seconds naming which one. The script lives
# inline (no scripts/ wrapper) so the target is self-contained; the shell
# logic is small and the sidecars are only two endpoints.
release-validate-probe:
	@echo "release-validate: probing sidecars (fail-fast, ~$(RELEASE_PROBE_TIMEOUT)s per backend)..."
	@echo "  TEI       $(RECALL_TEI_ENDPOINT)/info"
	@curl --silent --show-error --fail --max-time $(RELEASE_PROBE_TIMEOUT) \
		"$(RECALL_TEI_ENDPOINT)/info" > /dev/null \
		|| { \
			echo "release-validate: TEI backend unreachable at $(RECALL_TEI_ENDPOINT) — start the TEI sidecar (or override RECALL_TEI_ENDPOINT) and retry" >&2; \
			exit 1; \
		}
	@echo "  llama     $(RECALL_LLM_ENDPOINT)/health"
	@curl --silent --show-error --fail --max-time $(RELEASE_PROBE_TIMEOUT) \
		"$(RECALL_LLM_ENDPOINT)/health" > /dev/null \
		|| { \
			echo "release-validate: llama-server backend unreachable at $(RECALL_LLM_ENDPOINT) — start the llama-server sidecar (or override RECALL_LLM_ENDPOINT) and retry" >&2; \
			exit 1; \
		}
	@echo "release-validate: sidecars reachable"

# release-validate-build compiles the recall binary. The testkit harness
# also builds it lazily on first StartServe, but doing it here surfaces
# a compile failure with the make target's error stream rather than
# buried in a per-test build cache warning.
release-validate-build:
	@echo "release-validate: building ./cmd/recall..."
	@go build ./cmd/recall

# release-validate-run executes the release-tagged acceptance suite. The
# build tag `release` gates every release-tier test; untagged `go test`
# runs skip them entirely. Env vars are propagated so the testkit release
# harness reads endpoints from process env (subtask t3.o7w.yr.qt.5m).
release-validate-run:
	@echo "release-validate: running release-tagged acceptance suite (timeout $(RELEASE_TEST_TIMEOUT))..."
	@RECALL_TEI_ENDPOINT="$(RECALL_TEI_ENDPOINT)" \
	 RECALL_LLM_ENDPOINT="$(RECALL_LLM_ENDPOINT)" \
	 RECALL_RELEASE_DRAIN_TIMEOUT="$(RECALL_RELEASE_DRAIN_TIMEOUT)" \
	 go test -tags release -timeout $(RELEASE_TEST_TIMEOUT) -v $(RELEASE_TEST_PKG)
