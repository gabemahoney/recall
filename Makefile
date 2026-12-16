# recall — Makefile
#
# The ONE documented release-validation entry point:
#
#   make release-validate
#
# Runs the release-tier acceptance suite against real TEI + llama-server
# sidecars that MUST already be running on the loopback interface. The
# target NEVER launches or manages sidecars — by design they are expected
# running; this target validates their reachability and fails fast (within
# ~10s) naming the missing backend when it cannot reach one.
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
# Deployment validated: the sidecars the recall supervisor runs — the
# embedder (TEI) on a GPU (a MIG device or a whole GPU; never on the CPU)
# and the chunker (llama-server) where chunker.device_mode puts it (the CPU
# by default, or a GPU). Both MUST be live before this target runs; release
# validation needs the embedder and the chunker.
#
# Runtime: the reachability probe returns in ~1s on a warm loopback backend
# and fails fast within ~10s when a backend is missing. Full test-suite
# runtime scales with corpus size and backend throughput; the
# RELEASE_TEST_TIMEOUT ceiling below is deliberately generous to accommodate
# slower hosts or larger corpora.
#
# Drain-budget override: set RECALL_RELEASE_DRAIN_TIMEOUT (Go duration
# string, e.g. "1h", "45m") to override the testkit default at process
# scope. Prefer this over editing constants when tuning for a given host.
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
# never dials backends). The Topic lock fixture's workload-derived budget is
# about 6h10m, including its own 1.5x margin. An earlier run measured about
# 2h36m for the rest of the command; reserving 1.5x that remainder brings the
# combined reservation to about 10h4m. Twelve hours leaves nearly two further
# hours for probes, build, slower backends and cleanup. This is a ceiling, not a
# measured complete runtime. Reconcile it to >=1.5x a COMPLETE authorized run
# before establishing the final full-workload budget.
RELEASE_TEST_TIMEOUT ?= 12h

# The release-tagged acceptance package, passed to go test as one argument.
RELEASE_TEST_PKG ?= ./test/acceptance/

# ---------------------------------------------------------------------------
# eval-live: live Claude smoke gate
# ---------------------------------------------------------------------------
#
# Sequenced: probe (claude CLI on PATH) → build recall binary → run the
# eval_live-tagged smoke test in ./test/eval/harness/. The `eval_live`
# build tag is the ONLY gate that lets the harness dial the real Claude
# CLI; untagged `go test ./...` NEVER dials Claude — it compiles the
# stubs in batch_stub_test.go and skips the live smoke entirely. This
# target flips the tag.
#
# Subscription-auth enforcement: the run stage explicitly UNSETS ANTHROPIC_API_KEY,
# ANTHROPIC_BASE_URL, and ANTHROPIC_MODEL in the child env (env -u style)
# so the smoke exercises the OAuth / subscription auth path against the
# default Anthropic endpoint deterministically, regardless of the
# caller's shell. The planner model is not left to the CLI default: the
# invoker pins it with --model (PlannerModel in
# test/eval/harness/invoker.go) and fails the run when the planner ran
# on another model or an unrecognized one, ended in error, or had an
# unrecovered violation (test/eval/README.md, Planner guard).
# The live smoke contract still unsets all three: a set BASE_URL would
# silently redirect the run off the sanctioned path just as a
# re-injected key would. env -u tolerates any of them
# being already unset. This is a hermetic guarantee, not a fail-loud
# check on the operator — silently re-injecting any of these would defeat
# the subscription-auth guarantee and is out of scope here.
#
# Login-failure semantics: if `claude` is on PATH but the CLI is not
# logged in (or the session is expired), the probe cannot cheaply tell
# — there is no headless "am I authed?" subcommand that both exits fast
# and does not consume tokens. Login failures therefore surface at run
# time as the smoke's whole-batch abort (the harness reports "batch:
# invoker failed", quoting the reason the CLI gives, and fails the
# test). Run `claude` interactively once to authenticate before
# invoking this target on a fresh box.

# Test timeout for the eval_live smoke. The batch budget in the harness
# is ~15 minutes (state build + per-query execute + LLM-judge grade);
# 30m gives comfortable headroom for slower boxes or a chatty judge.
# Overridable on the make CLI — set to a small value (e.g. 5s) to smoke-
# test the target wiring without paying for a full live run.
EVAL_LIVE_TEST_TIMEOUT ?= 30m

# The eval_live-tagged smoke package, passed to go test as one argument.
EVAL_LIVE_TEST_PKG ?= ./test/eval/harness/

# install directories (see the install section below). Override on the make
# CLI so tests never touch the real ones. install writes the binary and the
# two supervisor scripts into RECALL_INSTALL_BIN_DIR and recall's autostart
# entry into RECALL_INSTALL_AUTOSTART_DIR. It also installs the systemd
# user unit and default.target.wants link under the config home, without
# calling a manager client or enabling linger. Into RECALL_INSTALL_STATE_DIR it
# writes only an empty visibility.yaml, and only when that file is absent
# and the state directory is not a connector deployment (the visibility step
# in the install section below).
#
# RECALL_INSTALL_HELPER_BIN is the binary that runs the visibility step
# (`<binary> install visibility-config --state-dir <state dir>`). Empty, the
# default, means the binary install has just written,
# RECALL_INSTALL_BIN_DIR/recall. It is the test seam for fixtures whose
# installed binary is not recall; an override must be an absolute path to an
# executable file.
#
# RECALL_INSTALL_STATE_DIR follows recall's own state-dir resolution order:
# RECALL_STATE_DIR when set and non-empty, else $XDG_DATA_HOME/recall, else
# $HOME/.local/share/recall.
#
# Every install path is taken literally, never as make or shell syntax: an
# override set on the make CLI or in the environment is read with
# $(value ...), so make does not expand a `$` in it, and the defaults read
# HOME, XDG_CONFIG_HOME, XDG_DATA_HOME and RECALL_STATE_DIR the same way.
# The literal paths reach the install and help recipes only through their
# environment (the exported recall_install_* variables below), never pasted
# into recipe text, so no character in a path (", `, $, \, %, a newline) is
# ever parsed or run by the shell.
RECALL_INSTALL_BIN_DIR ?= $(value HOME)/.local/bin
RECALL_INSTALL_AUTOSTART_DIR ?= $(or $(value XDG_CONFIG_HOME),$(value HOME)/.config)/autostart
RECALL_INSTALL_STATE_DIR ?= $(or $(value RECALL_STATE_DIR),$(if $(value XDG_DATA_HOME),$(value XDG_DATA_HOME)/recall),$(value HOME)/.local/share/recall)
RECALL_INSTALL_HELPER_BIN ?=

# Supervisor assets install places. These are not overrides: the
# names are fixed, and the supervisor config goes where `recall supervise
# run` reads it, $XDG_CONFIG_HOME/recall/supervisor.yaml, or
# $HOME/.config/recall/supervisor.yaml when XDG_CONFIG_HOME is unset or
# empty (tests isolate it through a test-owned XDG_CONFIG_HOME or HOME).
# Each asset is a tracked file in deploy/, copied from the checkout.
install_supervisor_config = $(or $(value XDG_CONFIG_HOME),$(value HOME)/.config)/recall/supervisor.yaml
install_loop_script = recall-supervise-loop
install_start_script = recall-supervise-start
install_autostart_entry = recall-supervise.desktop
install_service_unit = recall-supervise.service
install_systemd_dir = $(or $(value XDG_CONFIG_HOME),$(value HOME)/.config)/systemd/user
install_supervisor_template = supervisor.yaml
install_bin_dir_placeholder = @RECALL_INSTALL_BIN_DIR@
install_deploy_assets = $(install_loop_script) $(install_start_script) $(install_autostart_entry) $(install_supervisor_template) $(install_service_unit)

# literal NAME: NAME's text exactly as the caller gave it. A command-line
# or environment value is read with $(value ...) (no make expansion); a
# makefile default is expanded, which is safe because the defaults above
# are plain text or read their inputs only with $(value ...).
literal = $(if $(filter file,$(origin $1)),$($1),$(value $1))

# HOME, XDG_CONFIG_HOME, XDG_DATA_HOME and RECALL_STATE_DIR stay in every
# recipe's environment (go needs HOME, for one), but make would expand a
# command-line value to export it, running any make function written in
# it. So each one given on the make CLI is replaced by a simply-expanded
# copy of its literal text and exported explicitly (an override is not
# exported by default); make exports a simply-expanded value as-is. A value
# from the environment is already exported unexpanded and is left alone.
$(foreach v,HOME XDG_CONFIG_HOME XDG_DATA_HOME RECALL_STATE_DIR,$(if $(filter command line,$(origin $v)),$(eval override $v := $$(value $v))$(eval export $v)))

# The help, install, release-validate and eval-live recipes read every
# override from these exported, simply-expanded variables
# ($recall_install_bin_dir, $recall_tei_endpoint etc.). make exports a
# simply-expanded value as-is, so the text is never re-expanded by make nor
# pasted into shell source. The overrides themselves are not exported:
# make would expand a command-line value to put it in a recipe's
# environment, running any make function written in it.
# release-validate-run hands the endpoints and the drain timeout to go test
# under their own names.
unexport RECALL_INSTALL_BIN_DIR RECALL_INSTALL_AUTOSTART_DIR RECALL_INSTALL_STATE_DIR RECALL_INSTALL_HELPER_BIN \
	RECALL_TEI_ENDPOINT RECALL_LLM_ENDPOINT RECALL_RELEASE_DRAIN_TIMEOUT \
	RELEASE_PROBE_TIMEOUT RELEASE_TEST_TIMEOUT RELEASE_TEST_PKG \
	EVAL_LIVE_TEST_TIMEOUT EVAL_LIVE_TEST_PKG
install help: export recall_install_bin_dir := $(call literal,RECALL_INSTALL_BIN_DIR)
install help: export recall_install_autostart_dir := $(call literal,RECALL_INSTALL_AUTOSTART_DIR)
install help: export recall_install_state_dir := $(call literal,RECALL_INSTALL_STATE_DIR)
install help: export recall_install_helper_bin := $(call literal,RECALL_INSTALL_HELPER_BIN)
install help: export recall_install_config := $(install_supervisor_config)
install help: export recall_install_systemd_dir := $(install_systemd_dir)
help release-validate-probe release-validate-run: export recall_tei_endpoint := $(call literal,RECALL_TEI_ENDPOINT)
help release-validate-probe release-validate-run: export recall_llm_endpoint := $(call literal,RECALL_LLM_ENDPOINT)
help release-validate-probe: export release_probe_timeout := $(call literal,RELEASE_PROBE_TIMEOUT)
help release-validate-run: export release_test_timeout := $(call literal,RELEASE_TEST_TIMEOUT)
release-validate-run: export release_test_pkg := $(call literal,RELEASE_TEST_PKG)
release-validate-run: export recall_release_drain_timeout := $(call literal,RECALL_RELEASE_DRAIN_TIMEOUT)
help eval-live-run: export eval_live_test_timeout := $(call literal,EVAL_LIVE_TEST_TIMEOUT)
eval-live-run: export eval_live_test_pkg := $(call literal,EVAL_LIVE_TEST_PKG)

.PHONY: release-validate release-validate-probe release-validate-build \
	release-validate-run \
	eval-live eval-live-probe eval-live-build eval-live-run \
	fmt-check \
	install \
	help

help:
	@echo "Targets:"
	@echo "  release-validate         Run the release-tier acceptance suite."
	@echo "                           Sidecars (TEI + llama-server) MUST be"
	@echo "                           running; the probe fails fast otherwise."
	@echo "  eval-live                Run the live Claude smoke (eval_live tag)."
	@echo "                           Requires \`claude\` on PATH and an"
	@echo "                           interactively-authenticated CLI session."
	@echo "                           Untagged \`go test ./...\` never dials"
	@echo "                           Claude — this target is the only gate."
	@echo "  fmt-check                Fail if ANY committed Go file is not"
	@echo "                           gofmt-clean or does not parse, repo-wide."
	@echo "                           Names the offending files and shows"
	@echo "                           gofmt's errors. Read-only (never writes)."
	@echo "  install                  Build recall from main's commit or an annotated"
	@echo "                           vX.Y.Z or vX.Y.Z-rc.N tag's commit (VCS-stamped)"
	@echo "                           and atomically replace RECALL_INSTALL_BIN_DIR/recall."
	@echo "                           Also installs, each by write-then-rename, the"
	@echo "                           respawn loop and start command (recall-supervise-loop,"
	@echo "                           recall-supervise-start) beside the binary and"
	@echo "                           recall-supervise.desktop into RECALL_INSTALL_AUTOSTART_DIR,"
	@echo "                           and creates supervisor.yaml from the template only"
	@echo "                           when absent (never overwrites it). Then writes an"
	@echo "                           empty visibility.yaml into RECALL_INSTALL_STATE_DIR"
	@echo "                           only when it is absent and the state directory is"
	@echo "                           not a connector deployment; otherwise warns."
	@echo "                           Refuses unless HEAD is local main's commit or an"
	@echo "                           annotated vX.Y.Z or vX.Y.Z-rc.N tag points at it,"
	@echo "                           and tracked files are clean. Restarts nothing: to run the new"
	@echo "                           version, recall supervise stop, then the start command."
	@echo "                           Read back: go version -m <install dir>/recall"
	@echo ""
	@echo "User service: recall-supervise.service is installed and enabled for the next"
	@echo "user-manager start. For headless boot, run loginctl enable-linger yourself."
	@echo "An existing manager needs systemctl --user daemon-reload. Install starts nothing."
	@echo "Install directories (override on the make CLI):"
	@echo "  RECALL_INSTALL_BIN_DIR       default \$$HOME/.local/bin"
	@printf '%s\n' "                               (now: $$recall_install_bin_dir)"
	@echo "  RECALL_INSTALL_AUTOSTART_DIR default \$${XDG_CONFIG_HOME:-\$$HOME/.config}/autostart"
	@printf '%s\n' "                               (now: $$recall_install_autostart_dir)"
	@echo "  supervisor.yaml (not an override; set XDG_CONFIG_HOME to move it)"
	@echo "                               \$${XDG_CONFIG_HOME:-\$$HOME/.config}/recall/supervisor.yaml"
	@printf '%s\n' "                               (now: $$recall_install_config)"
	@echo "  RECALL_INSTALL_STATE_DIR     default \$$RECALL_STATE_DIR, else \$$XDG_DATA_HOME/recall,"
	@echo "                               else \$$HOME/.local/share/recall"
	@printf '%s\n' "                               (now: $$recall_install_state_dir)"
	@echo "  RECALL_INSTALL_HELPER_BIN    binary that runs the visibility.yaml step;"
	@echo "                               default (empty) RECALL_INSTALL_BIN_DIR/recall, just installed"
	@printf '%s\n' "                               (now: $${recall_install_helper_bin:-$$recall_install_bin_dir/recall})"
	@echo ""
	@echo "Env vars (override on the make CLI):"
	@printf '%s\n' "  RECALL_TEI_ENDPOINT   default $$recall_tei_endpoint"
	@printf '%s\n' "  RECALL_LLM_ENDPOINT   default $$recall_llm_endpoint"
	@printf '%s\n' "  RELEASE_PROBE_TIMEOUT default $$release_probe_timeout (seconds)"
	@printf '%s\n' "  RELEASE_TEST_TIMEOUT  default $$release_test_timeout (go test -timeout)"
	@echo "  RECALL_RELEASE_DRAIN_TIMEOUT   Go duration string (e.g. \"1h\") — overrides"
	@echo "                                 the testkit corpus load-and-drain default."
	@printf '%s\n' "  EVAL_LIVE_TEST_TIMEOUT default $$eval_live_test_timeout (go test -timeout for eval-live)"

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
	@printf '%s\n' "release-validate: probing sidecars (fail-fast, ~$${release_probe_timeout}s per backend)..."
	@printf '%s\n' "  TEI       $$recall_tei_endpoint/info"
	@curl --silent --show-error --fail --max-time "$$release_probe_timeout" \
		"$$recall_tei_endpoint/info" > /dev/null \
		|| { \
			printf '%s\n' "release-validate: TEI backend unreachable at $$recall_tei_endpoint — start the TEI sidecar (or override RECALL_TEI_ENDPOINT) and retry" >&2; \
			exit 1; \
		}
	@printf '%s\n' "  llama     $$recall_llm_endpoint/health"
	@curl --silent --show-error --fail --max-time "$$release_probe_timeout" \
		"$$recall_llm_endpoint/health" > /dev/null \
		|| { \
			printf '%s\n' "release-validate: llama-server backend unreachable at $$recall_llm_endpoint — start the llama-server sidecar (or override RECALL_LLM_ENDPOINT) and retry" >&2; \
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
# harness reads endpoints from process env.
release-validate-run:
	@printf '%s\n' "release-validate: running release-tagged acceptance suite (timeout $$release_test_timeout)..."
	@RECALL_TEI_ENDPOINT="$$recall_tei_endpoint" \
	 RECALL_LLM_ENDPOINT="$$recall_llm_endpoint" \
	 RECALL_RELEASE_DRAIN_TIMEOUT="$$recall_release_drain_timeout" \
	 go test -tags release -timeout "$$release_test_timeout" -v "$$release_test_pkg"

# eval-live is the ONE documented live-Claude smoke entry point.
# Sequenced: probe (claude CLI present) → build recall binary →
# eval_live-tagged smoke. Failure at any stage aborts non-zero naming
# the failed precondition; make's default -e discipline flows the exit
# code up unmodified.
eval-live: eval-live-probe eval-live-build eval-live-run
	@echo "eval-live: OK"

# eval-live-probe verifies `claude` is on PATH and prints its version.
# There is no cheap headless auth check (`claude` has no non-interactive
# "am I logged in?" subcommand that does not consume tokens), so login
# failures surface at run time as the smoke's whole-batch abort — see
# the header commentary above.
eval-live-probe:
	@echo "eval-live: probing for claude CLI..."
	@command -v claude > /dev/null 2>&1 \
		|| { \
			echo "eval-live: \`claude\` not found on PATH — install the Claude Code CLI (https://docs.claude.com/en/docs/claude-code) and retry" >&2; \
			exit 1; \
		}
	@echo "  claude    $$(command -v claude)"
	@echo "  version   $$(claude --version 2>&1 | head -n1)"

# eval-live-build compiles the recall binary. The harness also builds
# it lazily on first invocation, but doing it here surfaces a compile
# failure with the make target's error stream rather than buried in a
# per-test build cache warning.
eval-live-build:
	@echo "eval-live: building ./cmd/recall..."
	@go build ./cmd/recall

# eval-live-run executes the eval_live-tagged smoke. The build tag
# `eval_live` gates the live-Claude smoke; untagged `go test` never
# dials Claude. ANTHROPIC_API_KEY, ANTHROPIC_BASE_URL, and
# ANTHROPIC_MODEL are UNSET in the child env via `env -u` so the
# subscription auth path against the default endpoint is exercised
# deterministically regardless of the caller's shell state; the planner
# model is pinned by the invoker's --model, not left to a default. -count=1
# defeats go test result caching: without it a repeat run with no
# source changes silently replays the previous run's log instead of
# dialing Claude, which makes variance/baseline reruns meaningless.
eval-live-run:
	@printf '%s\n' "eval-live: running eval_live-tagged smoke (timeout $$eval_live_test_timeout; ANTHROPIC_API_KEY/BASE_URL/MODEL unset)..."
	@env -u ANTHROPIC_API_KEY -u ANTHROPIC_BASE_URL -u ANTHROPIC_MODEL \
	 go test -tags eval_live -count=1 -timeout "$$eval_live_test_timeout" -v "$$eval_live_test_pkg"

# ---------------------------------------------------------------------------
# fmt-check: repo-wide gofmt gate
# ---------------------------------------------------------------------------
#
# `gofmt -l .` lists every Go file under the repo root whose formatting
# differs from gofmt's canonical form; it prints NOTHING and exits zero when
# the tree is clean. This target turns a non-empty listing into a loud,
# non-zero failure that NAMES the offending files.
#
# Unparseable files fail too. gofmt cannot format-check a file
# that does not parse: it writes the parse error to STDERR, exits 2, and
# lists nothing on stdout for that file, so a stdout-only check passed it.
# This target merges gofmt's stderr into the captured output (`2>&1`) and
# fails on EITHER a non-zero gofmt exit OR any output at all, echoing
# gofmt's text so the error is never swallowed. A missing gofmt binary
# (shell exit 127) fails the same way instead of passing vacuously.
#
# Why this exists: `go vet` does not check formatting, so the repo's standard
# verification path (`go build ./... && go vet ./... && go test ./...`) cannot
# catch unformatted committed code on its own. Prior format drift accumulated
# silently because each change's own check was scoped to the files that change
# touched — repo-wide drift was invisible by construction. This gate is
# deliberately REPO-WIDE (the `.` argument walks the whole tree), never
# file-scoped, closing exactly that hole.
#
# Read-only: this target NEVER writes (no `gofmt -w`). It reports and fails
# so the fix is a deliberate `gofmt -w` by a human/agent, not a silent
# in-place rewrite mid-verification. Run `gofmt -w .` to fix, then re-run.
#
# Complementary to the Go test enforcing the same invariant so that
# untagged `go test ./...` also catches drift:
# both read the same `gofmt -l` signal (combined stdout+stderr, non-zero
# exit fails) over the same tree, so they agree by construction and never
# conflict. The test makes drift fail the standard suite; this target gives
# a fast, standalone, dependency-free check (no Go test build required) for
# local use and CI wiring.
fmt-check:
	@echo "fmt-check: checking repo-wide gofmt cleanliness (gofmt -l .)..."
	@output="$$(gofmt -l . 2>&1)"; status=$$?; \
	if [ $$status -ne 0 ]; then \
		echo "fmt-check: \`gofmt -l .\` failed (exit $$status): a Go file does not parse, or gofmt could not run. gofmt output:" >&2; \
		echo "$$output" | sed 's/^/  /' >&2; \
		echo "fmt-check: fix the errors above, then re-run." >&2; \
		exit 1; \
	fi; \
	if [ -n "$$output" ]; then \
		echo "fmt-check: the following Go files are not gofmt-clean:" >&2; \
		echo "$$output" | sed 's/^/  /' >&2; \
		echo "fmt-check: run \`gofmt -w .\` to fix, then re-run." >&2; \
		exit 1; \
	fi
	@echo "fmt-check: all Go files are gofmt-clean"

# ---------------------------------------------------------------------------
# install: build recall from main's commit, or from a commit an annotated
# vX.Y.Z or vX.Y.Z-rc.N tag points at, into the install directory and
# install the supervisor assets
# ---------------------------------------------------------------------------
#
#   make install
#   make install RECALL_INSTALL_BIN_DIR=/some/absolute/dir \
#                RECALL_INSTALL_AUTOSTART_DIR=/other/absolute/dir \
#                RECALL_INSTALL_STATE_DIR=/state/absolute/dir \
#                RECALL_INSTALL_HELPER_BIN=/absolute/recall   # overrides
#
# Read-back (the one documented command; shows vcs.revision and
# vcs.modified from Go's embedded build info):
#
#   go version -m "$HOME/.local/bin/recall"
#
# What it installs (<bin> = RECALL_INSTALL_BIN_DIR, <autostart> =
# RECALL_INSTALL_AUTOSTART_DIR, <config> = $XDG_CONFIG_HOME/recall/
# supervisor.yaml, or $HOME/.config/recall/supervisor.yaml when
# XDG_CONFIG_HOME is unset or empty):
#   <bin>/recall                       the VCS-stamped binary
#   <bin>/recall-supervise-loop        deploy/recall-supervise-loop, the
#                                      flock-guarded respawn loop
#   <bin>/recall-supervise-start       deploy/recall-supervise-start, the
#                                      documented start command
#   <autostart>/recall-supervise.desktop
#                                      deploy/recall-supervise.desktop with
#                                      its @RECALL_INSTALL_BIN_DIR@
#                                      placeholder replaced by <bin>, so its
#                                      Exec runs <bin>/recall-supervise-start
#   <config home>/systemd/user/recall-supervise.service
#                                      foreground user unit, enabled by a
#                                      default.target.wants relative symlink
#   <config>                           deploy/supervisor.yaml, created only
#                                      when <config> is absent (no file and
#                                      no symlink there); an existing one is
#                                      never overwritten or touched
# The user unit is written to $XDG_CONFIG_HOME/systemd/user (or
# $HOME/.config/systemd/user) and enabled with a relative symlink in
# default.target.wants. Install never calls systemctl or loginctl and
# never enables linger. An existing manager needs an operator daemon-reload.
# The binary, both scripts, user unit and autostart entry are each written to a
# temp file beside the destination and renamed over it (a new inode), so a
# running respawn loop keeps reading the script it started with and a
# running process keeps the binary it exec'd.
#
# What it writes into the state directory (<state> =
# RECALL_INSTALL_STATE_DIR), through the visibility step:
#   <state>/visibility.yaml            empty (every visibility default), only
#                                      when absent and <state> is not a
#                                      connector deployment: no instance in
#                                      <state>/connectors.yaml and the
#                                      enforcement latch unset, read without
#                                      creating or migrating the database (a
#                                      missing database, or one older than
#                                      the latch, reads as unset). <state> is
#                                      created first when missing. An existing
#                                      file, whatever its content, is never
#                                      touched. In a connector deployment, or
#                                      when that cannot be established (an
#                                      invalid connectors.yaml, an unreadable
#                                      database), a missing file is never
#                                      recreated: install warns and non-admin
#                                      reads stay refused until the operator
#                                      writes it.
# The step runs `<helper> install visibility-config --state-dir=<state>`,
# where <helper> is RECALL_INSTALL_HELPER_BIN, by default the <bin>/recall
# just installed. That hidden, CLI-only recall command makes the decision
# (recall's config loaders and latch schema), writes the file with an
# exclusive create, and prints its own line.
#
# Sequence, starting in the checkout make runs in (its working directory):
#   1. Checkout-state gate (read-only queries only: `realpath -m`, git
#      rev-parse, git for-each-ref and `git --no-optional-locks status
#      --porcelain`; no identity needed, no
#      hooks, works in a primary checkout and in a linked worktree). Nothing
#      on disk changes before it passes.
#      - RECALL_INSTALL_STATE_DIR must be an absolute path, and an
#        overridden RECALL_INSTALL_HELPER_BIN an absolute path to an
#        executable file.
#      - RECALL_INSTALL_BIN_DIR, RECALL_INSTALL_AUTOSTART_DIR, the user unit
#        and enablement directories, and <config>
#        must be absolute paths outside the checkout. Each (for <config>,
#        its directory) and the checkout root (`git rev-parse
#        --show-toplevel`) are resolved to physical paths with GNU
#        `realpath -m` (symlinks followed; the directories need not exist
#        yet). The checkout root itself or any path below it refuses: a
#        temp file there would be an untracked file to `go build`, which
#        would stamp the build modified and abort on the stamp check.
#      - RECALL_INSTALL_BIN_DIR must not contain a newline, ", `, $, \ or
#        %: the autostart entry's Exec line quotes it, and those would need
#        desktop-entry escaping. The check sees the path exactly as given
#        (a `$` is not expanded by make; the path reaches the recipe through
#        its environment, never as shell text), so such a path is refused
#        with nothing run and nothing written.
#      - HEAD must resolve to a commit, and that commit (the accepted
#        commit) must be either:
#          (a) the commit the local branch `main` resolves to, or
#          (b) the commit an annotated release tag points at directly:
#              a ref refs/tags/<name> whose object is a tag
#              object (a lightweight tag never qualifies) that names
#              <name> and whose own header says it tags HEAD's commit
#              (type commit; a tag of a tag never qualifies, whatever
#              the git version), where <name> is strictly
#              vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N (digits only,
#              no leading zeros; N is positive). No other prerelease or
#              build suffix qualifies: v0.1.1 and v0.1.1-rc.1 qualify;
#              v0.1, v00.1.1, v0.1.1-rc1, v0.1.1-rc.0, v0.1.1-rc.01,
#              v0.1.1-beta.1, v0.1.1+build and release-0.1.1 do not.
#        (a) is checked first; (b) is the upgrade path on a host whose
#        local `main` is older than the tag, and also accepts when local
#        `main` does not exist. Any qualifying tag on the commit accepts;
#        final tags take precedence over rc tags, then the first in
#        refname order is named. HEAD at the accepted commit under any
#        branch name, or detached, is accepted.
#        The refusal for a missing local `main` applies only when no tag
#        qualifies, including when HEAD does not resolve either; with
#        `main` present, an unresolvable HEAD gets the HEAD refusal.
#      - Any staged or unstaged change to a tracked file (modification,
#        addition to the index, deletion, rename, mode change, unmerged
#        path) refuses and lists the offending paths.
#      - The five deploy assets above must exist in the checkout.
#      - Untracked, non-ignored files only: proceeds, prints the warning
#        line below listing them, and the build is stamped modified (Go's
#        own vcs.modified rule). Gitignored files neither refuse, warn nor
#        mark the build modified.
#   2. Require local Go 1.26.x (GOTOOLCHAIN=local; never switch toolchains).
#      Create RECALL_INSTALL_BIN_DIR, RECALL_INSTALL_AUTOSTART_DIR, the
#      user-unit and enablement directories
#      (mkdir -p), and <config>'s directory only when <config> is absent,
#      only after the gate passes.
#   3. `go build -buildvcs=true -o <temp file> ./cmd/recall`. The
#      command-line -buildvcs=true overrides any -buildvcs in the caller's
#      GOFLAGS, so the binary is always VCS-stamped. The temp file is
#      created by mktemp INSIDE the install directory (same filesystem) as
#      `.recall.install.XXXXXXXXXX`; nothing is written into the checkout.
#      For a .git-file checkout, copy the entire working tree (including
#      untracked and ignored files) into `.recall.source.XXXXXXXXXX/tree`
#      beside the binary. Replace only the copy's .git file with a symlink
#      to the real Git directory: Go 1.26 discovers .git directories but
#      skips .git files. Git reads the real HEAD, index, objects and ignore
#      rules against the copied tree, without optional index writes. Require
#      its status to match the gate, then let Go stamp the build normally.
#      Remove the copy before installing anything. No clone, checkout,
#      synthetic commit, fabricated stamp or source-tree mutation is used.
#   4. Verify the temp binary's stamp (`go version -m`): vcs.revision must
#      equal the accepted commit (HEAD's commit, accepted as main's or as
#      the release tag's), and vcs.modified must equal the gate's verdict
#      (true iff untracked files were present). A missing or mismatched
#      stamp aborts.
#   5. chmod 0755 the binary. Write every asset to its own mktemp file
#      beside its destination (`.<name>.install.XXXXXXXXXX`): the two
#      scripts (mode 0755), the autostart entry and user unit (0644),
#      a temporary enablement symlink and, only when
#      <config> is absent, the config (0644).
#   6. Rename into place, each with `mv -f -T` (one rename(2)): the binary,
#      then the loop script, start script, autostart entry, user unit and
#      enablement symlink. A
#      reader sees the old file or the complete new one, never a partial
#      file. The config temp is moved with `mv -n -T`, which never replaces
#      an existing file; if one appeared since step 2 it is kept and the
#      temp removed.
#   7. Print what it did:
#        install: installed <bin>/recall
#          vcs.revision=<commit>
#          vcs.modified=<true|false>
#        install: installed <bin>/recall-supervise-loop
#        install: installed <bin>/recall-supervise-start
#        install: installed <autostart>/recall-supervise.desktop
#        install: created <config> from deploy/supervisor.yaml
#          (or: install: kept the existing <config> (never overwritten))
#   8. Visibility step: run <helper> (see above), which prints one of:
#        install: created <state>/visibility.yaml (empty: visibility defaults)
#        install: kept the existing <state>/visibility.yaml (never overwritten)
#        install: warning: <state>/visibility.yaml not created: ... (stderr)
#      then:
#        install: read back with: go version -m <bin>/recall
#        install: restarted nothing; to run the new version: <bin>/recall supervise stop && <bin>/recall-supervise-start
#
# Refusal lines (gate; stderr, exit non-zero, nothing on disk changed):
#   install: refused: install directory is not an absolute path: <dir>
#   install: refused: autostart directory is not an absolute path: <dir>
#   install: refused: supervisor config path is not an absolute path: <path> (check XDG_CONFIG_HOME and HOME)
#   install: refused: state directory is not an absolute path: <dir>
#   install: refused: helper binary is not an absolute path: <path>
#   install: refused: helper binary is not an executable file: <path>
#   install: refused: install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, ", `, $, \ or %): <dir>
#   install: refused: git not found on PATH
#   install: refused: go not found on PATH
#   install: refused: <cwd> is not inside a git work tree
#   install: refused: cannot resolve install directory: <dir>
#   install: refused: cannot resolve autostart directory: <dir>
#   install: refused: cannot resolve supervisor config directory: <dir>
#   install: refused: cannot resolve the checkout root
#   install: refused: install directory is inside the checkout: <dir>
#   install: refused: autostart directory is inside the checkout: <dir>
#   install: refused: supervisor config is inside the checkout: <path>
#   install: refused: local branch main does not resolve to a commit and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at HEAD
#   install: refused: HEAD does not resolve to a commit
#   install: refused: HEAD <commit> is not main <commit> and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at it
#   install: refused: git status failed
#   install: refused: tracked files have staged or unstaged changes:
#     <one porcelain status line per offending path>
#   install: refused: deploy asset missing from the checkout: deploy/<name>
#
# Dirty warning (stderr; install proceeds, build stamped modified):
#   install: warning: untracked files present; the build will be marked modified (vcs.modified=true):
#     <one path per line>
#
# Gate pass line (stdout), naming what HEAD's commit was accepted as:
#   install: checkout at main <commit> (modified=<true|false>)
#   install: checkout at tag vX.Y.Z <commit> (modified=<true|false>)
#   install: checkout at tag vX.Y.Z-rc.N <commit> (modified=<true|false>)
#
# Abort lines (after the gate; stderr, exit non-zero, temp files removed).
# Up to the first rename every previously installed file is byte-identical
# and the line ends "nothing replaced":
#   install: aborted: cannot determine the local Go version; nothing replaced
#   install: aborted: Go 1.26.x is required (found <version>); nothing replaced
#   install: aborted: cannot create install directory <dir>; nothing replaced
#   install: aborted: cannot create autostart directory <dir>; nothing replaced
#   install: aborted: cannot create supervisor config directory <dir>; nothing replaced
#   install: aborted: <target> is a directory; nothing replaced
#   install: aborted: cannot create temp file in <dir>; nothing replaced
#   install: aborted: cannot resolve the Git directory; nothing replaced
#   install: aborted: cannot create temporary source directory in <dir>; nothing replaced
#   install: aborted: cannot prepare temporary source directory; nothing replaced
#   install: aborted: temporary source status differs from the gate; nothing replaced
#   install: aborted: cannot remove temporary source directory <dir>; nothing replaced
#   install: aborted: go build failed; nothing replaced
#   install: aborted: cannot read build info from <temp file>; nothing replaced
#   install: aborted: stamp vcs.revision=<value|<missing>> is not <main|tag vX.Y.Z|tag vX.Y.Z-rc.N> <commit>; nothing replaced
#   install: aborted: stamp vcs.modified=<value|<missing>> is not the gate verdict <true|false>; nothing replaced
#   install: aborted: chmod failed; nothing replaced
#   install: aborted: cannot write <temp file>; nothing replaced
#   install: aborted: rename onto <bin>/recall failed; nothing replaced
#   install: aborted: interrupted; nothing replaced
# A failure after the binary's rename names what was already replaced:
#   install: aborted: rename onto <target> failed; already replaced: <targets>
#   install: aborted: cannot create <config>; already replaced: <targets>
# A failure of the visibility step (the helper exits non-zero only on an I/O
# failure, after its own error line, with nothing partially written):
#   install: aborted: visibility.yaml step failed; already replaced: <targets>
#
# Guarantees (later extensions of this target must keep them):
#   - Temp-file cleanup: an EXIT trap removes exactly the temp files and
#     any private source copy on failure or on SIGINT/SIGTERM/SIGHUP; after
#     the renames the trap has nothing left to remove. SIGKILL or a cleanup
#     I/O failure can leave a `.<name>.install.*` file or `.recall.source.*`
#     directory behind. Source cleanup errors name the directory; failure
#     to remove the copy after building aborts before any file is replaced.
#   - No build scratch in the checkout: .git-file installs use a private
#     copy beside the destination binary, requiring room for the working
#     tree (GNU cp uses copy-on-write when available). Go's own build cache
#     is used as-is and is never cleaned or swept.
#   - Restarts nothing: never starts, stops, signals or restarts any
#     process (serve, a supervisor, a respawn loop or any other program),
#     and never touches the supervisor control directory or its stop
#     marker. A running respawn loop keeps running the script it started
#     with; the documented restart step is `recall supervise stop`, then
#     the start command.
#   - Writes only the temp files and private source copy, the installed
#     files above, the user unit and its default.target.wants link,
#     <config> when absent and <state>/visibility.yaml under the
#     rule above (plus the directories holding them, when absent), apart
#     from the Go toolchain's own build cache and telemetry files; edits no
#     other file in those directories and no other program's files. It
#     never creates or migrates the state directory's database, and a
#     refused install runs no part of the visibility step.
#   - Idempotent: running it twice in a row is safe; the second run
#     replaces the binary with an identically stamped one and the scripts
#     autostart entry and user unit with identical bytes, enables the
#     unit again, and keeps <config> and
#     <state>/visibility.yaml.
#   - Requires GNU cp (-a, --reflink=auto) for the private copy, GNU mv (-T,
#     -n) so a directory or a symlink-to-directory at
#     a target is never moved into, and GNU realpath (-m) for the
#     inside-the-checkout check (without it the gate refuses).
install:
	@export GOTOOLCHAIN=local; \
	bindir="$$recall_install_bin_dir"; \
	autostartdir="$$recall_install_autostart_dir"; \
	config="$$recall_install_config"; \
	unitdir="$$recall_install_systemd_dir"; \
	unit_target="$$unitdir/$(install_service_unit)"; \
	wantsdir="$$unitdir/default.target.wants"; \
	unit_link="$$wantsdir/$(install_service_unit)"; \
	statedir="$$recall_install_state_dir"; \
	helper="$$recall_install_helper_bin"; \
	target="$$bindir/recall"; \
	loop_target="$$bindir/$(install_loop_script)"; \
	start_target="$$bindir/$(install_start_script)"; \
	desktop_target="$$autostartdir/$(install_autostart_entry)"; \
	configdir="$$(dirname -- "$$config")"; \
	case "$$bindir" in \
		/*) ;; \
		*) echo "install: refused: install directory is not an absolute path: $$bindir" >&2; exit 1 ;; \
	esac; \
	case "$$autostartdir" in \
		/*) ;; \
		*) echo "install: refused: autostart directory is not an absolute path: $$autostartdir" >&2; exit 1 ;; \
	esac; \
	case "$$config" in \
		/*) ;; \
		*) echo "install: refused: supervisor config path is not an absolute path: $$config (check XDG_CONFIG_HOME and HOME)" >&2; exit 1 ;; \
	esac; \
	case "$$statedir" in \
		/*) ;; \
		*) echo "install: refused: state directory is not an absolute path: $$statedir" >&2; exit 1 ;; \
	esac; \
	if [ -n "$$helper" ]; then \
		case "$$helper" in \
			/*) ;; \
			*) echo "install: refused: helper binary is not an absolute path: $$helper" >&2; exit 1 ;; \
		esac; \
		{ [ -f "$$helper" ] && [ -x "$$helper" ]; } \
			|| { echo "install: refused: helper binary is not an executable file: $$helper" >&2; exit 1; }; \
	else \
		helper="$$target"; \
	fi; \
	[ "$$(printf '%s' "$$bindir" | tr -d '\n"`$$\\%' | wc -c)" -eq "$$(printf '%s' "$$bindir" | wc -c)" ] \
		|| { echo "install: refused: install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, \", \`, \$$, \\ or %): $$bindir" >&2; exit 1; }; \
	command -v git > /dev/null 2>&1 \
		|| { echo "install: refused: git not found on PATH" >&2; exit 1; }; \
	command -v go > /dev/null 2>&1 \
		|| { echo "install: refused: go not found on PATH" >&2; exit 1; }; \
	[ "$$(git rev-parse --is-inside-work-tree 2> /dev/null)" = true ] \
		|| { echo "install: refused: $$(pwd) is not inside a git work tree" >&2; exit 1; }; \
	realbin="$$(realpath -m -- "$$bindir" 2> /dev/null)" || realbin=""; \
	[ -n "$$realbin" ] \
		|| { echo "install: refused: cannot resolve install directory: $$bindir" >&2; exit 1; }; \
	realautostart="$$(realpath -m -- "$$autostartdir" 2> /dev/null)" || realautostart=""; \
	[ -n "$$realautostart" ] \
		|| { echo "install: refused: cannot resolve autostart directory: $$autostartdir" >&2; exit 1; }; \
	realconfigdir="$$(realpath -m -- "$$configdir" 2> /dev/null)" || realconfigdir=""; \
	[ -n "$$realconfigdir" ] \
		|| { echo "install: refused: cannot resolve supervisor config directory: $$configdir" >&2; exit 1; }; \
	top="$$(git rev-parse --show-toplevel 2> /dev/null)" || top=""; \
	if [ -n "$$top" ]; then top="$$(realpath -m -- "$$top" 2> /dev/null)" || top=""; fi; \
	[ -n "$$top" ] \
		|| { echo "install: refused: cannot resolve the checkout root" >&2; exit 1; }; \
	case "$$realbin/" in \
		"$${top%/}"/*) echo "install: refused: install directory is inside the checkout: $$bindir" >&2; exit 1 ;; \
	esac; \
	case "$$realautostart/" in \
		"$${top%/}"/*) echo "install: refused: autostart directory is inside the checkout: $$autostartdir" >&2; exit 1 ;; \
	esac; \
	case "$$realconfigdir/" in \
		"$${top%/}"/*) echo "install: refused: supervisor config is inside the checkout: $$config" >&2; exit 1 ;; \
	esac; \
	for d in "$$unitdir" "$$wantsdir"; do \
		realunitdir="$$(realpath -m -- "$$d")" \
			|| { echo "install: refused: cannot resolve user unit directory: $$d" >&2; exit 1; }; \
		case "$$realunitdir/" in \
			"$${top%/}"/*) echo "install: refused: user unit directory is inside the checkout: $$d" >&2; exit 1 ;; \
		esac; \
	done; \
	main="$$(git rev-parse --verify --quiet 'refs/heads/main^{commit}')" || main=""; \
	head="$$(git rev-parse --verify --quiet 'HEAD^{commit}')" || head=""; \
	release_tag=""; \
	if [ -n "$$head" ]; then \
		release_tag="$$(git for-each-ref --format='%(objecttype) %(object) %(type) %(refname) %(tag)' refs/tags \
			| awk -v head="$$head" 'NF == 5 && $$1 == "tag" && $$2 == head && $$3 == "commit" && $$4 == ("refs/tags/" $$5) { \
				if ($$5 ~ /^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$/) { final = $$5; exit } \
				if (rc == "" && $$5 ~ /^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-rc\.[1-9][0-9]*$$/) rc = $$5 \
			} END { print (final != "" ? final : rc) }')" \
			|| release_tag=""; \
	fi; \
	if [ -n "$$main" ] && [ "$$head" = "$$main" ]; then \
		accepted="main"; \
	elif [ -n "$$release_tag" ]; then \
		accepted="tag $$release_tag"; \
	elif [ -z "$$main" ]; then \
		echo "install: refused: local branch main does not resolve to a commit and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at HEAD" >&2; exit 1; \
	elif [ -z "$$head" ]; then \
		echo "install: refused: HEAD does not resolve to a commit" >&2; exit 1; \
	else \
		echo "install: refused: HEAD $$head is not main $$main and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at it" >&2; exit 1; \
	fi; \
	status="$$(git --no-optional-locks status --porcelain=v1 --untracked-files=normal)" \
		|| { echo "install: refused: git status failed" >&2; exit 1; }; \
	tracked="$$(printf '%s\n' "$$status" | grep -v -e '^??' -e '^$$')"; \
	if [ -n "$$tracked" ]; then \
		echo "install: refused: tracked files have staged or unstaged changes:" >&2; \
		printf '%s\n' "$$tracked" | sed 's/^/  /' >&2; \
		exit 1; \
	fi; \
	for asset in $(install_deploy_assets); do \
		[ -f "deploy/$$asset" ] \
			|| { echo "install: refused: deploy asset missing from the checkout: deploy/$$asset" >&2; exit 1; }; \
	done; \
	untracked="$$(printf '%s\n' "$$status" | grep -e '^??' | cut -c4-)"; \
	modified=false; \
	if [ -n "$$untracked" ]; then \
		modified=true; \
		echo "install: warning: untracked files present; the build will be marked modified (vcs.modified=true):" >&2; \
		printf '%s\n' "$$untracked" | sed 's/^/  /' >&2; \
	fi; \
	echo "install: checkout at $$accepted $$head (modified=$$modified)"; \
	go_version="$$(go env GOVERSION)" \
		|| { echo "install: aborted: cannot determine the local Go version; nothing replaced" >&2; exit 1; }; \
	printf '%s\n' "$$go_version" | grep -Eq '^go1\.26\.[0-9]+$$' \
		|| { echo "install: aborted: Go 1.26.x is required (found $$go_version); nothing replaced" >&2; exit 1; }; \
	mkdir -p -- "$$bindir" \
		|| { echo "install: aborted: cannot create install directory $$bindir; nothing replaced" >&2; exit 1; }; \
	mkdir -p -- "$$autostartdir" \
		|| { echo "install: aborted: cannot create autostart directory $$autostartdir; nothing replaced" >&2; exit 1; }; \
	mkdir -p -- "$$unitdir" "$$wantsdir" \
		|| { echo "install: aborted: cannot create user unit directory $$unitdir; nothing replaced" >&2; exit 1; }; \
	for t in "$$target" "$$loop_target" "$$start_target" "$$desktop_target" "$$unit_target" "$$unit_link"; do \
		if [ -d "$$t" ]; then \
			echo "install: aborted: $$t is a directory; nothing replaced" >&2; exit 1; \
		fi; \
	done; \
	create_config=false; \
	if [ ! -e "$$config" ] && [ ! -L "$$config" ]; then \
		create_config=true; \
		mkdir -p -- "$$configdir" \
			|| { echo "install: aborted: cannot create supervisor config directory $$configdir; nothing replaced" >&2; exit 1; }; \
	fi; \
	tmp=""; tmp_loop=""; tmp_start=""; tmp_desktop=""; tmp_config=""; tmp_unit=""; tmp_link=""; source_copy=""; \
	cleanup_source() { \
		if [ -n "$$source_copy" ]; then \
			chmod -R u+w -- "$$source_copy" && rm -rf -- "$$source_copy" \
				|| { echo "install: aborted: cannot remove temporary source directory $$source_copy; nothing replaced" >&2; return 1; }; \
			source_copy=""; \
		fi; \
	}; \
	trap 'for f in "$$tmp" "$$tmp_loop" "$$tmp_start" "$$tmp_desktop" "$$tmp_config" "$$tmp_unit" "$$tmp_link"; do if [ -n "$$f" ]; then rm -f -- "$$f"; fi; done; cleanup_source' EXIT; \
	trap 'echo "install: aborted: interrupted; nothing replaced" >&2; exit 130' INT TERM HUP; \
	tmp="$$(mktemp -- "$$bindir/.recall.install.XXXXXXXXXX")" \
		|| { tmp=""; echo "install: aborted: cannot create temp file in $$bindir; nothing replaced" >&2; exit 1; }; \
	echo "install: building ./cmd/recall (VCS stamp forced on)..."; \
	if [ -f "$$top/.git" ]; then \
		gitdir="$$(git rev-parse --absolute-git-dir)" \
			|| { echo "install: aborted: cannot resolve the Git directory; nothing replaced" >&2; exit 1; }; \
		source_copy="$$(mktemp -d -- "$$bindir/.recall.source.XXXXXXXXXX")" \
			|| { source_copy=""; echo "install: aborted: cannot create temporary source directory in $$bindir; nothing replaced" >&2; exit 1; }; \
		{ cp -a --reflink=auto -- "$$top/." "$$source_copy/tree" \
			&& chmod u+w -- "$$source_copy/tree" \
			&& rm -- "$$source_copy/tree/.git" \
			&& ln -s -- "$$gitdir" "$$source_copy/tree/.git"; } \
			|| { echo "install: aborted: cannot prepare temporary source directory; nothing replaced" >&2; exit 1; }; \
		( export GIT_DIR="$$gitdir" GIT_WORK_TREE="$$source_copy/tree" GIT_OPTIONAL_LOCKS=0; \
			cd "$$source_copy/tree" || exit 1; \
			copy_status="$$(git status --porcelain=v1 --untracked-files=normal)" || exit 1; \
			[ "$$copy_status" = "$$status" ] \
				|| { echo "install: aborted: temporary source status differs from the gate; nothing replaced" >&2; exit 1; }; \
			go build -buildvcs=true -o "$$tmp" ./cmd/recall \
		) || { echo "install: aborted: go build failed; nothing replaced" >&2; exit 1; }; \
		cleanup_source || exit 1; \
	else \
		go build -buildvcs=true -o "$$tmp" ./cmd/recall \
			|| { echo "install: aborted: go build failed; nothing replaced" >&2; exit 1; }; \
	fi; \
	info="$$(go version -m "$$tmp")" \
		|| { echo "install: aborted: cannot read build info from $$tmp; nothing replaced" >&2; exit 1; }; \
	rev="$$(printf '%s\n' "$$info" | awk '$$1 == "build" && index($$2, "vcs.revision=") == 1 { print substr($$2, 14) }')"; \
	mod="$$(printf '%s\n' "$$info" | awk '$$1 == "build" && index($$2, "vcs.modified=") == 1 { print substr($$2, 14) }')"; \
	[ -n "$$rev" ] && [ "$$rev" = "$$head" ] \
		|| { echo "install: aborted: stamp vcs.revision=$${rev:-<missing>} is not $$accepted $$head; nothing replaced" >&2; exit 1; }; \
	[ -n "$$mod" ] && [ "$$mod" = "$$modified" ] \
		|| { echo "install: aborted: stamp vcs.modified=$${mod:-<missing>} is not the gate verdict $$modified; nothing replaced" >&2; exit 1; }; \
	chmod 0755 "$$tmp" \
		|| { echo "install: aborted: chmod failed; nothing replaced" >&2; exit 1; }; \
	tmp_loop="$$(mktemp -- "$$bindir/.$(install_loop_script).install.XXXXXXXXXX")" \
		|| { tmp_loop=""; echo "install: aborted: cannot create temp file in $$bindir; nothing replaced" >&2; exit 1; }; \
	{ cat -- "deploy/$(install_loop_script)" > "$$tmp_loop" && chmod 0755 "$$tmp_loop"; } \
		|| { echo "install: aborted: cannot write $$tmp_loop; nothing replaced" >&2; exit 1; }; \
	tmp_start="$$(mktemp -- "$$bindir/.$(install_start_script).install.XXXXXXXXXX")" \
		|| { tmp_start=""; echo "install: aborted: cannot create temp file in $$bindir; nothing replaced" >&2; exit 1; }; \
	{ cat -- "deploy/$(install_start_script)" > "$$tmp_start" && chmod 0755 "$$tmp_start"; } \
		|| { echo "install: aborted: cannot write $$tmp_start; nothing replaced" >&2; exit 1; }; \
	tmp_desktop="$$(mktemp -- "$$autostartdir/.$(install_autostart_entry).install.XXXXXXXXXX")" \
		|| { tmp_desktop=""; echo "install: aborted: cannot create temp file in $$autostartdir; nothing replaced" >&2; exit 1; }; \
	{ RECALL_INSTALL_EXEC_DIR="$$bindir" awk -v placeholder='$(install_bin_dir_placeholder)' \
		'{ out = ""; while ((i = index($$0, placeholder)) > 0) { out = out substr($$0, 1, i - 1) ENVIRON["RECALL_INSTALL_EXEC_DIR"]; $$0 = substr($$0, i + length(placeholder)) } print out $$0 }' \
		"deploy/$(install_autostart_entry)" > "$$tmp_desktop" && chmod 0644 "$$tmp_desktop"; } \
		|| { echo "install: aborted: cannot write $$tmp_desktop; nothing replaced" >&2; exit 1; }; \
	tmp_unit="$$(mktemp -- "$$unitdir/.$(install_service_unit).install.XXXXXXXXXX")" \
		|| { tmp_unit=""; echo "install: aborted: cannot create temp file in $$unitdir; nothing replaced" >&2; exit 1; }; \
	{ RECALL_INSTALL_EXEC_DIR="$$bindir" awk -v placeholder='$(install_bin_dir_placeholder)' \
		'{ out = ""; while ((i = index($$0, placeholder)) > 0) { out = out substr($$0, 1, i - 1) ENVIRON["RECALL_INSTALL_EXEC_DIR"]; $$0 = substr($$0, i + length(placeholder)) } print out $$0 }' \
		"deploy/$(install_service_unit)" > "$$tmp_unit" && chmod 0644 "$$tmp_unit"; } \
		|| { echo "install: aborted: cannot write $$tmp_unit; nothing replaced" >&2; exit 1; }; \
	tmp_link="$$(mktemp -- "$$wantsdir/.$(install_service_unit).install.XXXXXXXXXX")" \
		|| { tmp_link=""; echo "install: aborted: cannot create temp link in $$wantsdir; nothing replaced" >&2; exit 1; }; \
	{ rm -f -- "$$tmp_link" && ln -s -- "../$(install_service_unit)" "$$tmp_link"; } \
		|| { echo "install: aborted: cannot prepare user unit enablement; nothing replaced" >&2; exit 1; }; \
	if [ "$$create_config" = true ]; then \
		tmp_config="$$(mktemp -- "$$configdir/.$(install_supervisor_template).install.XXXXXXXXXX")" \
			|| { tmp_config=""; echo "install: aborted: cannot create temp file in $$configdir; nothing replaced" >&2; exit 1; }; \
		{ cat -- "deploy/$(install_supervisor_template)" > "$$tmp_config" && chmod 0644 "$$tmp_config"; } \
			|| { echo "install: aborted: cannot write $$tmp_config; nothing replaced" >&2; exit 1; }; \
	fi; \
	mv -f -T -- "$$tmp" "$$target" \
		|| { echo "install: aborted: rename onto $$target failed; nothing replaced" >&2; exit 1; }; \
	tmp=""; \
	replaced="$$target"; \
	mv -f -T -- "$$tmp_loop" "$$loop_target" \
		|| { echo "install: aborted: rename onto $$loop_target failed; already replaced: $$replaced" >&2; exit 1; }; \
	tmp_loop=""; \
	replaced="$$replaced $$loop_target"; \
	mv -f -T -- "$$tmp_start" "$$start_target" \
		|| { echo "install: aborted: rename onto $$start_target failed; already replaced: $$replaced" >&2; exit 1; }; \
	tmp_start=""; \
	replaced="$$replaced $$start_target"; \
	mv -f -T -- "$$tmp_desktop" "$$desktop_target" \
		|| { echo "install: aborted: rename onto $$desktop_target failed; already replaced: $$replaced" >&2; exit 1; }; \
	tmp_desktop=""; \
	replaced="$$replaced $$desktop_target"; \
	mv -f -T -- "$$tmp_unit" "$$unit_target" \
		|| { echo "install: aborted: rename onto $$unit_target failed; already replaced: $$replaced" >&2; exit 1; }; \
	tmp_unit=""; replaced="$$replaced $$unit_target"; \
	mv -f -T -- "$$tmp_link" "$$unit_link" \
		|| { echo "install: aborted: enable $$unit_target failed; already replaced: $$replaced" >&2; exit 1; }; \
	tmp_link=""; replaced="$$replaced $$unit_link"; \
	config_line="install: kept the existing $$config (never overwritten)"; \
	if [ -n "$$tmp_config" ]; then \
		mv -n -T -- "$$tmp_config" "$$config" \
			|| { echo "install: aborted: cannot create $$config; already replaced: $$replaced" >&2; exit 1; }; \
		if [ -e "$$tmp_config" ]; then \
			rm -f -- "$$tmp_config"; \
		else \
			config_line="install: created $$config from deploy/$(install_supervisor_template)"; \
		fi; \
		tmp_config=""; \
	fi; \
	echo "install: installed $$target"; \
	echo "  vcs.revision=$$rev"; \
	echo "  vcs.modified=$$mod"; \
	echo "install: installed $$loop_target"; \
	echo "install: installed $$start_target"; \
	echo "install: installed $$desktop_target"; \
	echo "install: installed $$unit_target (enabled for the next user-manager start)"; \
	echo "install: headless boot requires operator-enabled lingering: loginctl enable-linger"; \
	echo "install: reload an existing manager with systemctl --user daemon-reload"; \
	echo "$$config_line"; \
	"$$helper" install visibility-config --state-dir="$$statedir" \
		|| { echo "install: aborted: visibility.yaml step failed; already replaced: $$replaced" >&2; exit 1; }; \
	echo "install: read back with: go version -m $$target"; \
	echo "install: restarted nothing; to run the new version: $$target supervise stop && $$start_target"
