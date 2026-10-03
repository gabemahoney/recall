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

# ---------------------------------------------------------------------------
# eval-live: live Claude smoke gate (Epic E-ou8 / SR-13.5, SR-2.3)
# ---------------------------------------------------------------------------
#
# Sequenced: probe (claude CLI on PATH) → build recall binary → run the
# eval_live-tagged smoke test in ./test/eval/harness/. The `eval_live`
# build tag is the ONLY gate that lets the harness dial the real Claude
# CLI; untagged `go test ./...` NEVER dials Claude — it compiles the
# stubs in batch_stub_test.go and skips the live smoke entirely. This
# target flips the tag.
#
# SR-2.3 enforcement: the run stage explicitly UNSETS ANTHROPIC_API_KEY,
# ANTHROPIC_BASE_URL, and ANTHROPIC_MODEL in the child env (env -u style)
# so the smoke exercises the OAuth / subscription auth path against the
# default Anthropic endpoint and model deterministically, regardless of
# the caller's shell. The live smoke contract pins all three: a set
# BASE_URL or MODEL would silently redirect the run off the sanctioned
# path just as a re-injected key would. env -u tolerates any of them
# being already unset. This is a hermetic guarantee, not a fail-loud
# check on the operator — silently re-injecting any of these would defeat
# SR-2.3 and is out of scope here.
#
# Login-failure semantics: if `claude` is on PATH but the CLI is not
# logged in (or the session is expired), the probe cannot cheaply tell
# — there is no headless "am I authed?" subcommand that both exits fast
# and does not consume tokens. Login failures therefore surface at run
# time as the smoke's whole-batch abort (the harness reports "claude
# invocation failed" and fails the test). Run `claude` interactively
# once to authenticate before invoking this target on a fresh box.

# Test timeout for the eval_live smoke. The batch budget in the harness
# is ~15 minutes (state build + per-query execute + LLM-judge grade);
# 30m gives comfortable headroom for slower boxes or a chatty judge.
# Overridable on the make CLI — set to a small value (e.g. 5s) to smoke-
# test the target wiring without paying for a full live run.
EVAL_LIVE_TEST_TIMEOUT ?= 30m

# The eval_live-tagged smoke package.
EVAL_LIVE_TEST_PKG ?= ./test/eval/harness/

# install directories (see the install section below). Override on the make
# CLI so tests never touch the real ones. Only RECALL_INSTALL_BIN_DIR is
# written today; the autostart and state directories are reserved for the
# extensions that will act on them, and are resolved here so every caller
# agrees on one location.
#
# RECALL_INSTALL_STATE_DIR follows recall's own state-dir resolution order:
# RECALL_STATE_DIR when set and non-empty, else $XDG_DATA_HOME/recall, else
# $HOME/.local/share/recall.
RECALL_INSTALL_BIN_DIR ?= $(HOME)/.local/bin
RECALL_INSTALL_AUTOSTART_DIR ?= $(or $(XDG_CONFIG_HOME),$(HOME)/.config)/autostart
RECALL_INSTALL_STATE_DIR ?= $(or $(RECALL_STATE_DIR),$(if $(XDG_DATA_HOME),$(XDG_DATA_HOME)/recall),$(HOME)/.local/share/recall)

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
	@echo "  install                  Build recall from main's commit (VCS-stamped)"
	@echo "                           and atomically replace RECALL_INSTALL_BIN_DIR/recall."
	@echo "                           Refuses unless HEAD is main's commit and tracked"
	@echo "                           files are clean. Restarts nothing."
	@echo "                           Read back: go version -m <install dir>/recall"
	@echo ""
	@echo "Install directories (override on the make CLI):"
	@echo "  RECALL_INSTALL_BIN_DIR       default \$$HOME/.local/bin"
	@echo "                               (now: $(RECALL_INSTALL_BIN_DIR))"
	@echo "  RECALL_INSTALL_AUTOSTART_DIR default \$${XDG_CONFIG_HOME:-\$$HOME/.config}/autostart"
	@echo "                               (now: $(RECALL_INSTALL_AUTOSTART_DIR))"
	@echo "  RECALL_INSTALL_STATE_DIR     default \$$RECALL_STATE_DIR, else \$$XDG_DATA_HOME/recall,"
	@echo "                               else \$$HOME/.local/share/recall"
	@echo "                               (now: $(RECALL_INSTALL_STATE_DIR))"
	@echo ""
	@echo "Env vars (override on the make CLI):"
	@echo "  RECALL_TEI_ENDPOINT   default $(RECALL_TEI_ENDPOINT)"
	@echo "  RECALL_LLM_ENDPOINT   default $(RECALL_LLM_ENDPOINT)"
	@echo "  RELEASE_PROBE_TIMEOUT default $(RELEASE_PROBE_TIMEOUT) (seconds)"
	@echo "  RELEASE_TEST_TIMEOUT  default $(RELEASE_TEST_TIMEOUT) (go test -timeout)"
	@echo "  RECALL_RELEASE_DRAIN_TIMEOUT   Go duration string (e.g. \"1h\") — overrides"
	@echo "                                 the testkit corpus load-and-drain default."
	@echo "  EVAL_LIVE_TEST_TIMEOUT default $(EVAL_LIVE_TEST_TIMEOUT) (go test -timeout for eval-live)"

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
# ANTHROPIC_MODEL are UNSET in the child env via `env -u` so SR-2.3
# (subscription auth path, default endpoint + model) is exercised
# deterministically regardless of the caller's shell state. -count=1
# defeats go test result caching: without it a repeat run with no
# source changes silently replays the previous run's log instead of
# dialing Claude, which makes variance/baseline reruns meaningless.
eval-live-run:
	@echo "eval-live: running eval_live-tagged smoke (timeout $(EVAL_LIVE_TEST_TIMEOUT); ANTHROPIC_API_KEY/BASE_URL/MODEL unset)..."
	@env -u ANTHROPIC_API_KEY -u ANTHROPIC_BASE_URL -u ANTHROPIC_MODEL \
	 go test -tags eval_live -count=1 -timeout $(EVAL_LIVE_TEST_TIMEOUT) -v $(EVAL_LIVE_TEST_PKG)

# ---------------------------------------------------------------------------
# fmt-check: repo-wide gofmt gate (Bug b.vor)
# ---------------------------------------------------------------------------
#
# `gofmt -l .` lists every Go file under the repo root whose formatting
# differs from gofmt's canonical form; it prints NOTHING and exits zero when
# the tree is clean. This target turns a non-empty listing into a loud,
# non-zero failure that NAMES the offending files.
#
# Unparseable files fail too (Bug b.qx5). gofmt cannot format-check a file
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
# silently because each bee's own check was scoped to the files that bee
# touched — repo-wide drift was invisible by construction. This gate is
# deliberately REPO-WIDE (the `.` argument walks the whole tree), never
# file-scoped, closing exactly that hole.
#
# Read-only: this target NEVER writes (no `gofmt -w`). It reports and fails
# so the fix is a deliberate `gofmt -w` by a human/agent, not a silent
# in-place rewrite mid-verification. Run `gofmt -w .` to fix, then re-run.
#
# Complementary to the Go test enforcing the same invariant (added by the
# Test Writer role) so that untagged `go test ./...` also catches drift:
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
# install: build recall from main's commit into the install directory
# (SR-16.1)
# ---------------------------------------------------------------------------
#
#   make install
#   make install RECALL_INSTALL_BIN_DIR=/some/absolute/dir   # override
#
# Read-back (the one documented command; shows vcs.revision and
# vcs.modified from Go's embedded build info):
#
#   go version -m "$HOME/.local/bin/recall"
#
# Sequence, all in the checkout make runs in (its working directory):
#   1. Checkout-state gate (read-only queries only: `realpath -m`, git
#      rev-parse and `git --no-optional-locks status --porcelain`; no
#      identity needed, no
#      hooks, works in a primary checkout and in a linked worktree). Nothing
#      on disk changes before it passes.
#      - RECALL_INSTALL_BIN_DIR must be an absolute path outside the
#        checkout. Both it and the checkout root (`git rev-parse
#        --show-toplevel`) are resolved to physical paths with GNU
#        `realpath -m` (symlinks followed; the install directory need not
#        exist yet). The checkout root itself or any path below it refuses:
#        the temp file would be an untracked file to `go build`, which
#        would stamp the build modified and abort on the stamp check.
#      - The local branch `main` must resolve to a commit and HEAD's commit
#        must equal it. HEAD at that commit under another branch name, or
#        detached, is accepted.
#      - Any staged or unstaged change to a tracked file (modification,
#        addition to the index, deletion, rename, mode change, unmerged
#        path) refuses and lists the offending paths.
#      - Untracked, non-ignored files only: proceeds, prints the warning
#        line below listing them, and the build is stamped modified (Go's
#        own vcs.modified rule). Gitignored files neither refuse, warn nor
#        mark the build modified.
#   2. Create RECALL_INSTALL_BIN_DIR (mkdir -p) only after the gate passes.
#   3. `go build -buildvcs=true -o <temp file> ./cmd/recall`. The
#      command-line -buildvcs=true overrides any -buildvcs in the caller's
#      GOFLAGS, so the binary is always VCS-stamped. The temp file is
#      created by mktemp INSIDE the install directory (same filesystem) as
#      `.recall.install.XXXXXXXXXX`; no temp directory is used and nothing
#      is written into the checkout.
#   4. Verify the temp binary's stamp (`go version -m`): vcs.revision must
#      equal main's commit, and vcs.modified must equal the gate's verdict
#      (true iff untracked files were present). A missing or mismatched
#      stamp aborts.
#   5. chmod 0755, then `mv -f -T` (one rename(2)) over
#      RECALL_INSTALL_BIN_DIR/recall. A process exec'ing the target sees
#      either the old binary or the complete new one, never a partial file.
#   6. Print the installed path, the stamp and the read-back command:
#        install: installed <dir>/recall
#          vcs.revision=<commit>
#          vcs.modified=<true|false>
#        install: read back with: go version -m <dir>/recall
#
# Refusal lines (gate; stderr, exit non-zero, nothing on disk changed):
#   install: refused: install directory is not an absolute path: <dir>
#   install: refused: git not found on PATH
#   install: refused: go not found on PATH
#   install: refused: <cwd> is not inside a git work tree
#   install: refused: cannot resolve install directory: <dir>
#   install: refused: cannot resolve the checkout root
#   install: refused: install directory is inside the checkout: <dir>
#   install: refused: local branch main does not resolve to a commit
#   install: refused: HEAD does not resolve to a commit
#   install: refused: HEAD <commit> is not main <commit>
#   install: refused: git status failed
#   install: refused: tracked files have staged or unstaged changes:
#     <one porcelain status line per offending path>
#
# Dirty warning (stderr; install proceeds, build stamped modified):
#   install: warning: untracked files present; the build will be marked modified (vcs.modified=true):
#     <one path per line>
#
# Abort lines (after the gate; stderr, exit non-zero, the previously
# installed binary is byte-identical and the temp file is removed):
#   install: aborted: cannot create install directory <dir>; nothing replaced
#   install: aborted: <target> is a directory; nothing replaced
#   install: aborted: cannot create temp file in <dir>; nothing replaced
#   install: aborted: go build failed; nothing replaced
#   install: aborted: cannot read build info from <temp file>; nothing replaced
#   install: aborted: stamp vcs.revision=<value|<missing>> is not main <commit>; nothing replaced
#   install: aborted: stamp vcs.modified=<value|<missing>> is not the gate verdict <true|false>; nothing replaced
#   install: aborted: chmod failed; nothing replaced
#   install: aborted: rename onto <target> failed; nothing replaced
#   install: aborted: interrupted; nothing replaced
#
# Guarantees (later extensions of this target must keep them):
#   - Temp-file cleanup: an EXIT trap removes exactly the temp file on any
#     failure or on SIGINT/SIGTERM/SIGHUP; after the rename the trap has
#     nothing left to remove. Only SIGKILL can leave a
#     `.recall.install.*` file behind in the install directory.
#   - No build scratch: no binary in the checkout root, no temp directory
#     created by this recipe. Go's own build cache is used as-is and is
#     never cleaned or swept.
#   - Restarts nothing: never starts, stops, signals or restarts any
#     process (serve, a supervisor or any other program).
#   - Writes only the temp file and RECALL_INSTALL_BIN_DIR/recall (plus
#     the directory itself when absent), apart from the Go toolchain's own
#     build cache and telemetry files; edits no other program's files.
#     RECALL_INSTALL_AUTOSTART_DIR and RECALL_INSTALL_STATE_DIR are
#     resolved but not written by this target yet.
#   - Idempotent: running it twice in a row is safe; the second run
#     replaces the binary with an identically stamped one.
#   - Requires GNU mv (-T) so a directory or a symlink-to-directory at the
#     target is never moved into, and GNU realpath (-m) for the
#     inside-the-checkout check (without it the gate refuses).
install:
	@bindir="$(RECALL_INSTALL_BIN_DIR)"; \
	target="$$bindir/recall"; \
	case "$$bindir" in \
		/*) ;; \
		*) echo "install: refused: install directory is not an absolute path: $$bindir" >&2; exit 1 ;; \
	esac; \
	command -v git > /dev/null 2>&1 \
		|| { echo "install: refused: git not found on PATH" >&2; exit 1; }; \
	command -v go > /dev/null 2>&1 \
		|| { echo "install: refused: go not found on PATH" >&2; exit 1; }; \
	[ "$$(git rev-parse --is-inside-work-tree 2> /dev/null)" = true ] \
		|| { echo "install: refused: $$(pwd) is not inside a git work tree" >&2; exit 1; }; \
	realbin="$$(realpath -m -- "$$bindir" 2> /dev/null)" || realbin=""; \
	[ -n "$$realbin" ] \
		|| { echo "install: refused: cannot resolve install directory: $$bindir" >&2; exit 1; }; \
	top="$$(git rev-parse --show-toplevel 2> /dev/null)" || top=""; \
	if [ -n "$$top" ]; then top="$$(realpath -m -- "$$top" 2> /dev/null)" || top=""; fi; \
	[ -n "$$top" ] \
		|| { echo "install: refused: cannot resolve the checkout root" >&2; exit 1; }; \
	case "$$realbin/" in \
		"$${top%/}"/*) echo "install: refused: install directory is inside the checkout: $$bindir" >&2; exit 1 ;; \
	esac; \
	main="$$(git rev-parse --verify --quiet 'refs/heads/main^{commit}')" || main=""; \
	[ -n "$$main" ] \
		|| { echo "install: refused: local branch main does not resolve to a commit" >&2; exit 1; }; \
	head="$$(git rev-parse --verify --quiet 'HEAD^{commit}')" || head=""; \
	[ -n "$$head" ] \
		|| { echo "install: refused: HEAD does not resolve to a commit" >&2; exit 1; }; \
	[ "$$head" = "$$main" ] \
		|| { echo "install: refused: HEAD $$head is not main $$main" >&2; exit 1; }; \
	status="$$(git --no-optional-locks status --porcelain=v1 --untracked-files=normal)" \
		|| { echo "install: refused: git status failed" >&2; exit 1; }; \
	tracked="$$(printf '%s\n' "$$status" | grep -v -e '^??' -e '^$$')"; \
	if [ -n "$$tracked" ]; then \
		echo "install: refused: tracked files have staged or unstaged changes:" >&2; \
		printf '%s\n' "$$tracked" | sed 's/^/  /' >&2; \
		exit 1; \
	fi; \
	untracked="$$(printf '%s\n' "$$status" | grep -e '^??' | cut -c4-)"; \
	modified=false; \
	if [ -n "$$untracked" ]; then \
		modified=true; \
		echo "install: warning: untracked files present; the build will be marked modified (vcs.modified=true):" >&2; \
		printf '%s\n' "$$untracked" | sed 's/^/  /' >&2; \
	fi; \
	echo "install: checkout at main $$main (modified=$$modified)"; \
	mkdir -p -- "$$bindir" \
		|| { echo "install: aborted: cannot create install directory $$bindir; nothing replaced" >&2; exit 1; }; \
	if [ -d "$$target" ]; then \
		echo "install: aborted: $$target is a directory; nothing replaced" >&2; exit 1; \
	fi; \
	tmp=""; \
	trap 'if [ -n "$$tmp" ]; then rm -f -- "$$tmp"; fi' EXIT; \
	trap 'echo "install: aborted: interrupted; nothing replaced" >&2; exit 130' INT TERM HUP; \
	tmp="$$(mktemp -- "$$bindir/.recall.install.XXXXXXXXXX")" \
		|| { tmp=""; echo "install: aborted: cannot create temp file in $$bindir; nothing replaced" >&2; exit 1; }; \
	echo "install: building ./cmd/recall (VCS stamp forced on)..."; \
	go build -buildvcs=true -o "$$tmp" ./cmd/recall \
		|| { echo "install: aborted: go build failed; nothing replaced" >&2; exit 1; }; \
	info="$$(go version -m "$$tmp")" \
		|| { echo "install: aborted: cannot read build info from $$tmp; nothing replaced" >&2; exit 1; }; \
	rev="$$(printf '%s\n' "$$info" | awk '$$1 == "build" && index($$2, "vcs.revision=") == 1 { print substr($$2, 14) }')"; \
	mod="$$(printf '%s\n' "$$info" | awk '$$1 == "build" && index($$2, "vcs.modified=") == 1 { print substr($$2, 14) }')"; \
	[ -n "$$rev" ] && [ "$$rev" = "$$main" ] \
		|| { echo "install: aborted: stamp vcs.revision=$${rev:-<missing>} is not main $$main; nothing replaced" >&2; exit 1; }; \
	[ -n "$$mod" ] && [ "$$mod" = "$$modified" ] \
		|| { echo "install: aborted: stamp vcs.modified=$${mod:-<missing>} is not the gate verdict $$modified; nothing replaced" >&2; exit 1; }; \
	chmod 0755 "$$tmp" \
		|| { echo "install: aborted: chmod failed; nothing replaced" >&2; exit 1; }; \
	mv -f -T -- "$$tmp" "$$target" \
		|| { echo "install: aborted: rename onto $$target failed; nothing replaced" >&2; exit 1; }; \
	tmp=""; \
	echo "install: installed $$target"; \
	echo "  vcs.revision=$$rev"; \
	echo "  vcs.modified=$$mod"; \
	echo "install: read back with: go version -m $$target"
