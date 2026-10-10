#!/usr/bin/env bash
# Runs the untagged suite (`go test ./...`) and `make fmt-check` from the
# repository root, then prints exactly one verdict line as the LAST line of
# output:
#   RECALL-SUITE: PASS <ok>/<packages>
#   RECALL-SUITE: FAIL <ok>/<packages>; go test exit <n>; fmt-check exit <n>; failed: <packages>
# <packages> counts the packages with tests (`ok` plus `FAIL` lines). The
# exit status is 0 on PASS and 1 on FAIL.
#
# RECALL_SUITE_TIMEOUT sets `go test -timeout` (default 45m, above go's 10m
# per-package default so a slower host does not false-trip it).
set -u

root="$(cd "$(dirname "$0")/../../.." && pwd)"
cd "$root" || exit 1

log="$(mktemp)"
trap 'rm -f "$log"' EXIT

echo "recall-suite: revision $(git rev-parse --short HEAD 2>/dev/null || echo unknown); $(go version)"

go test -count=1 -timeout "${RECALL_SUITE_TIMEOUT:-45m}" ./... 2>&1 | tee "$log"
test_rc=${PIPESTATUS[0]}

make fmt-check
fmt_rc=$?

ok=$(grep -cE '^ok[[:space:]]' "$log")
failed_pkgs=$(grep -E '^FAIL[[:space:]]+[^[:space:]]' "$log" | awk '{print $2}' | sed 's|^github.com/gabemahoney/recall/||' | sort -u)
failed=0
if [ -n "$failed_pkgs" ]; then
    failed=$(printf '%s\n' "$failed_pkgs" | wc -l)
fi
total=$((ok + failed))

if [ "$test_rc" -eq 0 ] && [ "$fmt_rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$ok" -gt 0 ]; then
    echo "RECALL-SUITE: PASS ${ok}/${total}"
    exit 0
fi
echo "RECALL-SUITE: FAIL ${ok}/${total}; go test exit ${test_rc}; fmt-check exit ${fmt_rc}; failed: $(printf '%s' "${failed_pkgs:-none}" | tr '\n' ' ')"
exit 1
