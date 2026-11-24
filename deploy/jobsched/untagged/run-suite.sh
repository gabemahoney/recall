#!/usr/bin/env bash
# Runs the untagged suite (`go test ./...`) and `make fmt-check` from the
# repository root, then prints exactly one verdict line as the LAST line of
# output:
#   RECALL-SUITE: PASS <ok>/<packages>
#   RECALL-SUITE: FAIL <ok>/<packages>; go test exit <n>; timings exit <n>; log exit <n>; fmt-check exit <n>; failed: <packages>
# <packages> counts the packages with tests (`ok` plus `FAIL` lines). The
# exit status is 0 on PASS and 1 on FAIL.
#
# RECALL_SUITE_TIMEOUT sets `go test -timeout` (default 45m, above go's 10m
# per-package default so a slower host does not false-trip it).
set -u

root="$(cd "$(dirname "$0")/../../.." && pwd)"
cd "$root" || exit 1

scratch="$(mktemp -d)" || {
    echo "RECALL-SUITE: FAIL 0/0; cannot create temporary directory"
    exit 1
}
log="$scratch/packages.log"
json_log="$scratch/tests.json"
producer_done="$scratch/producer.done"
cleanup() {
    chmod u+w "$scratch" && rm -f "$log" "$json_log" "$producer_done" && rmdir "$scratch"
}
trap cleanup EXIT

echo "recall-suite: revision $(git rev-parse --short HEAD 2>/dev/null || echo unknown); $(go version)"

# Go writes a regular file; an observer failure cannot SIGPIPE the producer.
: >"$json_log"
go test -json -count=1 -timeout "${RECALL_SUITE_TIMEOUT:-45m}" ./... >"$json_log" 2>&1 &
test_pid=$!
# Track both observer processes directly so signaling failures can stop/reap them.
if ! exec {observer_output}> >(exec tee "$log"); then
    wait "$test_pid"
    test_rc=$?
    cleanup
    trap - EXIT
    echo "RECALL-SUITE: FAIL 0/0; go test exit ${test_rc}; cannot open observer output"
    exit 1
fi
log_pid=$!
/home/tester/testoutput --follow "$json_log" "$producer_done" >&"$observer_output" &
observer_pid=$!
# Only the observer keeps the write end, so its exit also releases tee.
exec {observer_output}>&-

wait "$test_pid"
test_rc=$?

make fmt-check
fmt_rc=$?

# EOF becomes final only once the producer and other checks have finished.
marker_rc=0
if ! : >"$producer_done"; then
    echo "recall-suite: cannot signal observer completion; stopping observer" >&2
    marker_rc=1
    # It may already have exited; wait below still collects its exact status.
    kill "$observer_pid" 2>/dev/null || :
fi
timings_rc=0
wait "$observer_pid" || timings_rc=$?
log_rc=0
wait "$log_pid" || log_rc=$?
if [ "$marker_rc" -ne 0 ] && [ "$timings_rc" -eq 0 ]; then
    timings_rc=1
fi

ok=$(grep -cE '^ok[[:space:]]' "$log")
failed_pkgs=$(grep -E '^FAIL[[:space:]]+[^[:space:]]' "$log" | awk '{print $2}' | sed 's|^github.com/gabemahoney/recall/||' | sort -u)
failed=0
if [ -n "$failed_pkgs" ]; then
    failed=$(printf '%s\n' "$failed_pkgs" | wc -l)
fi
total=$((ok + failed))

suite_ok=0
if [ "$test_rc" -eq 0 ] && [ "$timings_rc" -eq 0 ] && [ "$log_rc" -eq 0 ] && [ "$fmt_rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$ok" -gt 0 ]; then
    suite_ok=1
fi
if ! cleanup; then
    timings_rc=1
    suite_ok=0
fi
trap - EXIT
if [ "$suite_ok" -eq 1 ]; then
    echo "RECALL-SUITE: PASS ${ok}/${total}"
    exit 0
fi
echo "RECALL-SUITE: FAIL ${ok}/${total}; go test exit ${test_rc}; timings exit ${timings_rc}; log exit ${log_rc}; fmt-check exit ${fmt_rc}; failed: $(printf '%s' "${failed_pkgs:-none}" | tr '\n' ' ')"
exit 1
