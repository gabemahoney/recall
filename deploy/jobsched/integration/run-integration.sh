#!/usr/bin/env bash
# Starts the in-container scratch llama-server on loopback, points
# RECALL_LLM_INTEGRATION_URL at it, runs the live-llama probes verbosely (so
# the log shows they ran, not skipped), then `go test -tags integration ./...`
# from /src. The LAST line of output is the verdict:
#   RECALL-INTEGRATION: PASS <ok>/<packages>
#   RECALL-INTEGRATION: FAIL <ok>/<packages>; probes exit <n>; go test exit <n>; timings exit <n>; log exit <n>; failed: <packages>
# Exit status 0 on PASS, 1 on FAIL.
# With --run and/or --package, run only the selection with the integration tag
# and a RECALL-INTEGRATION-TARGETED verdict, preserving Go's exit status.
# Capability marker for submission wrappers; retain while selection is supported.
# RECALL-INTEGRATION-SELECTION-V1
set -u

usage() {
    echo 'usage: run-integration.sh [--run PATTERN] [--package PACKAGE ...] [--count N]' >&2
    exit 2
}
run_pattern=""
packages=()
count=""
while [ $# -gt 0 ]; do
    [ $# -ge 2 ] && [ -n "$2" ] || usage
    case "$1" in
    --run)
        [ -z "$run_pattern" ] && [[ "$2" =~ [^[:space:]] ]] || usage
        run_pattern="$2" ;;
    --package)
        case "$2" in -*|*[[:space:]]*) usage ;; esac
        packages+=("$2") ;;
    --count)
        [ -z "$count" ] && [[ "$2" =~ ^[1-9][0-9]*$ ]] || usage
        count="$2" ;;
    *) usage ;;
    esac
    shift 2
done
targeted=0
verdict=RECALL-INTEGRATION
if [ -n "$run_pattern" ] || [ "${#packages[@]}" -gt 0 ]; then
    targeted=1
    verdict=RECALL-INTEGRATION-TARGETED
else
    [ -z "$count" ] || usage
fi
[ -n "$count" ] || count=1

cd /src || exit 1
port=18081
url="http://127.0.0.1:${port}"
scratch="$(mktemp -d)" || {
    echo "${verdict}: FAIL 0/0; cannot create temporary directory"
    exit 1
}
log="$scratch/packages.log"
json_log="$scratch/tests.json"
producer_done="$scratch/producer.done"
srvlog="$scratch/server.log"

echo "recall-integration: revision $(git rev-parse --short HEAD 2>/dev/null || echo unknown); $(go version)"
/opt/llama/llama-server --version 2>&1 | head -n 2
echo "recall-integration: model $(readlink -f /opt/model/model.gguf)"

/opt/llama/llama-server -m /opt/model/model.gguf --host 127.0.0.1 --port "$port" \
    -c 4096 -t 4 >"$srvlog" 2>&1 &
srv=$!
cleanup() {
    # The server may already have exited; still reap it before removing logs.
    kill "$srv" 2>/dev/null || :
    wait "$srv" 2>/dev/null || :
    chmod u+w "$scratch" && rm -f "$srvlog" "$log" "$json_log" "$producer_done" && rmdir "$scratch"
}
trap cleanup EXIT

ready=0
for _ in $(seq 1 180); do
    if curl -fsS "${url}/health" >/dev/null 2>&1; then
        ready=1
        break
    fi
    if ! kill -0 "$srv" 2>/dev/null; then
        break
    fi
    sleep 1
done
if [ "$ready" -ne 1 ]; then
    echo "recall-integration: llama-server not healthy at ${url}; its log:"
    cat "$srvlog"
    echo "${verdict}: FAIL 0/0; llama-server not ready"
    exit 1
fi
echo "recall-integration: llama-server healthy at ${url}"

export RECALL_LLM_INTEGRATION_URL="$url"

# A selection runs only the requested tests, never the fixed gate probes.
# Keep input in argv and retain Go's status, including build/pattern errors.
if [ "$targeted" -eq 1 ]; then
    [ "${#packages[@]}" -gt 0 ] || packages=(./...)
    args=(-v -count="$count" -timeout "${RECALL_SUITE_TIMEOUT:-60m}" -tags integration)
    if [ -n "$run_pattern" ]; then
        args+=(-run "$run_pattern")
    fi
    go test "${args[@]}" "${packages[@]}"
    test_rc=$?
    cleanup_rc=0
    cleanup || cleanup_rc=$?
    trap - EXIT
    if [ "$test_rc" -ne 0 ]; then
        echo "${verdict}: FAIL; go test exit ${test_rc}"
        exit "$test_rc"
    fi
    if [ "$cleanup_rc" -ne 0 ]; then
        echo "${verdict}: FAIL; cleanup exit ${cleanup_rc}"
        exit 1
    fi
    echo "${verdict}: PASS"
    exit 0
fi

go test -count=1 -tags integration -v \
    -run '^(TestIntegration_LiveLlama|TestAcceptanceIntegration_TopicRecall_LiveLLMSummaryProbe)$' \
    ./internal/llm ./test/acceptance 2>&1 | grep -E '^(=== RUN|--- |PASS|FAIL|ok|\s+\S+_test\.go:)'
probe_rc=${PIPESTATUS[0]}

# RECALL_GATE_PROBES_ONLY=1 (jobsched --env) checks the recipe itself: probes only, no verdict.
if [ "${RECALL_GATE_PROBES_ONLY:-0}" = "1" ]; then
    echo "RECALL-INTEGRATION-PROBES: exit ${probe_rc}"
    exit "$probe_rc"
fi

# Go writes a regular file; an observer failure cannot SIGPIPE the producer.
: >"$json_log"
go test -json -count=1 -timeout "${RECALL_SUITE_TIMEOUT:-60m}" -tags integration ./... >"$json_log" 2>&1 &
test_pid=$!
# Track both observer processes directly so signaling failures can stop/reap them.
if ! exec {observer_output}> >(exec tee "$log"); then
    wait "$test_pid"
    test_rc=$?
    cleanup
    trap - EXIT
    echo "RECALL-INTEGRATION: FAIL 0/0; go test exit ${test_rc}; cannot open observer output"
    exit 1
fi
log_pid=$!
/home/tester/testoutput --follow "$json_log" "$producer_done" >&"$observer_output" &
observer_pid=$!
# Only the observer keeps the write end, so its exit also releases tee.
exec {observer_output}>&-

wait "$test_pid"
test_rc=$?

# EOF becomes final only once the producer and other checks have finished.
marker_rc=0
if ! : >"$producer_done"; then
    echo "recall-integration: cannot signal observer completion; stopping observer" >&2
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
if [ "$probe_rc" -eq 0 ] && [ "$test_rc" -eq 0 ] && [ "$timings_rc" -eq 0 ] && [ "$log_rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$ok" -gt 0 ]; then
    suite_ok=1
fi
if [ "$suite_ok" -eq 0 ] && ! kill -0 "$srv" 2>/dev/null; then
    echo "recall-integration: llama-server exited during the run; its log:"
    cat "$srvlog"
fi
if ! cleanup; then
    timings_rc=1
    suite_ok=0
fi
trap - EXIT
if [ "$suite_ok" -eq 1 ]; then
    echo "RECALL-INTEGRATION: PASS ${ok}/${total}"
    exit 0
fi
echo "RECALL-INTEGRATION: FAIL ${ok}/${total}; probes exit ${probe_rc}; go test exit ${test_rc}; timings exit ${timings_rc}; log exit ${log_rc}; failed: $(printf '%s' "${failed_pkgs:-none}" | tr '\n' ' ')"
exit 1
