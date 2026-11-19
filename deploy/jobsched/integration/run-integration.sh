#!/usr/bin/env bash
# Starts the in-container scratch llama-server on loopback, points
# RECALL_LLM_INTEGRATION_URL at it, runs the live-llama probes verbosely (so
# the log shows they ran, not skipped), then `go test -tags integration ./...`
# from /src. The LAST line of output is the verdict:
#   RECALL-INTEGRATION: PASS <ok>/<packages>
#   RECALL-INTEGRATION: FAIL <ok>/<packages>; probes exit <n>; go test exit <n>; failed: <packages>
# Exit status 0 on PASS, 1 on FAIL.
set -u

cd /src || exit 1
port=18081
url="http://127.0.0.1:${port}"
srvlog="$(mktemp)"
log="$(mktemp)"

echo "recall-integration: revision $(git rev-parse --short HEAD 2>/dev/null || echo unknown); $(go version)"
/opt/llama/llama-server --version 2>&1 | head -n 2
echo "recall-integration: model $(readlink -f /opt/model/model.gguf)"

/opt/llama/llama-server -m /opt/model/model.gguf --host 127.0.0.1 --port "$port" \
    -c 4096 -t 4 >"$srvlog" 2>&1 &
srv=$!
trap 'kill "$srv" 2>/dev/null; wait "$srv" 2>/dev/null; rm -f "$srvlog" "$log"' EXIT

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
    echo "RECALL-INTEGRATION: FAIL 0/0; llama-server not ready"
    exit 1
fi
echo "recall-integration: llama-server healthy at ${url}"

export RECALL_LLM_INTEGRATION_URL="$url"

go test -count=1 -tags integration -v \
    -run '^(TestIntegration_LiveLlama|TestAcceptanceIntegration_TopicRecall_LiveLLMSummaryProbe)$' \
    ./internal/llm ./test/acceptance 2>&1 | grep -E '^(=== RUN|--- |PASS|FAIL|ok|\s+\S+_test\.go:)'
probe_rc=${PIPESTATUS[0]}

# RECALL_GATE_PROBES_ONLY=1 (jobsched --env) checks the recipe itself: probes only, no verdict.
if [ "${RECALL_GATE_PROBES_ONLY:-0}" = "1" ]; then
    echo "RECALL-INTEGRATION-PROBES: exit ${probe_rc}"
    exit "$probe_rc"
fi

go test -count=1 -timeout "${RECALL_SUITE_TIMEOUT:-60m}" -tags integration ./... 2>&1 | tee "$log"
test_rc=${PIPESTATUS[0]}

ok=$(grep -cE '^ok[[:space:]]' "$log")
failed_pkgs=$(grep -E '^FAIL[[:space:]]+[^[:space:]]' "$log" | awk '{print $2}' | sed 's|^github.com/gabemahoney/recall/||' | sort -u)
failed=0
if [ -n "$failed_pkgs" ]; then
    failed=$(printf '%s\n' "$failed_pkgs" | wc -l)
fi
total=$((ok + failed))

if [ "$probe_rc" -eq 0 ] && [ "$test_rc" -eq 0 ] && [ "$failed" -eq 0 ] && [ "$ok" -gt 0 ]; then
    echo "RECALL-INTEGRATION: PASS ${ok}/${total}"
    exit 0
fi
if ! kill -0 "$srv" 2>/dev/null; then
    echo "recall-integration: llama-server exited during the run; its log:"
    cat "$srvlog"
fi
echo "RECALL-INTEGRATION: FAIL ${ok}/${total}; probes exit ${probe_rc}; go test exit ${test_rc}; failed: $(printf '%s' "${failed_pkgs:-none}" | tr '\n' ' ')"
exit 1
