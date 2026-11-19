#!/bin/sh
# Retry transient module-proxy failures while retaining the partial module cache.
set -u

attempts=${GO_MOD_DOWNLOAD_ATTEMPTS:-5}
delay=${GO_MOD_DOWNLOAD_BACKOFF_SECONDS:-2}
case "$attempts" in
    0*|*[!0-9]*) echo "go-mod-download: attempts must be a positive integer" >&2; exit 2 ;;
esac
case "$delay" in
    0[0-9]*|*[!0-9]*) echo "go-mod-download: backoff must be a nonnegative integer in seconds" >&2; exit 2 ;;
esac

attempt=1
while :; do
    if go mod download; then
        exit 0
    else
        status=$?
    fi
    echo "go-mod-download: attempt ${attempt}/${attempts} failed (exit ${status})" >&2
    if [ "$attempt" -ge "$attempts" ]; then
        exit "$status"
    fi
    echo "go-mod-download: retrying in ${delay}s" >&2
    sleep "$delay" || exit "$?"
    delay=$((delay * 2))
    attempt=$((attempt + 1))
done
