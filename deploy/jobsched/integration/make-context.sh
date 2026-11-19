#!/usr/bin/env bash
# Clone committed HEAD with full history and no remote, then print the submit
# command. Keep the context until the scheduler has started the job.
# Usage: make-context.sh CHECKOUT JOBSCHED CHANNEL
set -euo pipefail
[ $# -eq 3 ] || { echo "usage: make-context.sh CHECKOUT JOBSCHED CHANNEL" >&2; exit 2; }
root="$(git -C "$1" rev-parse --show-toplevel)"
revision="$(git -C "$root" rev-parse HEAD)"
sha="$(git -C "$root" rev-parse --short=7 "$revision")"
context="$root/.scratch/recall-jobctx-integration-${sha}"
if [ -e "$context" ]; then
    echo "make-context.sh: $context exists; remove it first" >&2
    exit 1
fi
if [ -n "$(git -C "$root" status --porcelain)" ]; then
    echo "make-context.sh: warning: uncommitted changes are not part of the job; it tests ${sha}" >&2
fi
mkdir -p "$root/.scratch"
git clone --quiet --no-hardlinks -- "$root" "$context"
git -C "$context" checkout --quiet --detach "$revision"
git -C "$context" remote remove origin
echo "make-context.sh: context $context (revision ${sha}); remove $context once the job has started" >&2
printf '%q ' "$2" submit --context "$context" --dockerfile deploy/jobsched/integration/Dockerfile \
    --name "recall-integration-${sha}" --channel "$3" --network off \
    --memory 16g --cpus 8 --timeout 2h
echo
