#!/usr/bin/env bash
# Clone committed HEAD with full history and no remote, then print the submit
# command. Keep the context until the scheduler has started the job.
# Usage: make-context.sh CHECKOUT JOBSCHED CHANNEL --bot NAME [--context-dir DIR]
set -euo pipefail
usage() {
    echo "usage: make-context.sh CHECKOUT JOBSCHED CHANNEL --bot NAME [--context-dir DIR]" >&2
    echo "make-context.sh: the scheduler needs a bot; pass --bot NAME" >&2
    exit 2
}
[ $# -ge 3 ] || usage
checkout="$1"
jobsched="$2"
channel="$3"
shift 3
bot=""
context=""
while [ $# -gt 0 ]; do
    [ $# -ge 2 ] && [ -n "$2" ] || usage
    case "$1" in
    --bot) [ -z "$bot" ] || usage; bot="$2" ;;
    --context-dir) [ -z "$context" ] || usage; context="$2" ;;
    *) usage ;;
    esac
    shift 2
done
[ -n "$bot" ] || usage
root="$(git -C "$checkout" rev-parse --show-toplevel)"
revision="$(git -C "$root" rev-parse HEAD)"
sha="$(git -C "$root" rev-parse --short=7 "$revision")"
if [ -n "$context" ] && { [ -e "$context" ] || [ -L "$context" ]; }; then
    echo "make-context.sh: $context exists; remove it first" >&2
    exit 1
fi
if [ -n "$(git -C "$root" status --porcelain)" ]; then
    echo "make-context.sh: warning: uncommitted changes are not part of the job; it tests ${sha}" >&2
fi
if [ -z "$context" ]; then
    context_parent="$(dirname "$root")/.scratch/jobctx"
    mkdir -p -- "$context_parent"
    context="$(mktemp -d "$context_parent/recall-jobctx-integration-${sha}-XXXXXX")"
else
    mkdir -p -- "$(dirname "$context")"
    if ! mkdir -- "$context"; then
        echo "make-context.sh: $context exists; remove it first" >&2
        exit 1
    fi
fi
# Both branches claimed a new directory, so failure cleanup owns its target.
keep_context=0
trap 'if [ "$keep_context" -eq 0 ]; then rm -rf -- "$context"; fi' EXIT
git clone --quiet --no-hardlinks -- "$root" "$context"
git -C "$context" checkout --quiet --detach "$revision"
git -C "$context" remote remove origin
keep_context=1
echo "make-context.sh: context $context (revision ${sha}); remove $context once the job has started" >&2
printf '%q ' "$jobsched" submit --context "$context" --dockerfile deploy/jobsched/integration/Dockerfile \
    --name "recall-integration-${sha}" --channel "$channel" --bot "$bot" --notify all --network off \
    --memory 16g --cpus 4 --timeout 2h
echo
