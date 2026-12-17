#!/usr/bin/env bash
# Clone committed HEAD with full history and no remote, then print the submit
# command. Keep the context until the scheduler has started the job.
# Usage: make-context.sh CHECKOUT JOBSCHED CHANNEL --bot NAME [--context-dir DIR]
#        [--run PATTERN] [--package PACKAGE ...] [--count N]
#        make-context.sh --cleanup CONTEXT
set -euo pipefail
usage() {
    echo "usage: make-context.sh CHECKOUT JOBSCHED CHANNEL --bot NAME [--context-dir DIR] [--run PATTERN] [--package PACKAGE ...] [--count N]" >&2
    echo "       make-context.sh --cleanup CONTEXT" >&2
    echo "make-context.sh: the scheduler needs a bot; pass --bot NAME" >&2
    exit 2
}
prune_empty() {
    # Nonempty shared directories are expected; other failures stay visible.
    if [ -d "$1" ]; then
        rmdir --ignore-fail-on-non-empty -- "$1"
    fi
}
if [ "${1:-}" = --cleanup ]; then
    [ $# -eq 2 ] && [ -n "$2" ] || usage
    context="$2"
    while [[ "$context" == */ ]]; do context="${context%/}"; done
    name="$(basename -- "$context")"
    if [ "$name" = . ] || [ "$name" = .. ] || [ -L "$context" ] || [ ! -d "$context" ]; then
        echo "make-context.sh: cleanup requires a recipe-made context directory" >&2
        exit 1
    fi
    context="$(realpath -e -- "$context")"
    marker="$context/.git/recall-job-context"
    ownership=()
    if [ -d "$context/.git" ] && [ ! -L "$context/.git" ] && [ -f "$marker" ] && [ ! -L "$marker" ]; then
        mapfile -d '' -t ownership < "$marker"
    fi
    parent="$(dirname -- "$context")"
    scratch="$(dirname -- "$parent")"
    # Explicit names are caller-selected; their recorded basename must match.
    # Default names additionally obey mktemp's revision-and-random-suffix form.
    if [ "${#ownership[@]}" -ne 2 ] || [ "${ownership[1]:-}" != "$(basename -- "$context")" ]; then
        echo "make-context.sh: refusing cleanup without matching recipe ownership" >&2
        exit 1
    fi
    case "${ownership[0]}" in
    default)
        if ! [[ "$name" =~ ^recall-jobctx-integration-[[:xdigit:]]{7,64}-[[:alnum:]]{6}$ ]] ||
            [ "$(basename -- "$parent")" != jobctx ] || [ "$(basename -- "$scratch")" != .scratch ]; then
            echo "make-context.sh: refusing cleanup of an unexpected default context path" >&2
            exit 1
        fi ;;
    explicit) ;;
    *) echo "make-context.sh: refusing cleanup with invalid recipe ownership" >&2; exit 1 ;;
    esac
    rm -rf -- "$context"
    if [ "${ownership[0]}" = default ]; then
        prune_empty "$parent"
        prune_empty "$scratch"
    fi
    exit 0
fi
[ $# -ge 3 ] || usage
checkout="$1"
jobsched="$2"
channel="$3"
shift 3
bot=""
context=""
run_pattern=""
packages=()
count=""
selection=()
while [ $# -gt 0 ]; do
    [ $# -ge 2 ] && [ -n "$2" ] || usage
    case "$1" in
    --bot) [ -z "$bot" ] || usage; bot="$2" ;;
    --context-dir) [ -z "$context" ] || usage; context="$2" ;;
    --run)
        [ -z "$run_pattern" ] && [[ "$2" =~ [^[:space:]] ]] || usage
        run_pattern="$2"
        selection+=(--run "$2") ;;
    --package)
        case "$2" in -*|*[[:space:]]*) usage ;; esac
        packages+=("$2")
        selection+=(--package "$2") ;;
    --count)
        [ -z "$count" ] && [[ "$2" =~ ^[1-9][0-9]*$ ]] || usage
        count="$2"
        selection+=(--count "$2") ;;
    *) usage ;;
    esac
    shift 2
done
[ -n "$bot" ] || usage
targeted=0
if [ -n "$run_pattern" ] || [ "${#packages[@]}" -gt 0 ]; then
    targeted=1
else
    [ -z "$count" ] || usage
fi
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
keep_context=0
context_owned=0
created_parents=()
cleanup_failure() {
    local result=$? i
    trap - EXIT
    if [ "$keep_context" -eq 0 ]; then
        if [ "$context_owned" -eq 1 ]; then
            rm -rf -- "$context" || echo "make-context.sh: failed to remove incomplete context" >&2
        fi
        for ((i=${#created_parents[@]}-1; i>=0; i--)); do
            prune_empty "${created_parents[i]}" || echo "make-context.sh: failed to prune empty context parent" >&2
        done
    fi
    exit "$result"
}
trap cleanup_failure EXIT
context_mode=explicit
if [ -z "$context" ]; then
    context_mode=default
    context_parent="$(dirname "$root")/.scratch/jobctx"
    # Validate both parents before creating either; cleanup uses their real paths.
    for directory in "$(dirname -- "$context_parent")" "$context_parent"; do
        if [ -L "$directory" ] || { [ -e "$directory" ] && [ ! -d "$directory" ]; }; then
            echo "make-context.sh: default context parent $directory must be a real directory; replace it or pass --context-dir DIR" >&2
            exit 1
        fi
    done
    for directory in "$(dirname -- "$context_parent")" "$context_parent"; do
        if [ ! -d "$directory" ]; then
            if mkdir -- "$directory"; then
                created_parents+=("$directory")
            elif [ ! -d "$directory" ]; then
                exit 1
            fi
        fi
    done
    context="$(mktemp -d "$context_parent/recall-jobctx-integration-${sha}-XXXXXX")"
else
    mkdir -p -- "$(dirname "$context")"
    if ! mkdir -- "$context"; then
        echo "make-context.sh: $context exists; remove it first" >&2
        exit 1
    fi
fi
context_owned=1
git clone --quiet --no-hardlinks -- "$root" "$context"
git -C "$context" checkout --quiet --detach "$revision"
git -C "$context" remote remove origin
if [ "$targeted" -eq 1 ]; then
    # The script may be newer than the CHECKOUT's committed runner.
    runner="$context/deploy/jobsched/integration/run-integration.sh"
    if ! { [ -f "$runner" ] && grep -Fxq -- '# RECALL-INTEGRATION-SELECTION-V1' "$runner"; }; then
        echo "make-context.sh: revision ${sha}'s integration recipe does not support test selection; use a checkout whose committed runner supports --run/--package, or omit both for a full run" >&2
        exit 1
    fi
fi
# Keep ownership outside tracked files, including the explicit/default choice.
printf '%s\0%s\0' "$context_mode" "$(basename -- "$context")" > "$context/.git/recall-job-context"
keep_context=1
echo "make-context.sh: context $context (revision ${sha})" >&2
printf 'make-context.sh: cleanup once the job has started: bash %q --cleanup %q\n' "$(realpath -e -- "${BASH_SOURCE[0]}")" "$(realpath -e -- "$context")" >&2
job_name="recall-integration-${sha}"
if [ "$targeted" -eq 1 ]; then
    job_name="recall-integration-targeted-${sha}"
fi
printf '%q ' "$jobsched" submit --context "$context" --dockerfile deploy/jobsched/integration/Dockerfile \
    --name "$job_name" --channel "$channel" --bot "$bot" --notify all --network off \
    --memory 16g --cpus 4 --timeout 2h
if [ "$targeted" -eq 1 ]; then
    printf '%q ' -- bash /opt/gate/run-integration.sh "${selection[@]}"
fi
echo
