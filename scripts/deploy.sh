#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

die() { echo "$1" >&2; exit 1; }
valid_tag() { [[ $1 =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; }
if (( $# == 0 )); then
    target=$(git rev-parse --short HEAD)
elif (( $# == 2 )) && [[ $1 == --rollback ]] && valid_tag "$2"; then
    target=$2
else
    die 'Usage: scripts/deploy.sh [--rollback <tag>]'
fi
changes=$(git status --porcelain --untracked-files=all)
[[ -z $changes ]] || die 'Dirty worktree. Deployment refused.'
state=${BOT_STATE_DIR:-./state}
exec 9<"$state"
flock -n 9 || die 'Another deployment is running.'

# Keep the application settings out of Compose interpolation and diagnostics.
export COMPOSE_DISABLE_ENV_FILE=1
compose() { docker compose --env-file /dev/null "$@" 2>/dev/null; }
maintenance() { compose run --rm --no-deps -T bot "$@"; }
container=$(compose ps -aq bot) || die 'Cannot inspect Compose project.'
[[ -n $container ]] || die 'Start the initial Compose deployment first.'
# Inspect mount metadata only. Both deployment and recovery must preserve the bind.
mounted=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/run/secrets/send"}}{{.Source}}{{end}}{{end}}' "$container" 2>/dev/null) ||
    die 'Cannot inspect bot mounts.'
if [[ -n $mounted ]]; then
    [[ ${COMPOSE_FILE:-} == compose.yaml:compose.live.yaml && ${SEND_KEY_HOST_FILE:-} == "$mounted" ]] ||
        die 'Live key mounted. Export COMPOSE_FILE=compose.yaml:compose.live.yaml and the original SEND_KEY_HOST_FILE before deploying.'
fi
image=$(docker inspect --format '{{.Config.Image}}' "$container" 2>/dev/null)
previous=${image#onchain-executor:}
if [[ $image == "$previous" ]] || ! valid_tag "$previous"; then die 'Unexpected bot image.'; fi
export BOT_TAG=$previous
# Require the old tag to still identify the running image before relying on it.
old_id=$(docker inspect --format '{{.Image}}' "$container" 2>/dev/null)
tag_id=$(docker image inspect --format '{{.Id}}' "$image" 2>/dev/null)
[[ $old_id == "$tag_id" && $target != "$previous" ]] || die 'Missing or ambiguous rollback image.'

# Deploying disarms so nothing is sent mid-switch. Keep an operator's earlier stop.
was_disarmed=0
[[ -e $state/DISARMED ]] && was_disarmed=1
rearm() { (( was_disarmed )) || maintenance send-arm >/dev/null || echo 'Sending is still disarmed. Run send-arm.' >&2; }
trap rearm EXIT
maintenance send-disarm >/dev/null || die 'Cannot disarm.'
maintenance check-sends || die 'Unresolved send or unreadable database.'
maintenance backup >/dev/null || die 'Backup failed.'
if (( $# == 0 )); then
    BOT_TAG=$target compose build --build-arg "GIT_SHA=$(git rev-parse HEAD)" bot >/dev/null || die 'Image build failed.'
else
    docker image inspect "onchain-executor:$target" >/dev/null 2>&1 || die 'Rollback image unavailable.'
fi
printf '%s\n' "$previous" > "$state/.previous-tag.tmp"
mv "$state/.previous-tag.tmp" "$state/previous-tag"

healthy() {
    local baseline=$1 row running deadline=$((SECONDS + 120))
    while (( SECONDS < deadline )); do
        if row=$(timeout 10 docker compose --env-file /dev/null exec -T bot bot block-row 2>/dev/null) &&
            [[ $row =~ ^[0-9]+$ ]] && (( row > baseline )) &&
            running=$(timeout 10 docker compose --env-file /dev/null ps --services --status running 2>/dev/null) &&
            grep -qx bot <<<"$running" && grep -qx mcp <<<"$running" && grep -qx dashboard <<<"$running"; then
            return 0
        fi
        sleep 3
    done
    return 1
}

restore_previous() {
    trap - EXIT
    echo 'Deployment failed. Restoring previous image.' >&2
    export BOT_TAG=$previous
    local baseline
    if maintenance send-disarm >/dev/null && compose stop bot >/dev/null &&
        baseline=$(maintenance block-row) && [[ $baseline =~ ^[0-9]+$ ]] &&
        compose up -d --no-build >/dev/null && healthy "$baseline"; then
        echo 'Previous image restored. New block recorded and all services running. Sending remains disarmed.' >&2
    else
        echo 'Automatic rollback failed or unhealthy. Check bot block progress, mcp and dashboard manually.' >&2
    fi
    exit 1
}
trap restore_previous EXIT
compose stop bot >/dev/null
# A send may have been in flight when the arm file was removed.
maintenance send-disarm >/dev/null
maintenance check-sends || die 'Unresolved send or unreadable database after stop.'
before=$(maintenance block-row)
[[ $before =~ ^[0-9]+$ ]] || die 'Cannot read block baseline.'
export BOT_TAG=$target
compose up -d --no-build >/dev/null
healthy "$before" || die 'Health check failed. Expected a new block and running bot, mcp and dashboard.'
trap - EXIT
echo 'New block recorded and all services running.'
rearm
