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
image=$(docker inspect --format '{{.Config.Image}}' "$container" 2>/dev/null)
previous=${image#onchain-executor:}
if [[ $image == "$previous" ]] || ! valid_tag "$previous"; then die 'Unexpected bot image.'; fi
export BOT_TAG=$previous
# Require the old tag to still identify the running image before relying on it.
old_id=$(docker inspect --format '{{.Image}}' "$container" 2>/dev/null)
tag_id=$(docker image inspect --format '{{.Id}}' "$image" 2>/dev/null)
[[ $old_id == "$tag_id" && $target != "$previous" ]] || die 'Missing or ambiguous rollback image.'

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

# shellcheck disable=SC2329 # EXIT trap
restore_previous() {
    trap - EXIT
    echo 'Deployment failed. Restoring previous image.' >&2
    export BOT_TAG=$previous
    maintenance send-disarm >/dev/null && compose up -d --no-build >/dev/null ||
        echo 'Automatic rollback failed. Check the services manually.' >&2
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
deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
    if row=$(timeout 10 docker compose --env-file /dev/null exec -T bot bot block-row 2>/dev/null) &&
        [[ $row =~ ^[0-9]+$ ]] && (( row > before )); then
        trap - EXIT
        echo 'New block recorded. Sending remains disarmed.'
        exit 0
    fi
    sleep 3
done
die 'No new block within the health check timeout.'
