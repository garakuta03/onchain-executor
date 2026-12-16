#!/usr/bin/env bash
# Exercise the real deployment control flow against isolated Git and Docker stubs.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/scripts" "$tmp/data"
sed 's/SECONDS + 120/SECONDS + 1/;s/sleep 3/sleep 1/' "$(dirname "$0")/deploy.sh" >"$tmp/scripts/deploy.sh"
export PATH="$tmp:$PATH" BOT_STATE_DIR="$tmp/data" TRACE="$tmp/trace"
unset COMPOSE_FILE SEND_KEY_HOST_FILE BOT_TAG
cat >"$tmp/git" <<'EOF'
#!/usr/bin/env bash
if [[ $1 == rev-parse ]]; then echo new; fi
EOF
cat >"$tmp/docker" <<'EOF'
#!/usr/bin/env bash
echo "${BOT_TAG:-} $*" >>"$TRACE"
case "$*" in
    *'ps -aq bot') echo container ;;
    *'.Mounts'*) echo /synthetic/mount ;;
    *'.Config.Image'*) echo onchain-executor:old ;;
    *inspect*) echo image-id ;;
    *'run '*block-row) echo 5 ;;
    *'exec '*block-row)
        if [[ $BOT_TAG == old && ${FAIL_RESTORE:-} == yes ]]; then echo 5; else echo 6; fi ;;
    *'ps --services'*)
        echo bot
        for service in dashboard mcp; do
            if [[ $BOT_TAG == old || $service != "${MISSING:-}" ]]; then echo "$service"; fi
        done ;;
esac
EOF
chmod +x "$tmp/git" "$tmp/docker"
deploy() { bash "$tmp/scripts/deploy.sh" >"$tmp/log" 2>&1; }
if deploy; then exit 1; fi
grep -q 'Live key mounted' "$tmp/log"
if grep -Eq ' stop | run | up ' "$TRACE"; then exit 1; fi
export COMPOSE_FILE=compose.yaml:compose.live.yaml SEND_KEY_HOST_FILE=/synthetic/mount
deploy
grep -q 'all services running' "$tmp/log"
for service in mcp dashboard; do
    if MISSING=$service deploy; then exit 1; fi
    grep -q 'Previous image restored' "$tmp/log"
done
if MISSING=mcp FAIL_RESTORE=yes deploy; then exit 1; fi
grep -q 'Automatic rollback failed or unhealthy' "$tmp/log"
echo 'Deployment checks passed.'
