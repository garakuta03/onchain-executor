#!/usr/bin/env bash
# BSC アーカイブ RPC がフォーク検証に使えるかを確認する。URL とキーは出力しない。
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && { set -a; . ./.env; set +a; }
if [ -z "${BSC_ARCHIVE_RPC_URL:-}" ]; then
  echo "NG: BSC_ARCHIVE_RPC_URL が未設定です (.env に書いてください)"; exit 1
fi
export ETH_RPC_URL="$BSC_ARCHIVE_RPC_URL"   # 引数に出さず環境変数で cast に渡す
AAVE_POOL=0x6807dc923806fE8Fd134338EABCA509979a7e0cB
COMPTROLLER=0xfD36E2c2a6789Db23113685031d7F16329158384
CHUNK="${CHUNK:-100}"
mkdir -p verification/logs
failed=0

report() { # action ok(true|false) error
  local err="${3//$BSC_ARCHIVE_RPC_URL/<rpc>}"
  err=$(printf '%s' "$err" | sed -E 's#(https?|wss?)://[^ "\)]+#<url>#g' | tr -d '\\"' | tr '\n\t' '  ' | cut -c1-200)
  printf '{"ts":"%s","actor":"check-rpc","action":"%s","input":{},"ok":%s,"error":"%s"}\n' \
    "$(date -u +%FT%TZ)" "$1" "$2" "$err" >> verification/logs/check-rpc.jsonl
  if [ "$2" = true ]; then echo "OK: $1"; else echo "NG: $1 $err"; failed=1; fi
}

if out=$(cast chain-id 2>&1) && [ "$out" = 56 ]; then report chain-id true ""; else report chain-id false "$out"; fi

if head=$(cast block-number 2>&1) && [[ "$head" =~ ^[0-9]+$ ]]; then
  report block-number true ""
  old=$((head - 2000000))
  if out=$(cast call "$COMPTROLLER" "getAllMarkets()(address[])" --block "$old" 2>&1); then
    report archive-eth-call true ""; else report archive-eth-call false "$out"; fi
  if out=$(cast logs --address "$AAVE_POOL" --from-block "$old" --to-block "$((old + CHUNK - 1))" --json 2>&1) \
     && [[ "$out" == *blockNumber* ]]; then
    report old-logs true ""; else report old-logs false "空または失敗: $out"; fi
else
  report block-number false "$head"
fi

while read -r name addr; do
  if out=$(cast code "$addr" 2>&1) && [[ "$out" == 0x?* ]]; then report "code-$name" true ""; else report "code-$name" false "$out"; fi
done <<LIST
AaveV3Pool $AAVE_POOL
VenusComptroller $COMPTROLLER
vBNB 0xA07c5b74C9B40447a954e1466938b865b6BBea36
WBNB 0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c
PancakeV3SwapRouter 0x1b81D678ffb9C0263b24A97847620C99d213eB14
PancakeV3QuoterV2 0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997
LIST
exit $failed
