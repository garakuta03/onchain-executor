#!/usr/bin/env python3
"""Venus の VAI の清算を集計する(読み取りだけ)。

利益は、呼び主と呼び先のトークンの増減からガス代を引いた額。入札(Atlas)経由などで
受取先が別のときは数えられないので、合計は下限。大きいものは、同じ取引を 1・10・100
ブロック前の状態で実行できるかも確かめる(相手の呼び主とコントラクトでの再現)。

使い方: scripts/vai_liquidation_scan.py [--days 30] [--replay-usd 10]
"""
import argparse, collections, sys

sys.dont_write_bytecode = True
from liquidation_scan import ATLAS, Rpc, WBNB, addr, prices, rpc_url, scan, words  # noqa: E402

VAI_CONTROLLER = "0x004065d34c6b18ce4370ced1cebde94865dbfafe"
# LiquidateVAI(address,address,uint256,address,uint256)
LIQUIDATE_VAI = "0x42d401f96718a0c42e5cea8108973f0022677b7e2e5f4ee19851b2de7a0394e7"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=float, default=30)
    parser.add_argument("--replay-usd", type=float, default=10)
    args = parser.parse_args()

    rpc = Rpc(rpc_url())
    head = int(rpc("eth_blockNumber", []), 16)
    logs = [x for x in scan(rpc, [LIQUIDATE_VAI], head - int(args.days * 192_000), head)
            if x["address"].lower() == VAI_CONTROLLER]
    repay = collections.Counter()
    for x in logs:
        repay[x["transactionHash"]] += int(words(x["data"])[2], 16) / 1e18
    rows, hours = [], collections.defaultdict(list)
    for tx in repay:
        r = rpc("eth_getTransactionReceipt", [tx])
        actors, net = (r["from"], r["to"]), collections.Counter()
        for x in r["logs"]:
            if len(x["topics"]) == 3 and x["topics"][0] == TRANSFER:
                src, dst = addr(x["topics"][1][2:]), addr(x["topics"][2][2:])
                net[x["address"]] += int(x["data"][2:66], 16) * ((dst in actors) - (src in actors))
        block = int(r["blockNumber"], 16)
        time = int(rpc("eth_getBlockByNumber", [hex(block), False])["timestamp"], 16)
        row = {"tx": tx, "block": block, "to": r["to"], "net": net, "used": int(r["gasUsed"], 16),
               "gas": int(r["gasUsed"], 16) * int(r["effectiveGasPrice"], 16)}
        rows.append(row)
        hours[time // 3600].append(row)
    for hour, group in hours.items():
        px = prices({t for r in group for t in r["net"]} | {WBNB}, hour * 3600 + 1800)
        for r in group:
            r["usd"] = sum(v * px[t] for t, v in r["net"].items() if t in px) - r["gas"] * px[WBNB]

    print(f"{args.days:g} 日: 清算 {len(logs)} 件、{len(rows)} 取引、返済計 {sum(repay.values()):,.0f} VAI、"
          f"入札経由 {sum(r['to'] == ATLAS for r in rows)} 取引")
    good = [r for r in rows if r["usd"] >= 1]
    print(f"利益 1 ドル以上: {len(good)} 取引、計 {sum(r['usd'] for r in good):,.0f} ドル、呼び先 {len({r['to'] for r in good})} 種")
    big = [r for r in rows if r["usd"] >= args.replay_usd]
    ok = collections.defaultdict(list)
    for r in big:
        t = rpc("eth_getTransactionByHash", [r["tx"]])
        call = {k: t[k] for k in ("from", "to", "value", "gas")} | {"data": t["input"]}
        for lag in (1, 10, 100):
            try:
                gas = int(rpc("eth_estimateGas", [call, hex(r["block"] - lag)]), 16)
            except RuntimeError:
                continue
            if gas >= 0.8 * r["used"]:  # 少なすぎるガスは、何もせずに終わっている
                ok[lag].append(r["usd"])
    print(f"利益 {args.replay_usd:g} ドル以上の {len(big)} 取引(計 {sum(r['usd'] for r in big):,.0f} ドル)のうち、過去の状態で実行できたもの:")
    for lag in (1, 10, 100):
        print(f"  N-{lag}: {len(ok[lag])} 取引、計 {sum(ok[lag]):,.0f} ドル")
    days = collections.Counter((head - int(x["blockNumber"], 16)) // 192_000 for x in logs)
    print("件数の多い日(何日前: 件):", ", ".join(f"{d}: {n}" for d, n in days.most_common(4)),
          f"/ 直近 7 日: {sum(n for d, n in days.items() if d < 7)} 件")
    print(f"RPC {rpc.calls} 回")


if __name__ == "__main__":
    main()
