#!/usr/bin/env python3
"""BSC の 1 取引の循環裁定を抜き出して測る(読み取りだけ)。

1. collect: 直近 24 時間から均等に区切ったブロックを取り、循環する交換の取引を拾う(公開 RPC)
2. value:   呼び主とコントラクトの残高の増減から、手元に残った額を出す(アーカイブ RPC)
3. replay:  成立した経路を、何ブロック前の状態なら利益が出たかを見積もる(アーカイブ RPC)

使い方: scripts/arbitrage_scan/scan.py {collect,value,replay,all} --work DIR
途中の結果は DIR に残るので、段階ごとにやり直せる。forge が必要。

限界: ビルダーへの支払いが別の取引なら差し引けない。replay は V2 型と V3 型だけで組まれた
分岐のない 1 周の経路に限り、送金税と、同じブロックに入る競争は考えない。
"""
import argparse, collections, json, pathlib, pickle, random, shutil, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.dont_write_bytecode = True
from liquidation_scan import Rpc, WBNB, addr, arg, num, prices, rpc_url, words  # noqa: E402

PUBLIC = ["https://bsc-dataseed.bnbchain.org", "https://bsc.drpc.org", "https://bsc.blockrazor.xyz"]
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
SYNC = "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1"
V2 = "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
V3 = {"0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",   # Uniswap V3 型
      "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83"}   # PancakeSwap V3
OTHER_SWAPS = {"0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f",  # V4
               "0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237"}  # Infinity CL
SWAPS = {V2} | V3 | OTHER_SWAPS
MAJORS = {WBNB,
          "0x55d398326f99059ff775485246999027b3197955",  # USDT
          "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d",  # USDC
          "0x7130d2a12b9bcbfae4f2634d864a1ee1ce3ead9c",  # BTCB
          "0x2170ed0880ac9a755fd29b2688956bd959f933f8",  # ETH
          "0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d",  # USD1
          "0xce24439f2d9c6a2289f741120fe202248b666666",  # U
          "0xc5f0f7b66764f6ec8c8dff7ba683102295e16409"}  # FDUSD
DAY_BLOCKS = 192_000
WINDOW = 30
LAGS = (1, 2, 3, 10, 100)
SCALES = (0.25, 0.5, 1.0, 2.0)
QUOTER = "0x00000000000000000000000000000000000a4b17"


def receipts(block):
    for i in range(6):
        try:
            if r := Rpc(PUBLIC[(block + i) % len(PUBLIC)])("eth_getBlockReceipts", [hex(block)]):
                return block, r
        except RuntimeError:
            pass
    return block, None


def has_cycle(edges):
    graph = collections.defaultdict(set)
    for a, b in edges:
        graph[a].add(b)
    for start in list(graph):
        seen, stack = set(), list(graph[start])
        while stack:
            node = stack.pop()
            if node == start:
                return True
            if node not in seen:
                seen.add(node)
                stack += graph.get(node, ())
    return False


def transfers(logs):
    return [(log["address"], addr(log["topics"][1]), addr(log["topics"][2]), int(log["data"][2:66] or "0", 16))
            for log in logs if len(log["topics"]) == 3 and log["topics"][0] == TRANSFER]


def cyclic(receipt):
    """2 回以上交換し、プールを通るトークンが一周する成功した取引か。"""
    if receipt["status"] != "0x1" or not receipt["to"]:
        return False
    pools = [log["address"] for log in receipt["logs"] if log["topics"] and log["topics"][0] in SWAPS]
    if len(pools) < 2:
        return False
    moves = transfers(receipt["logs"])
    edges = []
    for pool in set(pools):
        ins = {t for t, _, dst, _ in moves if dst == pool}
        outs = {t for t, src, _, _ in moves if src == pool}
        edges += [(a, b) for a in ins for b in outs if a != b]
    return has_cycle(edges)


def collect(work, blocks):
    head = int(Rpc(PUBLIC[0])("eth_blockNumber", []), 16)
    windows = blocks // WINDOW
    numbers = [head - DAY_BLOCKS + 500 + i * (DAY_BLOCKS - 1000) // windows + j
               for i in range(windows) for j in range(WINDOW)]
    found, got, total = [], 0, 0
    with ThreadPoolExecutor(6) as pool:
        for block, rows in pool.map(receipts, numbers):
            if rows is None:
                continue
            got += 1
            total += len(rows)
            for r in rows:
                if cyclic(r):
                    found.append({"block": block, "tx": r["transactionHash"], "index": int(r["transactionIndex"], 16),
                                  "from": r["from"], "to": r["to"], "gas": int(r["gasUsed"], 16),
                                  "gp": int(r["effectiveGasPrice"], 16), "logs": r["logs"]})
            if got % 200 == 0:
                print(f"{got} ブロック、{len(found)} 件", flush=True)
    dump(work, "found", {"found": found, "blocks": got, "tx": total, "head": head})
    print(f"collect: {got}/{len(numbers)} ブロック、{total} 取引、循環 {len(found)} 件、"
          f"呼び先 {len({f['to'] for f in found})} 種")


def value(work, sample):
    """(ブロック, 呼び先) ごとに、呼び主と呼び先の残高の増減を合算する。"""
    groups = collections.defaultdict(list)
    for f in load(work, "found")["found"]:
        groups[(f["block"], f["to"])].append(f)
    keys = list(groups)
    random.seed(1)
    if sample and sample < len(keys):
        keys = random.sample(keys, sample)
    rpc, rows = Rpc(rpc_url()), []
    for i, (block, to) in enumerate(keys):
        txs = groups[(block, to)]
        actors = {to} | {t["from"] for t in txs}
        net = collections.Counter()
        for t in txs:
            for token, src, dst, amount in transfers(t["logs"]):
                net[token] += amount * ((dst in actors) - (src in actors))
        native = 0
        for a in actors:  # ガス代とビルダーへの BNB の支払いも、この差に入る
            native += int(rpc("eth_getBalance", [a, hex(block)]), 16)
            native -= int(rpc("eth_getBalance", [a, hex(block - 1)]), 16)
            time.sleep(0.3)
        rows.append({"block": block, "to": to, "txs": txs, "net": {k: v for k, v in net.items() if v},
                     "native": native})
        if i % 100 == 99:
            print(f"{i + 1}/{len(keys)}", flush=True)
    px = prices({t for r in rows for t in r["net"]} | {WBNB}, int(time.time()) - 43_200)
    for r in rows:
        r["usd"] = r["native"] * px[WBNB] + sum(v * px[t] for t, v in r["net"].items() if t in px)
        r["gas_usd"] = sum(t["gas"] * t["gp"] for t in r["txs"]) * px[WBNB]
        r["unpriced"] = sum(t not in px for t in r["net"])
    dump(work, "rows", {"rows": rows, "groups": len(groups), "px": px})
    print(f"value: {len(groups)} 組のうち {len(rows)} 組、RPC {rpc.calls} 回")
    summary(rows)


def pool_kind(r):
    """経路のプールの使い方。価格差の裁定と呼べるのは、毎回別のプールを通るものだけ。"""
    kinds = set()
    for t in r["txs"]:
        keys = [(x["address"], x["topics"][1] if x["topics"][0] in OTHER_SWAPS else "")  # V4 型は ID で区別
                for x in t["logs"] if x["topics"] and x["topics"][0] in SWAPS]
        kinds.add("1 プールだけ" if len(set(keys)) < 2 else
                  "同じプールを 2 度以上" if len(set(keys)) < len(keys) else "別々のプール")
    return next(k for k in ("同じプールを 2 度以上", "1 プールだけ", "別々のプール") if k in kinds)


def summary(rows):
    builder = [r for r in rows if all(t["gp"] == 0 for t in r["txs"])]
    outside = [r for r in rows if any(t["gp"] for t in r["txs"]) and r["usd"] > 0.01]
    built = sum(r["usd"] for r in builder if r["usd"] > 0.01)
    total = sum(r["usd"] for r in outside)
    print(f"ガス価格 0(ビルダー自身とみられる): {len(builder)} 組、黒字計 {built:,.0f} ドル、"
          f"呼び先 {len({r['to'] for r in builder})} 種")
    print(f"外部の黒字: {len(outside)} 組、計 {total:,.0f} ドル、呼び先 {len({r['to'] for r in outside})} 種")
    for low, high in ((0.01, 1), (1, 10), (10, float("inf"))):
        band = [r for r in outside if low <= r["usd"] < high]
        print(f"  {low}〜{high} ドル: {len(band)} 組、計 {sum(r['usd'] for r in band):,.1f} ドル")
    print("外部の黒字を、プールの使い方で分ける:")
    for kind in ("別々のプール", "同じプールを 2 度以上", "1 プールだけ"):
        group = [r for r in outside if pool_kind(r) == kind]
        print(f"  {kind}: {len(group)} 組、計 {sum(r['usd'] for r in group):,.0f} ドル、"
              f"呼び先 {len({r['to'] for r in group})} 種、最大 {max((r['usd'] for r in group), default=0):,.0f} ドル")
    by = collections.Counter()
    for r in outside:
        by[r["to"]] += r["usd"]
    for to, usd in by.most_common(5):
        print(f"  {to} {usd:,.1f} ドル({sum(r['to'] == to for r in outside)} 組)")


def swaps_of(logs):
    """交換の一覧 (pool, v3, zeroForOne, fee)。対象外の形があれば None。"""
    hops, sync = [], {}
    for log in logs:
        if not log["topics"]:
            continue
        topic, pool, d = log["topics"][0], log["address"], words(log["data"])
        if topic == SYNC and len(d) == 2:
            sync[pool] = (num(d[0]), num(d[1]))
        elif topic == V2:
            in0, in1, out0, out1 = (num(w) for w in d[:4])
            zero = in0 > 0 and out1 > 0
            x, out = (in0, out1) if zero else (in1, out0)
            if pool not in sync or not x or not out:
                return None
            post = sync[pool]
            rin = post[0 if zero else 1] - x  # 交換前の残高
            rout = post[1 if zero else 0] + out
            if rin <= 0 or rout <= out:
                return None
            fee = out * rin * 1_000_000 // (x * (rout - out))  # 実際の結果から手数料を逆算する
            if not 950_000 <= fee <= 1_000_001:
                return None
            hops.append({"pool": pool, "v3": False, "zero": zero, "fee": min(fee, 1_000_000), "in": x})
        elif topic in V3:
            a0 = num(d[0])
            zero = 0 < a0 < 1 << 255
            hops.append({"pool": pool, "v3": True, "zero": zero, "fee": 0, "in": a0 if zero else num(d[1])})
        elif topic in OTHER_SWAPS:
            return None
    return hops


def route_of(rpc, cache, hops, start):
    """start から始まって start に戻る 1 周に並べる。分岐や同じプールの 2 度使いは対象外。"""
    if len({h["pool"] for h in hops}) != len(hops):
        return None
    by_in = {}
    for h in hops:
        if h["pool"] not in cache:
            t0, t1 = rpc.call(h["pool"], "token0"), rpc.call(h["pool"], "token1")
            cache[h["pool"]] = (addr(t0[0]), addr(t1[0])) if t0 and t1 else None
        pair = cache[h["pool"]]
        if pair is None:
            return None
        token_in, token_out = pair if h["zero"] else pair[::-1]
        if token_in in by_in:
            return None
        by_in[token_in] = (h, token_out)
    path, token = [], start
    while token in by_in:
        h, token = by_in.pop(token)
        path.append(h)
    return path if path and token == start and not by_in else None


def quoter_code(work):
    project = work / "forge"
    (project / "src").mkdir(parents=True, exist_ok=True)
    shutil.copy(HERE / "Quote.sol", project / "src" / "Quote.sol")
    (project / "foundry.toml").write_text('[profile.default]\nsolc = "0.8.28"\nevm_version = "prague"\n'
                                          'optimizer = true\n')
    out = subprocess.run(["forge", "inspect", "--root", str(project), "Quote", "deployedBytecode"],
                         check=True, capture_output=True, text=True).stdout
    return out.split()[-1]


def quote(rpc, code, path, amount, block):
    # route((address,bool,bool,uint256)[],uint256)
    data = SEL_ROUTE + f"{64:064x}{amount:064x}{len(path):064x}"
    for h in path:
        data += arg(h["pool"]) + f"{int(h['v3']):064x}{int(h['zero']):064x}{h['fee']:064x}"
    try:
        out = rpc("eth_call", [{"to": QUOTER, "data": data}, hex(block), {QUOTER: {"code": code}}])
    except RuntimeError:
        return None
    return int(out, 16)


def replay(work, min_usd):
    data = load(work, "rows")
    px = data["px"]
    rows = [r for r in data["rows"]
            if r["usd"] >= min_usd and len(r["txs"]) == 1 and r["txs"][0]["gp"] > 0]
    rpc, cache, code, results = Rpc(rpc_url()), {}, quoter_code(work), []
    for r in rows:
        tx = r["txs"][0]
        hops = swaps_of(tx["logs"])
        majors = [t for t, v in r["net"].items() if v > 0 and t in MAJORS]
        start = max(majors, key=lambda t: r["net"][t] * px[t]) if majors else WBNB
        path = route_of(rpc, cache, hops, start) if hops else None
        item = {"tx": tx["tx"], "to": r["to"], "usd": r["usd"], "block": r["block"], "hops": len(hops or []),
                "lags": {}}
        results.append(item)
        if path is None:
            item["skip"] = "経路が対象外"
            continue
        item["pools"] = [h["pool"] for h in path]
        gas_usd = r["gas_usd"]
        for lag in LAGS:  # ブロック N-lag の終わりの状態
            best = None
            for scale in SCALES:
                amount = int(path[0]["in"] * scale)
                out = quote(rpc, code, path, amount, r["block"] - lag)
                if out is None:
                    continue
                profit = (out - amount) * px[start] - gas_usd if out else None
                if profit is not None and (best is None or profit > best):
                    best = profit
                time.sleep(0.05)
            item["lags"][lag] = best
        print(f"{r['usd']:8.2f} ドル hops={len(path)} " +
              " ".join(f"N-{k}={'-' if v is None else format(v, '.2f')}" for k, v in item["lags"].items()), flush=True)
    dump(work, "replay", results)
    (work / "replay.json").write_text(json.dumps(results, indent=1))
    done = [x for x in results if "skip" not in x]
    print(f"\nreplay: 対象 {len(results)} 件、見積もれた経路 {len(done)} 件、RPC {rpc.calls} 回")
    for lag in LAGS:
        hit = [x for x in done if (x["lags"].get(lag) or 0) >= min_usd]
        print(f"  N-{lag} の状態で {min_usd:g} ドル以上: {len(hit)} 件、計 {sum(x['lags'][lag] for x in hit):,.1f} ドル、"
              f"呼び先 {len({x['to'] for x in hit})} 種")


def dump(work, name, obj):
    (work / f"{name}.pkl").write_bytes(pickle.dumps(obj))


def load(work, name):
    return pickle.loads((work / f"{name}.pkl").read_bytes())  # 自分で書いたファイルだけを読む


SEL_ROUTE = ""


def main():
    global SEL_ROUTE
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("stage", choices=["collect", "value", "replay", "all"])
    parser.add_argument("--work", required=True, type=pathlib.Path)
    parser.add_argument("--blocks", type=int, default=1440)
    parser.add_argument("--sample", type=int, default=0, help="value で評価する組数(0 は全部)")
    parser.add_argument("--min-usd", type=float, default=1)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    SEL_ROUTE = subprocess.run(["cast", "sig", "route((address,bool,bool,uint256)[],uint256)"],
                               check=True, capture_output=True, text=True).stdout.strip()
    if args.stage in ("collect", "all"):
        collect(args.work, args.blocks)
    if args.stage in ("value", "all"):
        value(args.work, args.sample)
    if args.stage in ("replay", "all"):
        replay(args.work, args.min_usd)


if __name__ == "__main__":
    main()
