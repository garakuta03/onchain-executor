#!/usr/bin/env python3
"""BSC の清算をイベントの形から一括で拾い、サービスごとに集計する(読み取りだけ)。

受け取る担保を金庫の現金で引き出せるかを必ず確認する(清算の直前の時点)。
担保を DEX で売れるかは確認しないので、対応する前に別に確かめる。

使い方: scripts/liquidation_scan.py [--days 7] [--min-usd 50] [--json out.json]

アーカイブ RPC の URL は環境変数 BSC_ARCHIVE_RPC_URL か .env から読み、表示しない。
価格は DefiLlama の清算時点の値(1 時間単位)なので、金額は目安。
"""
import argparse, collections, json, os, pathlib, time, urllib.request

TOPICS = {
    "0xe413a321e8681d831f4dbccbca790d2952b56f977908e45be37335533e005286": "aave",  # LiquidationCall(address,address,address,uint256,uint256,address,bool)
    "0x298637f684da70674f26509b10f07ec2fbc77a335ab1e7d6215a4b2484d8bb52": "compound",  # LiquidateBorrow(address,address,uint256,address,uint256)
    "0xa4946ede45d0c6f06a0f5ce92c9ad3b4751452d2fe0e25010783bcab57a67e41": "morpho",  # Liquidate(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)
    "0x8246cc71ab01533b5bebc672a636df812f10637ad720797319d5741d5ebb3962": "euler",  # Liquidate(address,address,address,uint256,uint256)
}
SEL = {
    "exchangeRateStored": "0x182df0f5",
    "getCash": "0x3b1d21a2",
    "cash": "0x961be391",
    "balanceOf": "0x70a08231",
    "getReserveData": "0x35ea6a75",
    "symbol": "0x95d89b41",
    "comptroller": "0x5fe3b567",
    "underlying": "0x6f307dc3",
    "asset": "0x38d52e0f",
    "getAccountLiquidity": "0x5ec88c79",
    "getUserAccountData": "0xbf92857c",
    "checkLiquidation": "0x88aa6f12",
    "convertToAssets": "0x07a2d13a",
    "ADDRESSES_PROVIDER": "0x0542975c",
    "getMarketId": "0x568ef470",
    "oracle": "0x7dc0d1d0",
    "idToMarketParams": "0x2c3c9157",
    "isHealthy": "0x2c2c904f",
    "token0": "0x0dfe1681",
    "token1": "0xd21220a7",
}
ATLAS = "0x21b7d28b882772a1cfe633daee6f42ebb95dec4e"  # Chainlink SVR の入札(BSC)
WBNB = "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c"
ROOT = pathlib.Path(__file__).resolve().parent.parent


def rpc_url():
    if url := os.environ.get("BSC_ARCHIVE_RPC_URL"):
        return url
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith("BSC_ARCHIVE_RPC_URL="):
            return line.split("=", 1)[1].strip().strip("\"'")
    raise SystemExit("BSC_ARCHIVE_RPC_URL がありません")


class Rpc:
    def __init__(self, url):
        self.url, self.calls = url, 0

    def __call__(self, method, params):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        headers = {"Content-Type": "application/json", "User-Agent": "research"}
        for attempt in range(4):
            self.calls += 1
            try:
                with urllib.request.urlopen(urllib.request.Request(self.url, body, headers), timeout=60) as r:
                    reply = json.load(r)
                if "error" not in reply:
                    return reply["result"]
                error = str(reply["error"].get("message"))
                if "revert" in error:
                    break
            except Exception as e:  # URL を含みうるので、型名だけ残す
                error = type(e).__name__
            time.sleep(1.5 * (attempt + 1))
        raise RuntimeError(error.replace(self.url, "<rpc>")[:150])

    def call(self, to, name, args="", block="latest"):
        """戻り値を 32 バイトごとに分けて返す。呼べなければ None。"""
        try:
            out = self("eth_call", [{"to": to, "data": SEL[name] + args}, block])
        except RuntimeError:
            return None
        return words(out) or None


def words(data):
    return [data[i:i + 64] for i in range(2, len(data), 64)]


def addr(word):
    return "0x" + word[-40:]


def arg(address):
    return address[2:].lower().rjust(64, "0")


def num(word):
    return int(word, 16)


def scan(rpc, topics, start, head):
    logs, block, step = [], start, 50_000
    while block <= head:
        end = min(block + step - 1, head)
        try:
            logs += rpc("eth_getLogs", [{"topics": [topics], "fromBlock": hex(block), "toBlock": hex(end)}])
        except RuntimeError:
            if step <= 2_000:
                raise
            step //= 2
            continue
        block = end + 1
    return logs


class Markets:
    def __init__(self, rpc):
        self.rpc, self.cache = rpc, {}

    def get(self, address, kind):
        """(サービスを束ねるアドレス, 借入トークン)。形が違うコントラクトは None。"""
        if address not in self.cache:
            self.cache[address] = self._load(address, kind)
        return self.cache[address]

    def _load(self, address, kind):
        if kind == "compound":
            root = self.rpc.call(address, "comptroller")
            if not root:
                return None
            token = self.rpc.call(address, "underlying")
            return addr(root[0]), addr(token[0]) if token else WBNB
        if kind == "euler":
            token = self.rpc.call(address, "asset")
            return ("euler", addr(token[0])) if token else None
        return address, None


def decode(rpc, markets, log):
    """1 件の清算。prev は「直前のブロックの時点で清算できたか」。"""
    kind = TOPICS[log["topics"][0]]
    emitter = log["address"].lower()
    market = markets.get(emitter, kind)
    if market is None:
        return None
    root, debt = market
    block = int(log["blockNumber"], 16)
    before = hex(block - 1)
    f = [t[2:] for t in log["topics"][1:]] + words(log["data"])
    e = {"kind": kind, "root": root, "market": emitter, "block": block, "tx": log["transactionHash"],
         "index": int(log["transactionIndex"], 16), "debt": debt, "amount": None,
         "collateral": None, "seized": None, "prev": None, "stuck": None}
    if kind == "compound":
        e["amount"] = num(f[2])
        # 受け取った担保の持ち分を、金庫の現金で引き出せるか(罠の確認)
        share = addr(f[3])
        token = rpc.call(share, "underlying")
        rate = rpc.call(share, "exchangeRateStored", block=before)
        cash = rpc.call(share, "getCash", block=before)
        if rate:
            underlying = num(f[4]) * num(rate[0]) // 10**18
            e.update(collateral=addr(token[0]) if token else WBNB, seized=underlying)
            e["stuck"] = num(cash[0]) < underlying if cash else None
        w = rpc.call(root, "getAccountLiquidity", arg(addr(f[1])), before)
        e["prev"] = num(w[2]) > 0 if w else None
    elif kind == "aave":
        e.update(debt=addr(f[1]), collateral=addr(f[0]), amount=num(f[3]), seized=num(f[4]))
        reserve = rpc.call(emitter, "getReserveData", arg(e["collateral"]), before)
        if reserve and len(reserve) > 8:
            held = rpc.call(e["collateral"], "balanceOf", arg(addr(reserve[8])), before)
            e["stuck"] = num(held[0]) < e["seized"] if held else None
        w = rpc.call(emitter, "getUserAccountData", arg(addr(f[2])), before)
        e["prev"] = num(w[5]) < 10**18 if w else None
    elif kind == "euler":
        e["amount"] = num(f[3])
        vault = addr(f[2])
        token = rpc.call(vault, "asset")
        assets = rpc.call(vault, "convertToAssets", f[4], hex(block))
        if token and assets:
            e.update(collateral=addr(token[0]), seized=num(assets[0]))
            cash = rpc.call(vault, "cash", block=before)
            e["stuck"] = num(cash[0]) < num(assets[0]) if cash else None
        w = rpc.call(emitter, "checkLiquidation", arg(addr(f[0])) + arg(addr(f[1])) + arg(vault), before)
        e["prev"] = num(w[0]) > 0 if w else None
    else:  # morpho 系(Lista など)
        market_id, borrower = f[0], f[2]
        p = rpc.call(emitter, "idToMarketParams", market_id)
        if not p:
            return None
        e.update(debt=addr(p[0]), collateral=addr(p[1]), amount=num(f[3]), seized=num(f[5]), stuck=False)
        w = rpc.call(emitter, "isHealthy", "".join(p[:5]) + market_id + arg(addr(borrower)), before)
        e["prev"] = num(w[0]) == 0 if w else None
    return e


def prices(tokens, timestamp):
    """timestamp の時点の、最小単位 1 あたりのドル価格。"""
    out, tokens = {}, sorted(tokens)
    for i in range(0, len(tokens), 40):
        url = f"https://coins.llama.fi/prices/historical/{timestamp}/" + ",".join("bsc:" + t for t in tokens[i:i + 40])
        request = urllib.request.Request(url, headers={"User-Agent": "research"})
        for attempt in range(5):
            try:
                with urllib.request.urlopen(request, timeout=30) as r:
                    coins = json.load(r)["coins"]
                break
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(3 * (attempt + 1))
        for key, coin in coins.items():
            if "decimals" in coin:
                out[key.split(":")[1].lower()] = coin["price"] / 10 ** coin["decimals"]
    return out


def label(rpc, kind, root):
    if kind == "aave" and (provider := rpc.call(root, "ADDRESSES_PROVIDER")):
        if w := rpc.call(addr(provider[0]), "getMarketId"):
            return bytes.fromhex("".join(w[2:]))[:num(w[1])].decode(errors="replace")
    return ""


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=float, default=7)
    parser.add_argument("--min-usd", type=float, default=50)
    parser.add_argument("--json", help="全件の明細を書き出すファイル")
    args = parser.parse_args()

    rpc = Rpc(rpc_url())
    head = int(rpc("eth_blockNumber", []), 16)
    start = head - int(args.days * 86400 / 0.45)
    logs = scan(rpc, list(TOPICS), start, head)
    markets = Markets(rpc)
    events, skipped = [], 0
    for log in logs:
        e = decode(rpc, markets, log)
        if e is None:
            skipped += 1
            continue
        events.append(e)
    senders = {}
    for e in events:
        if e["tx"] not in senders:
            tx = rpc("eth_getTransactionByHash", [e["tx"]])
            senders[e["tx"]] = (tx["from"].lower(), (tx["to"] or "").lower())
        e["from"], e["to"] = senders[e["tx"]]
    hours = collections.defaultdict(list)  # 1 時間ごとにまとめて価格を引く
    for e in events:
        block = rpc("eth_getBlockByNumber", [hex(e["block"]), False])
        e["time"] = int(block["timestamp"], 16)
        hours[e["time"] // 3600].append(e)
    for hour, rows in hours.items():
        px = prices({t for e in rows for t in (e["debt"], e["collateral"]) if t}, hour * 3600 + 1800)
        for e in rows:
            e["usd"] = e["amount"] * px[e["debt"]] if e["debt"] in px else None
            if e["usd"] is not None and e["usd"] > 1e9:  # 偽のトークンや壊れた価格は数えない
                e["usd"] = None
            known = e["usd"] is not None and e["collateral"] in px and e["seized"] is not None
            e["gross"] = e["seized"] * px[e["collateral"]] - e["usd"] if known else None

    groups = collections.defaultdict(list)
    for e in events:
        groups[(e["kind"], e["root"])].append(e)
    print(f"ブロック {start}〜{head}({args.days} 日)、清算 {len(events)} 件、対象外の形 {skipped} 件、"
          f"価格不明 {sum(e['usd'] is None for e in events)} 件、RPC {rpc.calls} 回")
    print(f"大口 = 返済 {args.min_usd:g} ドル以上。担保を引き出せないものは利益に数えない。前 = 直前のブロックから清算できた、同 = 同じブロックで決着")
    for (kind, root), rows in sorted(groups.items(), key=lambda kv: -sum(e["usd"] or 0 for e in kv[1])):
        big = [e for e in rows if (e["usd"] or 0) >= args.min_usd]
        stuck = [e for e in big if e["stuck"]]
        early = [e for e in big if e["prev"] is True and e["stuck"] is False]
        winners = collections.Counter(e["to"] for e in big)
        print(f"\n{kind} {root} {label(rpc, kind, root)}".rstrip())
        print(f"  全 {len(rows)} 件、返済計 {sum(e['usd'] or 0 for e in rows):,.0f} ドル、"
              f"入札経由 {sum(e['to'] == ATLAS for e in rows)} 件")
        print(f"  大口 {len(big)} 件: 前 {len(early)}、同 {sum(e['prev'] is False for e in big)}、"
              f"不明 {sum(e['prev'] is None for e in big)}")
        print(f"  大口の担保: 引き出せない {len(stuck)} 件、確認できない {sum(e['stuck'] is None for e in big)} 件"
              f"{'  ※罠の疑い' if stuck else ''}")
        if big:
            print(f"  大口の呼び先 {len(winners)} 種、最多 {winners.most_common(1)[0][1]} 件")
        if early:
            gross = sum(e["gross"] for e in early if e["gross"] is not None)
            print(f"  前で引き出せる大口: 返済計 {sum(e['usd'] for e in early):,.0f} ドル、担保との差額計 {gross:,.0f} ドル"
                  f"(差額不明 {sum(e['gross'] is None for e in early)} 件)")
    if args.json:
        pathlib.Path(args.json).write_text(json.dumps(events))


if __name__ == "__main__":
    main()
