#!/usr/bin/env python3
"""過去の清算を、本番のコントラクトで直前のブロックに対して再現する(eth_call だけ。送信しない)。

scripts/liquidation_scan.py --json の出力から、Venus Core と Aave V3 の
「直前のブロックから可能で、担保を引き出せた」清算を選ぶ。
本番のコントラクトのコードを差し込んだ eth_call を、返済額を変えて打つ。

使い方: scripts/replay_liquidations.py scan.json 結果.jsonl [--date 2026-12-05] [--min-usd 500] [--limit N]

結果は 1 件 1 行で追記する。同じファイルを指定すると、済んだ件を飛ばして続きから動く。
分かるのは「直前のブロックの状態で実行して利益が出たか」まで。競争に勝てたかは分からない。
"""
import argparse, concurrent.futures, datetime, json, pathlib, sys, threading, time, urllib.request

from liquidation_scan import ATLAS, ROOT, TOPICS, WBNB, Rpc, addr, arg, num, rpc_url, words

VENUS = "0xfd36e2c2a6789db23113685031d7f16329158384"
AAVE = "0x6807dc923806fe8fd134338eabca509979a7e0cb"
QUOTER = "0xb048bbc1ee6b733fffcfb9e9cef7375518e25997"
MULTICALL3 = "0xca11bde05977b3631167028862be2a173976ca11"
USDT = "0x55d398326f99059ff775485246999027b3197955"
VAI = "0x4bd17003473389a42daf6a0a729f6fdb328bbbd7"
FEES = (100, 500, 2500, 10000)
CAP_USD = 2000  # 本番の SEND_MAX_REPAY_USD の既定値
JST = datetime.timezone(datetime.timedelta(hours=9))


def env(name):
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip().strip("\"'")
    raise SystemExit(f"{name} がありません")


def word(n):
    return f"{n:064x}"


def dyn(hexdata):
    """bytes の ABI(長さ + 32 バイト境界まで 0 詰め)。"""
    return word(len(hexdata) // 2) + hexdata + "0" * (-len(hexdata) % 64)


def aggregate3(calls):
    """calls = [(to, data の hex(0x なし))]。失敗を許す。"""
    items = [arg(to) + word(1) + word(0x60) + dyn(data) for to, data in calls]
    offsets, at = [], 32 * len(items)
    for item in items:
        offsets.append(word(at))
        at += len(item) // 2
    return "0x82ad56cb" + word(0x20) + word(len(items)) + "".join(offsets) + "".join(items)


def decode_aggregate3(out):
    data = out[2:]
    at = lambda i: num(data[i * 2:i * 2 + 64])
    base = at(0) + 32
    results = []
    for i in range(at(at(0))):
        start = base + at(base + 32 * i)
        body = start + at(start + 32)
        length = at(body)
        results.append((at(start) == 1, data[(body + 32) * 2:(body + 32 + length) * 2]))
    return results


class Node(Rpc):
    """revert の中身を捨てずに返す。"""

    def raw(self, method, params):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        headers = {"Content-Type": "application/json", "User-Agent": "research"}
        error = "unknown"
        for attempt in range(5):
            self.calls += 1
            try:
                with urllib.request.urlopen(urllib.request.Request(self.url, body, headers), timeout=60) as r:
                    reply = json.load(r)
                if "error" not in reply:
                    return reply["result"], None
                error = str(reply["error"].get("message"))
                if "revert" in error:
                    return None, reply["error"].get("data") or error
            except Exception as e:  # URL を含みうるので、型名だけ残す
                error = type(e).__name__
            time.sleep(1.5 * (attempt + 1))
        raise RuntimeError(error.replace(self.url, "<rpc>")[:150])


def reason(data):
    data = str(data)
    if data.startswith("0x08c379a0"):
        raw = data[10:]
        return bytes.fromhex(raw[128:128 + num(raw[64:128]) * 2]).decode(errors="replace")
    if data.startswith("0x88215f9c"):
        return "ProfitTooLow"
    if data.startswith("0xe7208c36"):
        return f"VenusError({num(data[10:74])})"
    return data[:10]


class Replay:
    def __init__(self):
        self.rpc = Node(rpc_url())
        self.owner = "0x70bc6d2a2c20c9b444d01a9eaedd5de25d2036b9"
        self.contract = {k: env(f"SEND_{k.upper()}_LIQUIDATOR").lower() for k in ("venus", "aave")}
        self.code = {k: self.rpc("eth_getCode", [a, "latest"]) for k, a in self.contract.items()}
        provider = addr(self.rpc("eth_call", [{"to": AAVE, "data": "0x0542975c"}, "latest"]))
        self.oracle = addr(self.rpc("eth_call", [{"to": provider, "data": "0xfca513a8"}, "latest"]))
        self.bnb = {}

    def bnb_usd(self, block):
        if block not in self.bnb:
            out = self.rpc("eth_call", [{"to": self.oracle, "data": "0xb3596f07" + arg(WBNB)}, hex(block)])
            self.bnb[block] = num(out[2:]) / 1e8
        return self.bnb[block]

    def path(self, collateral, debt, amount, block):
        """bot と同じ候補から、見積もりが最も多い経路を選ぶ。"""
        if collateral == debt:
            return ""
        fee = lambda f: f"{f:06x}"
        paths = [collateral[2:] + fee(a) + debt[2:] for a in FEES]
        for mid in (WBNB, USDT):
            if mid not in (collateral, debt):
                paths += [collateral[2:] + fee(a) + mid[2:] + fee(b) + debt[2:] for a in FEES for b in FEES]
        best = (0, None)
        for i in range(0, len(paths), 10):
            chunk = paths[i:i + 10]
            calls = [(QUOTER, "cdca1753" + word(0x40) + word(amount) + dyn(p)) for p in chunk]
            out, error = self.rpc.raw("eth_call", [{"to": MULTICALL3, "data": aggregate3(calls)}, hex(block)])
            if error:
                continue
            for p, (ok, data) in zip(chunk, decode_aggregate3(out)):
                if ok and data and num(data[:64]) > best[0]:
                    best = (num(data[:64]), p)
        return best[1]

    def simulate(self, case, repay, path, block):
        """(利益(借入トークンの最小単位), ガス量, 失敗の理由)。"""
        protocol = case["protocol"]
        if protocol == "venus":
            data = ("0x6ba121e6" + arg(case["vdebt"]) + arg(case["borrower"]) + word(repay)
                    + arg(case["vcollateral"]) + word(0) + word(0xc0) + dyn(path))
        else:
            data = ("0xf3cf6097" + arg(case["collateral"]) + arg(case["debt"]) + arg(case["borrower"])
                    + word(repay) + word(0) + word(0xc0) + dyn(path))
        target = self.contract[protocol]
        params = [{"from": self.owner, "to": target, "data": data}, hex(block),
                  {target: {"code": self.code[protocol]}}]
        out, error = self.rpc.raw("eth_call", params)
        if error:
            return None, None, reason(error)
        gas, error = self.rpc.raw("eth_estimateGas", params)
        return num(out[2:66]), (None if error else int(gas, 16)), None

    def one(self, event):
        receipt = self.rpc("eth_getTransactionReceipt", [event["tx"]])
        log = next(l for l in receipt["logs"]
                   if TOPICS.get(l["topics"][0]) == event["kind"] and l["address"].lower() == event["market"]
                   and self._matches(l, event))
        f = [t[2:] for t in log["topics"][1:]] + words(log["data"])
        case = {"protocol": "venus" if event["root"] == VENUS else "aave",
                "debt": event["debt"], "collateral": event["collateral"]}
        if case["protocol"] == "venus":
            case.update(borrower=addr(f[1]), vdebt=event["market"], vcollateral=addr(f[3]))
        else:
            case.update(borrower=addr(f[2]))
        block, actual = event["block"], event["amount"]
        unit_usd = event["usd"] / actual
        row = {k: event[k] for k in ("tx", "block", "index", "time", "usd", "debt", "collateral", "amount")}
        row.update(protocol=case["protocol"], borrower=case["borrower"], atlas=event["to"] == ATLAS,
                   winner=event["to"], winner_gwei=int(receipt["effectiveGasPrice"], 16) / 1e9,
                   bnb_usd=self.bnb_usd(block - 1), sizes=[])
        if event["debt"] == VAI:
            row["skip"] = "VAI"
            return row
        sizes = {"full": actual, "half": actual // 2, "quarter": actual // 4}
        if event["usd"] > CAP_USD:
            sizes["cap"] = int(actual * CAP_USD * 0.999 / event["usd"])
        full_path = None
        for name, repay in sizes.items():
            seized = event["seized"] * repay // actual
            path = self.path(event["collateral"], event["debt"], seized, block - 1)
            item = {"name": name, "usd": repay * unit_usd}
            if path is None:
                item["error"] = "経路の見積もりなし"
            else:
                profit, gas, error = self.simulate(case, repay, path, block - 1)
                if error:
                    item["error"] = error
                else:
                    item.update(gross=profit * unit_usd, gas=gas, hops=(len(path) - 40) // 46 if path else 0)
                    if full_path is None:
                        full_path = (repay, path)
            row["sizes"].append(item)
        # 何ブロック前から取れたか(放置されていたものほど、この bot でも間に合う見込みがある)
        row["open"] = {}
        if full_path:
            for back in (3, 10):
                profit, _, error = self.simulate(case, *full_path, block - 1 - back)
                row["open"][str(back)] = None if error else profit * unit_usd
        return row

    @staticmethod
    def _matches(log, event):
        f = [t[2:] for t in log["topics"][1:]] + words(log["data"])
        if event["kind"] == "compound":
            return num(f[2]) == event["amount"]
        return num(f[3]) == event["amount"] and addr(f[1]) == event["debt"] and addr(f[0]) == event["collateral"]


def select(events, date, min_usd):
    out = []
    for e in events:
        if e["root"] not in (VENUS, AAVE) or not e["prev"] or e["stuck"] is not False:
            continue
        if not e["usd"] or e["usd"] < min_usd or e["collateral"] is None or e["seized"] is None:
            continue
        if date and datetime.datetime.fromtimestamp(e["time"], JST).date().isoformat() != date:
            continue
        out.append(e)
    return sorted(out, key=lambda e: (e["block"], e["index"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scan")
    parser.add_argument("out")
    parser.add_argument("--date")
    parser.add_argument("--min-usd", type=float, default=500)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()

    events = select(json.loads(pathlib.Path(args.scan).read_text()), args.date, args.min_usd)
    out = pathlib.Path(args.out)
    key = lambda e: (e["tx"], e["amount"], e["debt"], e["collateral"])
    done = set()
    if out.exists():
        done = {key(r) for r in map(json.loads, out.read_text().splitlines()) if "failed" not in r}
    todo = [e for e in events if key(e) not in done]
    if args.limit:  # 全体から均等に抜き出す
        todo = todo[::max(1, len(todo) // args.limit)][:args.limit]
    print(f"対象 {len(events)} 件、済み {len(events) - len([e for e in events if key(e) not in done])} 件、今回 {len(todo)} 件", flush=True)
    replay, lock, count = Replay(), threading.Lock(), 0

    def work(event):
        try:
            return replay.one(event)
        except Exception as e:  # 1 件の失敗で全体を止めない。次の実行でやり直す
            message = str(e).replace(replay.rpc.url, "<rpc>")[:150]
            return {**{k: event[k] for k in ("tx", "amount", "debt", "collateral")},
                    "failed": f"{type(e).__name__}: {message}"}

    with out.open("a") as handle, concurrent.futures.ThreadPoolExecutor(8) as pool:
        for row in pool.map(work, todo):
            with lock:
                handle.write(json.dumps(row) + "\n")
                handle.flush()
                count += 1
                if count % 50 == 0 or count == len(todo):
                    print(f"{count}/{len(todo)} 件、RPC {replay.rpc.calls} 回", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
