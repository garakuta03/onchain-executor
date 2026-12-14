# フェーズ1: BSC 原子清算コントラクトとフォーク検証 実装計画

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> 実行方法は指定済み: **実装は Codex**。タスクごとに Codex に渡し、Claude がレビューしてから次へ進む。ネットワークが必要な導入作業とコミットは、Codex の環境でできなければ Claude が行う。

**Goal:** Venus と Aave V3 の原子清算が、過去の実清算の直前ブロックで差引黒字になるかをフォークテストで確かめる。

**Architecture:** `LiquidatorBase` が借入・換金・利益確認・送金を持ち、`VenusLiquidator` と `AaveV3Liquidator` が清算だけを実装する。TypeScript のスクリプトが対象を JSON に集め、Foundry のフォークテストがそれを読んで結果を書き出す。

**Tech Stack:** Solidity + Foundry、OpenZeppelin (SafeERC20)、TypeScript + viem + tsx + `node:test`

**Spec:** [設計書](../specs/2026-12-15-phase1-liquidation-contracts-design.md)

## Global Constraints

- `contracts/` は `verification/` を参照しない。
- デプロイ、メインネット送金、秘密鍵を扱うコードや設定は作らない。
- テストを通すために、コントラクトの残高やオンチェーンの価格を書き換えて黒字に見せない(フォークテストで `deal`、`store`、`mockCall` を使わない)。
- RPC の URL は `.env` の `BSC_ARCHIVE_RPC_URL` だけから読む。ログ、レポート、コミットに出さない。
- `.env`、`lib/`、`out/`、`cache/`、`node_modules/`、`verification/logs/` は Git に入れない。
- すべてのアクション(RPC 呼び出し、スクリプトの各処理、フォークテストの各ケース)を `verification/logs/*.jsonl` に 1 行ずつ記録する。項目は `ts, actor, action, input, ok, error`。
- ログの書き込みは言語ごとに 1 関数に集める(後で制限を加えるため)。RPC の URL と API キーは出さない。
- 返済額 $500〜$50,000、プロトコルごとに 30 件。
- 借入は Aave V3 `flashLoanSimple`。手数料率はチェーンから読む。
- VAI の清算は対象外。

アドレス(候補。使う前に Task 1 の確認を通し、出典をコードのコメントに残す):

| 名前 | アドレス |
|---|---|
| Aave V3 Pool | `0x6807dc923806fE8Fd134338EABCA509979a7e0cB` |
| Venus Comptroller | `0xfD36E2c2a6789Db23113685031d7F16329158384` |
| vBNB | `0xA07c5b74C9B40447a954e1466938b865b6BBea36` |
| WBNB | `0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c` |
| PancakeSwap V3 SwapRouter | `0x1b81D678ffb9C0263b24A97847620C99d213eB14` |
| PancakeSwap V3 QuoterV2 | `0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997` |

## Review Focus

1. コントラクトに誰かがトークンや BNB を送りつけていても、利益が水増しされず、実行も止まらない(Task 3)。
2. Venus の関数が revert せずエラーコードを返した場合、全体を revert する(Task 4)。
3. RPC が古い範囲に空の結果を返す場合、「清算なし」と扱わず停止する(Task 2)。
4. 収集を中断して再開しても、件の重複や取得範囲の抜けがない(Task 2)。
5. RPC 未設定やケース 0 件で、フォークテストが成功扱いにならない。1 件の失敗で残りが止まらない(Task 5)。

---

### Task 1: 環境準備

**Files:**
- Create: `.gitignore`, `.env.example`, `foundry.toml`, `remappings.txt`, `verification/check-rpc.sh`

**Interfaces:**
- Produces: `foundry.toml` は `src = "contracts"`、`test = "verification/test"`、`fs_permissions` で `verification/cases` を read、`verification/reports` と `verification/logs` を read-write。`solc` は固定版。

- [ ] **Step 1:** `git init` し、`.gitignore` を作る。`.env.example` は `BSC_ARCHIVE_RPC_URL=` の 1 行。
- [ ] **Step 2:** Foundry を導入し、`forge-std` と `openzeppelin-contracts` を入れる。依存のバージョンは README でなく `foundry.toml` か lock ファイルで固定する。
- [ ] **Step 3:** `verification/check-rpc.sh` を作る。`cast` で次を確認して結果を `verification/logs/check-rpc.jsonl` に記録し、1 つでも失敗したら非 0 で終了する: chain id が 56、200 万ブロック前の `eth_call` が成功、同じブロック付近の Aave Pool のログが 1 件以上、上の表の全アドレスにコードがある。
- [ ] **Step 4:** Run: `bash verification/check-rpc.sh`。Expected: 全項目 `OK`、終了コード 0。API キーがなければここで利用者に依頼する(Task 3 と 4 はキーなしで進められる)。
- [ ] **Step 5:** Commit(`docs/` を含める): `chore: scaffold foundry project and design docs`

### Task 2: 清算イベントの収集

**Files:**
- Create: `verification/discovery/{package.json,tsconfig.json}`, `verification/discovery/src/{cli.ts,scan.ts,enrich.ts,types.ts,log.ts}`
- Test: `verification/discovery/test/scan.test.ts`
- Output: `verification/cases/{venus.json,aave.json}`

**Interfaces:**
- Produces: ケースファイルは `{"cases": Case[]}`。金額は 10 進文字列、アドレスは 0x 文字列。

```ts
type Case = {
  protocol: 'venus' | 'aave'; source: 'chain' | 'onchain'; txHash: `0x${string}`;
  block: number;                 // 実清算のブロック N
  borrower: string;
  debtMarket: string;            // venus: vToken, aave: 原資産
  collateralMarket: string;      // 同上
  actualRepay: string;
  repayAmount: string;           // min(actualRepay, B-1 の close factor 上限)
  repayUsd: number;
  eligible: boolean;             // B-1 で venus: shortfall > 0 / aave: healthFactor < 1e18
  path: `0x${string}`;           // 換金不要なら "0x"
  gasPrice: string;              // 実清算 tx の実効ガス価格 (wei)
};
scanRanges(opts: { from: bigint; to: bigint; chunk: bigint; done: [bigint, bigint][] }): [bigint, bigint][]  // 新しい順の未取得範囲
assertCanary(logs: unknown[]): void   // 空なら throw
mergeCases(existing: Case[], incoming: Case[]): Case[]  // (txHash, borrower, debtMarket, collateralMarket) で一意
log(action: string, input: object, ok: boolean, error?: string): void  // log.ts。URL とキーを伏せて追記
```

- CLI: `npm run discover -- scan --protocol venus|aave --count 30`、`npm run discover -- enrich --protocol venus|aave`。`--chunk N` で 1 回のログ取得ブロック数を指定する(無料枠の上限が事業者ごとに違うため)。`enrich` は `txHash` と `source` しかない行を埋める(後で `onchain` の 9 件を足すため)。
- イベント: Venus `LiquidateBorrow(address,address,uint256,address,uint256)`(全引数 indexed なし、発行元が債務 vToken)、Aave `LiquidationCall(address indexed,address indexed,address indexed,uint256,uint256,address,bool)`。
- USD 価格: B−1 の Venus `Comptroller.oracle().getUnderlyingPrice`、Aave Oracle `getAssetPrice`。
- `path`: B−1 で QuoterV2 に直接と WBNB・USDT 経由の各 fee(100, 500, 2500, 10000)を照会し、受取額が最大のもの。
- 進捗は `verification/discovery/state/*.json`(Git に入れない)に保存する。

- [ ] **Step 1: 失敗するテストを書く**

```ts
test('scanRanges は取得済みを除き新しい順に返す', () => {
  assert.deepEqual(scanRanges({from: 0n, to: 29n, chunk: 10n, done: [[10n, 19n]]}), [[20n, 29n], [0n, 9n]]);
});
test('assertCanary は空の結果で止める', () => { assert.throws(() => assertCanary([]), /canary/); });
test('log は RPC の URL を書かない', () => { /* input に URL を渡し、追記行に含まれないことを assert */ });
test('mergeCases は再開時の重複を足さない', () => { assert.equal(mergeCases([c], [c]).length, 1); });
```

- [ ] **Step 2:** Run: `cd verification/discovery && npm test`。Expected: FAIL(未定義)
- [ ] **Step 3:** 上の型と関数、CLI を実装する。カナリアは実行開始時に、約 200 万ブロック前の Pool ログを取得して `assertCanary` に通す。
- [ ] **Step 4:** Run: `npm test`。Expected: PASS
- [ ] **Step 5:** 両プロトコルで `scan --count 30` を実行する。Expected: 各 30 件、全件 `repayUsd` が 500〜50000。`eligible` の件数を表示する。
- [ ] **Step 6:** Commit(ケース JSON を含む): `feat: collect BSC liquidation cases`

### Task 3: 共通基盤

**Files:**
- Create: `contracts/LiquidatorBase.sol`, `contracts/interfaces/{IAaveV3Pool.sol,IPancakeV3Router.sol}`
- Test: `verification/test/unit/LiquidatorBase.t.sol`, `verification/test/unit/Mocks.sol`

**Interfaces:**
- Produces:

```solidity
abstract contract LiquidatorBase {
    struct Job { address borrower; address debtAsset; address collateralAsset; uint256 repayAmount; uint256 minProfit; bytes path; bytes extra; }
    event LiquidationExecuted(address indexed borrower, address debtAsset, address collateralAsset, uint256 repayAmount, uint256 collateralReceived, uint256 flashFee, uint256 profit);
    event Rescued(address indexed token, uint256 amount);
    error NotOwner(); error NotFlashPool(); error BadInitiator(); error ProfitTooLow(uint256 profit, uint256 minProfit);
    constructor(address owner_, address profitReceiver_, address flashPool_, address swapRouter_);
    function _run(Job memory job) internal returns (uint256 profit);
    function _liquidate(Job memory job) internal virtual;   // 終了時に job.collateralAsset を保有
    function executeOperation(address asset, uint256 amount, uint256 premium, address initiator, bytes calldata params) external returns (bool);
    function rescue(address token) external;                // onlyOwner。address(0) は BNB。送り先は profitReceiver
}
```

- `owner`、`profitReceiver`、`flashPool`、`swapRouter` は immutable。
- 利益と換金量は、実行前後の残高の**差分**で計算する。`profit < minProfit`、または返済に不足すれば `ProfitTooLow`。
- 換金は `exactInput`(`amountOutMinimum = 0`。最後の利益確認で守る)。`debtAsset == collateralAsset` なら換金しない。

- [ ] **Step 1: 失敗するテストを書く**(モックの Pool・Router・ERC20 と、`_liquidate` で担保を受け取る `Harness`)
  - `test_sendsProfitToReceiver`: 受取先の増加が `換金額 - 元本 - 手数料`、コントラクト残高の増加は 0
  - `test_revertsWhenBelowMinProfit`: `expectRevert(ProfitTooLow)`
  - `test_revertsForNonOwner`: `NotOwner`
  - `test_rejectsCallbackFromNonPool`: `NotFlashPool`
  - `test_rejectsForeignInitiator`: `BadInitiator`
  - `test_donatedBalancesNotCountedAsProfit`: 事前に債務資産・担保資産・BNB を送っても `profit` は送る前と同じ値
  - `test_sameAssetSkipsSwap`: Router の呼び出し 0 回
  - `test_rescueSendsOnlyToReceiver`
  - `test_emitsLiquidationAndRescueEvents`: `expectEmit` で両イベントの全項目を確認
- [ ] **Step 2:** Run: `forge test --match-path 'verification/test/unit/*'`。Expected: FAIL
- [ ] **Step 3:** `LiquidatorBase` を実装する(SafeERC20 の `forceApprove`、`receive()` あり)。
- [ ] **Step 4:** 同じコマンド。Expected: 全 PASS
- [ ] **Step 5:** Commit: `feat: add flash liquidation base contract`

### Task 4: Venus

**Files:**
- Create: `contracts/VenusLiquidator.sol`, `contracts/interfaces/IVenus.sol`
- Test: `verification/test/unit/VenusLiquidator.t.sol`

**Interfaces:**
- Consumes: Task 3 の `_run`、`_liquidate`、`Job`
- Produces:

```solidity
constructor(address owner_, address profitReceiver_, address flashPool_, address swapRouter_, address comptroller_, address vBNB_, address wbnb_);
error VenusError(uint256 code);
function liquidate(address vDebt, address borrower, uint256 repayAmount, address vCollateral, uint256 minProfit, bytes calldata path)
    external returns (uint256 profit);   // onlyOwner
```

- [ ] **Step 1:** 清算経路を確認する: `cast call <Comptroller> "liquidatorContract()(address)"`。結果と Liquidator の検証済みソースの関数シグネチャを `IVenus.sol` のコメントに記録する。想定は `liquidateBorrow(address vToken, address borrower, uint256 repayAmount, address vTokenCollateral) payable`。違えば実際の定義に合わせる。
- [ ] **Step 2: 失敗するテストを書く**
  - `test_usesLiquidatorContractWhenSet` / `test_usesVTokenWhenUnset`
  - `test_revertsOnLiquidateErrorCode`、`test_revertsOnRedeemErrorCode`: `VenusError(code)`
  - `test_bnbDebtUnwrapsAndPaysValue`: 清算呼び出しの `msg.value == repayAmount`
  - `test_bnbCollateralIsWrapped`: 換金の入力が WBNB
  - `test_redeemsOnlySeizedVTokens`: 事前に送られた vToken は redeem しない
- [ ] **Step 3:** Run: `forge test --match-path 'verification/test/unit/Venus*'`。Expected: FAIL
- [ ] **Step 4:** 実装する。`debtAsset` は vBNB なら WBNB、他は `underlying()`。担保は、受け取った vToken の増加分だけを redeem する(Liquidator は一部を財務に回すため)。
- [ ] **Step 5:** 同じコマンド。Expected: PASS
- [ ] **Step 6:** Commit: `feat: add Venus liquidator`

### Task 5: フォーク検証ハーネスと Venus の実測

**Files:**
- Create: `verification/test/fork/{ForkReport.sol,VenusFork.t.sol}`
- Output: `verification/reports/venus.json`

**Interfaces:**
- Consumes: Task 2 の `venus.json`、Task 4 の `liquidate`
- Produces: `ForkReport`(abstract。Task 6 が継承)。`_loadCases(string memory path)`、`_log(string memory action, string memory input, bool ok, bytes memory error_)`(`vm.writeLine`)、`_record(Result memory)`、`_writeReport(string memory path)`。

```solidity
struct Result { bytes32 txHash; uint256 blockNumber; bool eligible; bool success; int256 grossProfitUsd; int256 netUsd; uint256 flashFee; uint256 gasUsed; uint256 gasCostUsd; bytes reason; }
```

- ケースごとに `createSelectFork(url, block - 1)` でコントラクトを配備して実行し、`try/catch` で失敗を記録して次へ進む。
- `gasUsed` は `vm.lastCallGas().gasTotalUsed + 21000`。USD 換算は B−1 の Aave Oracle(債務資産と WBNB)。`netUsd = 粗利益(手数料控除後) - gasCost`。
- 最初の実行は `minProfit = 0`。`netUsd < 0` の件は、ガス代相当の `minProfit` を渡して再実行し、`ProfitTooLow` で revert することを確認する。
- `eligible = false` の件は実行せず、一覧に残す。

- [ ] **Step 1:** テストを書く。
  - `test_venusCases`: `assertEq(cases.length >= 30, true)`、全件が一覧にあること、`netUsd > 0` かつ `success` が 1 件以上
  - `BSC_ARCHIVE_RPC_URL` がなければ `vm.envString` で失敗させる(`vm.skip` しない)
- [ ] **Step 2:** Run: `forge test --match-path 'verification/test/fork/Venus*' -vv`。Expected: 最初は `ForkReport` 未実装で FAIL
- [ ] **Step 3:** `ForkReport` を実装する。
- [ ] **Step 4:** 同じコマンド。Expected: PASS と `venus.json`。黒字が 0 件なら、失敗理由を集計して**停止し、利用者に報告する**。テスト条件は緩めない。
- [ ] **Step 5:** Commit: `test: replay Venus liquidations on fork`

### Task 6: Aave V3 と総括

**Files:**
- Create: `contracts/AaveV3Liquidator.sol`, `verification/test/unit/AaveV3Liquidator.t.sol`, `verification/test/fork/AaveFork.t.sol`, `verification/reports/summary.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: Task 3 の基盤、Task 5 の `ForkReport`
- Produces:

```solidity
constructor(address owner_, address profitReceiver_, address flashPool_, address swapRouter_, address lendingPool_);
function liquidate(address collateralAsset, address debtAsset, address borrower, uint256 repayAmount, uint256 minProfit, bytes calldata path)
    external returns (uint256 profit);   // onlyOwner
```

- [ ] **Step 1: 失敗するテストを書く**
  - `test_callsLiquidationCallWithUnderlying`: 引数が `(collateral, debt, borrower, repayAmount, false)`
  - `test_revertsForNonOwner`
- [ ] **Step 2:** Run: `forge test --match-path 'verification/test/unit/Aave*'`。Expected: FAIL
- [ ] **Step 3:** 実装する。
- [ ] **Step 4:** 同じコマンド。Expected: PASS
- [ ] **Step 5:** `test_aaveCases`(条件は `test_venusCases` と同じ)を書いて実行する。Expected: PASS と `aave.json`。黒字 0 件なら停止して報告する。
- [ ] **Step 6:** `summary.md` に、プロトコル別の件数(収集・B−1 適格・成功・差引黒字)、差引利益の合計、失敗理由、「B−1 再現は先着の証拠ではない」「`onchain` の標本とは比較できない」を書く。`README.md` の現在の状態を更新し、実行手順を追記する。
- [ ] **Step 7:** Run: `forge test` と `cd verification/discovery && npm test`。Expected: 全 PASS
- [ ] **Step 8:** Commit: `test: add Aave V3 liquidator and phase 1 summary`
