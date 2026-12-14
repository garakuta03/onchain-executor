# フェーズ2: dry-run 清算ボットと読み取り専用 MCP 実装計画

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> 実行方法は指定済み: **実装は Codex**。タスクごとに Codex に渡し、Claude がレビューしてから次へ進む。ネットワークが必要な作業(crate の取得、RPC を使う確認)とコミットは、Codex の環境でできなければ Claude が行う。

**Goal:** 送信せずに BSC の Venus と Aave V3 を監視し、実際の清算に間に合ったかを記録して MCP で読めるようにする。

**Architecture:** `bot/` の Rust crate 1 つに、バイナリ `bot`(`doctor` / `backfill` / `run` / `mcp`)を置く。判定・分類は RPC を使わない純粋な関数にし、チェーンとのやり取りは `rpc.rs` に集める。`run` が SQLite に書き、`mcp` は読み取り専用で開く。

**Tech Stack:** Rust 1.100.1、`alloy` 2.8、`tokio` 1.54、`rusqlite` 0.44(bundled)、`rmcp` 3.14(Streamable HTTP サーバー)、`axum`、`serde` / `serde_json`、`anyhow`、`clap` 4.6、`flate2`

**Spec:** [設計書](../specs/2026-12-15-phase2-dryrun-bot-design.md)

## Global Constraints

- 秘密鍵を扱わず、トランザクションを送信しない。署名系の crate と feature(`signer-*`)、`eth_sendRawTransaction` を使わない。
- `contracts/` と `verification/` は変更しない。
- NodeReal の URL は `.env` の `BSC_ARCHIVE_RPC_URL` だけから読む。ログ、DB、エラー文、コミットに URL とキーを出さない。
- すべてのアクションを JSONL で残す。項目は `ts, actor, action, input, ok, error`。日ごとに分け、前日分は gzip。
- `state/`(DB とログ)は Git に入れない。
- 費用は 0 円。有料の機能が必要になったら止めて相談する。
- MCP は `127.0.0.1` だけで待ち受ける。待ち受けアドレスは設定で変えられないようにする(変えられるのはポートだけ。既定 8787)。
- 監視は公開 RPC、過去ブロックの照合と一覧の作成は NodeReal。
- コミットメッセージは日本語(接頭辞はそのまま)。末尾の署名行は実行時の指示に従う。

確認済みの事実(2026-12-15):

- `bsc-rpc.publicnode.com`、`rpc-bsc.48.club`、`bsc.blockrazor.xyz` は、state override つきの `eth_call` と `eth_estimateGas` が使える。
- WebSocket の `newHeads` と 1 ブロックの `getLogs` は `publicnode` で使えた。
- NodeReal は `eth_getLogs` が 1 回 50,000 ブロックまで。`eth_callMany` が `transactionIndex` と state override に対応する(`gas` を指定する)。`debug_*` は使えない。
- ブロックの時刻(ミリ秒)= `timestamp × 1000 + mixHash の数値`。

アドレス:

| 名前 | アドレス |
|---|---|
| Aave V3 Pool | `0x6807dc923806fE8Fd134338EABCA509979a7e0cB` |
| Venus Comptroller | `0xfD36E2c2a6789Db23113685031d7F16329158384` |
| vBNB | `0xA07c5b74C9B40447a954e1466938b865b6BBea36` |
| WBNB | `0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c` |
| PancakeSwap V3 SwapRouter | `0x1b81D678ffb9C0263b24A97847620C99d213eB14` |
| PancakeSwap V3 QuoterV2 | `0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997` |
| Multicall3 | `0xcA11bde05977b3631167028862bE2a173976CA11` |

## Review Focus

1. RPC の失敗や multicall の一部失敗を「清算不可」と数えない。不明として残し、次のブロックで確認し直す(Task 5)。
2. WebSocket がエラーを出さずに止まっても、欠落として記録し、つなぎ直す(Task 7)。
3. 再起動しても、同じ清算イベントを二重に数えず、停止中の借入と清算を埋める(Task 4、8)。
4. NodeReal の上限や失敗で照合できない清算は「保留」にし、推測で分類しない(Task 8)。
5. 価格が 0、停止した市場、担保なしの借り手があっても、他の借り手の判定が続く(Task 5)。

## ファイル構成

```
bot/Cargo.toml, Cargo.lock
bot/src/main.rs        サブコマンド
bot/src/config.rs      アドレス、閾値、エンドポイント
bot/src/log.rs         JSONL、秘匿、圧縮
bot/src/rpc.rs         公開 RPC の切り替え、NodeReal、使用量の集計
bot/src/abi.rs         sol! の定義
bot/src/store.rs       SQLite
bot/src/borrowers.rs   借り手一覧と保有資産
bot/src/judge.rs       健全度、階層、価格変化
bot/src/trial.rs       返済額、経路、eth_call、利益
bot/src/watch.rs       稼働中のループ
bot/src/matcher.rs     実際の清算との突き合わせ
bot/src/stats.rs       集計
bot/src/mcp.rs         MCP
bot/tests/replay.rs    NodeReal を使う再生テスト(#[ignore])
deploy/onchain-bot.service
deploy/onchain-mcp.service
```

---

### Task 1: crate の土台(設定、ログ、RPC)

**Files:**
- Create: `bot/Cargo.toml`, `bot/src/{main,lib,config,log,rpc}.rs`
- Modify: `.gitignore`(`state/`、`bot/target/`)、`mise.toml`(導入済みの `rust = "1.100.1"` をコミット)

**Interfaces:**
- Produces:
  - `log::redact(msg: &str, secrets: &[String]) -> String`
  - `log::Logger::new(dir: &Path, secrets: Vec<String>) -> Logger`
  - `Logger::log(&self, actor: &str, action: &str, input: serde_json::Value, error: Option<&str>)`
  - `rpc::Rpc::public(urls: Vec<String>, logger) -> Rpc` / `Rpc::archive(url: String, logger) -> Rpc`
  - `Rpc::call(&self, method: &str, params: Value) -> Result<Value, RpcError>`
  - `Rpc::usage(&self) -> Vec<(String /*method*/, u64)>`
  - `enum RpcError { Transport, Rate, Range, Revert(Bytes), Other(String) }`

- [ ] **Step 1: 失敗するテストを書く**

```rust
#[test]
fn redact_removes_url_and_key_parts() {
    let secrets = vec!["https://x.example.io/v1/abc123".to_string()];
    let out = redact("GET https://x.example.io/v1/abc123 failed for abc123", &secrets);
    assert!(!out.contains("abc123"));
    assert!(!out.contains("https://"));
}
#[tokio::test]
async fn call_fails_over_to_next_url() {
    // 1 本目は閉じたポート、2 本目はテスト内の簡易 HTTP サーバー
    let v = rpc.call("eth_chainId", json!([])).await.unwrap();
    assert_eq!(v, json!("0x38"));
}
#[tokio::test]
async fn revert_is_not_retried_on_other_endpoints() {
    assert!(matches!(err, RpcError::Revert(_)));
    assert_eq!(second_server_hits(), 0);
}
```

日付が変わると前日のファイルが `.gz` になるテスト(`rotates_and_gzips_previous_day`)も、時刻を引数で渡す形で書く。

- [ ] **Step 2:** `cd bot && cargo test` が失敗することを確認する。
- [ ] **Step 3:** 実装する。ログは `state/logs/YYYY-MM-DD.jsonl`、権限 600。秘匿の規則は `verification/discovery/src/log.ts` の `redact` と同じ。
- [ ] **Step 4:** `cargo test` と `cargo clippy --all-targets -- -D warnings` が通ることを確認する。
- [ ] **Step 5:** コミット `feat: ボットの土台(設定、ログ、RPC)を追加`

### Task 2: ABI、差し替え用コード、`bot doctor`

**Files:**
- Create: `bot/src/abi.rs`
- Modify: `bot/src/main.rs`, `bot/src/rpc.rs`(WebSocket の `newHeads` / `logs` 購読)

**Interfaces:**
- Consumes: `Rpc`
- Produces:
  - `abi::Contracts { venus_code: Bytes, aave_code: Bytes }`
  - `abi::runtime_code(rpc: &Rpc, artifact: &Path, ctor_args: Bytes) -> Result<Bytes>`
  - `abi::DUMMY_OWNER`, `abi::DUMMY_RECEIVER`, `abi::SIM_ADDRESS`(定数の `Address`)
  - `rpc::subscribe(ws_url, kind) -> impl Stream<Item = Result<Value>>`
  - `Head { number: u64, hash: B256, block_time_ms: u64, received_ms: u64 }`
  - `Head::parse(header: &Value, received_ms: u64) -> Result<Head>`

差し替え用コードは、`to` を指定しない `eth_call` に「`out/…json` の作成コード + コンストラクタ引数」を渡して得る(immutable が埋まった実行時コードが返る)。`owner` は `DUMMY_OWNER`。事前に `forge build` が必要。

- [ ] **Step 1: テスト**

```rust
#[test]
fn head_time_adds_millis_from_mix_hash() {
    let h = Head::parse(&json!({"number":"0x1","hash": ZERO_HASH,
        "timestamp":"0x6b204279","mixHash":"0x00000000000000000000000000000000000000000000000000000000000002bc"}), 5).unwrap();
    assert_eq!(h.block_time_ms, 0x6b204279u64 * 1000 + 700);
}
#[test]
fn head_rejects_mix_hash_of_1000_or_more() { /* 別の意味の値として Err */ }
```

- [ ] **Step 2:** 失敗を確認する。
- [ ] **Step 3:** 実装する。`bot doctor` は次を順に確かめ、結果を表示して 1 つでも失敗なら非 0 で終了する。
  1. chain id が 56(公開の各 URL と NodeReal)
  2. 公開 RPC で差し替え用コードが作れて、所有者でないアドレスからの `liquidate` が `NotOwner` で revert する
  3. WebSocket で 10 秒に 10 件以上のブロック通知
  4. `publicnode`、48 Club、BlockRazor への往復時間(`eth_chainId` 20 回の中央値)
  5. NTP が同期済み(`timedatectl show -p NTPSynchronized`)
- [ ] **Step 4:** `cargo test` と `cargo run -- doctor` を実行し、全項目が OK になることを確認する。
- [ ] **Step 5:** `bot doctor --soak`(購読と毎ブロックの `getLogs` を続け、切断・欠落・制限の回数を 1 時間ごとにログに出す)を足し、バックグラウンドで 24 時間動かし始める。結果は Task 7 の開始前に確認し、使えなければ止めて相談する(設計書「最初に確かめること」2)。
- [ ] **Step 6:** コミット `feat: 差し替え用コードの生成と環境確認コマンドを追加`

### Task 3: SQLite の保存

**Files:**
- Create: `bot/src/store.rs`

**Interfaces:**
- Produces:
  - `enum Protocol { Venus, Aave }`
  - `enum Class { OutOfScope, MidBlock, Missed, Late, Unprofitable, InTime, Pending }`
  - `struct TrialRecord { protocol, borrower, state_block: u64, head_received_ms, started_ms, finished_ms, debt: Address, collateral: Address, repay: U256, profit: Option<U256>, profit_usd: Option<f64>, gas_used: u64, gas_estimated: bool, gas_price: u128, net_usd: Option<f64>, error: Option<String> }`
  - `struct ActualLiquidation { protocol, tx_hash: B256, log_index: u64, block: u64, tx_index: u64, borrower, liquidator, debt, collateral, repay: U256, gas_price: u128 }`
  - `Store::open(path) -> Result<Store>`(WAL)、`Store::open_readonly(path) -> Result<Store>`
  - `insert_trial(&TrialRecord)`, `open_or_extend_opportunity(&TrialRecord)`, `close_opportunity(protocol, borrower, block)`
  - `insert_actual(&ActualLiquidation) -> Result<bool /*新規*/>`, `set_class(key, Class, reason, facts: Value)`, `pending_actuals()`
  - `record_gap(from_ms, to_ms, from_block, to_block, reason)`, `add_rpc_usage(day, method, n)`, `record_rtt(endpoint, ms)`, `set_cursor(name, block)`, `cursor(name) -> Option<u64>`

- [ ] **Step 1: テスト**

```rust
#[test]
fn same_actual_is_counted_once() {
    assert!(store.insert_actual(&a).unwrap());
    assert!(!store.insert_actual(&a).unwrap());   // (tx_hash, log_index) が一意
}
#[test]
fn consecutive_eligible_trials_form_one_opportunity() {
    // block 10, 11, 12 の試行 → 機会 1 件。close 後の block 20 の試行 → 2 件目
    assert_eq!(store.opportunity_count().unwrap(), 2);
}
#[test]
fn readonly_store_rejects_writes() { assert!(ro.record_rtt("x", 1.0).is_err()); }
```

- [ ] **Step 2〜4:** 失敗確認 → 実装(`U256` は 10 進の TEXT)→ `cargo test` が通る。
- [ ] **Step 5:** コミット `feat: ボットの記録先(SQLite)を追加`

### Task 4: 借り手一覧と `bot backfill`

**Files:**
- Create: `bot/src/borrowers.rs`
- Modify: `bot/src/{store,main,abi}.rs`

**Interfaces:**
- Consumes: `Rpc`, `Store`
- Produces:
  - `borrowers::ranges(from: u64, to: u64, chunk: u64) -> Vec<(u64, u64)>`
  - `borrowers::decode_borrow(protocol, log: &Log) -> Option<Address>`
  - `struct Position { debts: Vec<(Address, U256, f64 /*usd*/)>, collaterals: Vec<(Address, U256, f64)> }`
  - `struct Account { protocol, borrower, health: f64, debt_usd: f64, position: Position }`
  - `borrowers::load_accounts(rpc, protocol, &[Address], block) -> Vec<Result<Account, (Address, String)>>`
  - `borrowers::backfill(archive, store, protocol) -> Result<usize>`、`borrowers::catch_up(rpc, store, protocol, head)`

イベント:
- Venus(全 vToken): `Borrow(address borrower, uint256 borrowAmount, uint256 accountBorrows, uint256 totalBorrows)`
- Aave: `Borrow(address indexed reserve, address user, address indexed onBehalfOf, uint256 amount, uint8 interestRateMode, uint256 borrowRate, uint16 indexed referralCode)`(借り手は `onBehalfOf`)

保有資産: Venus は `getAssetsIn` + `getAccountSnapshot` + `oracle.getUnderlyingPrice`(36 桁から原資産の桁を引いた値)+ `mintedVAIs`。Aave は `getUserConfiguration` のビット + `getReservesList` + `getUserReserveData` + `getAssetPrice`(8 桁)。

- [ ] **Step 1: テスト**

```rust
#[test]
fn ranges_cover_everything_without_overlap() {
    assert_eq!(ranges(0, 120_000, 50_000), vec![(0, 49_999), (50_000, 99_999), (100_000, 120_000)]);
}
#[test]
fn aave_borrow_takes_on_behalf_of() { assert_eq!(decode_borrow(Protocol::Aave, &log), Some(ON_BEHALF)); }
#[tokio::test]
async fn backfill_resumes_after_interruption() {
    // 2 区間目で失敗する偽の RPC。再実行は 2 区間目から始まり、借り手は重複しない
}
#[tokio::test]
async fn backfill_stops_when_canary_is_empty() { /* 古い範囲が空を返す → Err、cursor は進まない */ }
```

- [ ] **Step 2〜3:** 失敗確認 → 実装。開始ブロックは各コントラクトの配備ブロックを `eth_getCode` の二分探索で求める。区間で件数超過になったら半分に割る。開始前に、配備後 100 万ブロック以内の `Borrow` が 1 件以上返ることを確かめる。
- [ ] **Step 4:** `cargo test` が通る。
- [ ] **Step 5:** `cargo run --release -- backfill` を実行し、借り手数と NodeReal の呼び出し回数を記録する。呼び出しが月 1,000 万 CU の 3 割を超えそうなら止めて相談する(見込みは 1 万回未満)。
- [ ] **Step 6:** コミット `feat: 借り手一覧の収集を追加`

### Task 5: 判定(健全度、階層、価格変化)

**Files:**
- Create: `bot/src/judge.rs`

**Interfaces:**
- Consumes: `borrowers::Account`
- Produces:
  - `venus_health(liquidity: U256, shortfall: U256, debt_usd_1e18: U256) -> Option<f64>` — `1 + (liquidity − shortfall) / debt`。債務 0 は `None`
  - `aave_health(health_factor: U256) -> f64`
  - `enum Tier { Near, Far, Ignored }`、`tier(health: f64, debt_usd: f64) -> Tier`
  - `moved_assets(prev: &HashMap<Address, U256>, now: &HashMap<Address, U256>) -> Vec<Address>`
  - `due(now_ms, watch: &WatchList, moved: &[Address]) -> Vec<(Protocol, Address)>`

- [ ] **Step 1: テスト**

```rust
#[test]
fn tiers() {
    assert_eq!(tier(1.09, 1000.0), Tier::Near);
    assert_eq!(tier(1.10, 1000.0), Tier::Far);
    assert_eq!(tier(0.90, 499.0), Tier::Ignored);
}
#[test]
fn venus_shortfall_is_below_one() { assert!(venus_health(U256::ZERO, e18(10), e18(1000)).unwrap() < 1.0); }
#[test]
fn price_moves_of_a_tenth_percent_are_reported() {
    // 10000 → 10010 は対象、10000 → 10009 は対象外、下げも同じ、0 になった資産は対象
}
#[test]
fn far_accounts_are_due_after_five_minutes_or_on_price_move() {}
#[test]
fn unknown_account_keeps_previous_tier_and_stays_due() {
    // 読み取りに失敗した借り手は「清算不可」にせず、次のブロックでも due に含まれる
}
#[test]
fn one_broken_account_does_not_stop_the_batch() {}
```

- [ ] **Step 2〜4:** 失敗確認 → 実装(multicall は `aggregate3` で `allowFailure = true`)→ `cargo test` が通る。
- [ ] **Step 5:** コミット `feat: 清算可否の判定と監視の階層を追加`

### Task 6: 試行エンジン

**Files:**
- Create: `bot/src/trial.rs`

**Interfaces:**
- Consumes: `abi::Contracts`, `borrowers::{Account, Position}`, `store::TrialRecord`
- Produces:
  - `aave_close_limit(health_factor, reserve_debt, total_debt_base, debt_price, debt_unit, collateral_base) -> U256`
  - `aave_avoid_dust(repay, reserve_debt, limit, debt_price, debt_unit) -> U256`
  - `repay_sizes(limit: U256) -> [U256; 3]`(100% / 50% / 25%)
  - `pairs(position: &Position) -> Vec<(Address, Address)>`(返済 × 担保、金額の大きい順に各 2)
  - `candidate_paths(collateral: Address, debt: Address) -> Vec<Bytes>`
  - `net_usd(profit, debt_price_usd, debt_decimals, gas_used, gas_price, bnb_usd) -> f64`
  - `enum At { Block(u64), MidBlock { block: u64, tx_index: u64 } }`
  - `trial(rpc, contracts, account, at: At, fixed: Option<FixedInputs>) -> Vec<TrialRecord>`
  - `struct FixedInputs { repay: U256, debt: Address, collateral: Address, path: Bytes, gas_price: u128 }`
  - `best(records: &[TrialRecord]) -> Option<&TrialRecord>`(`net_usd` 最大)

`aave_close_limit` と `candidate_paths` は `verification/discovery/src/enrich.ts` の `aaveCloseFactorLimit` と `candidatePaths` を移す。Venus の上限は `borrowBalanceStored × closeFactorMantissa / 1e18`。

`aave_avoid_dust`: `repay < reserve_debt` で残りが $1,000 未満なら、`limit == reserve_debt` のときは全額、そうでなければ残りがちょうど $1,000 になる額。

経路: 担保の概算量(`repay` の価値の 1.05 倍)を QuoterV2 に multicall(10 経路ずつ)で投げ、最大を使う。(担保, 返済, 金額の桁)ごとに結果を持ち回る。

呼び出し: `At::Block` は `eth_call` と `eth_estimateGas`(state override)。見積もれなければガスは Venus 2,756,699、Aave 727,147 を使い `gas_estimated = false`。`At::MidBlock` は NodeReal の `eth_callMany`(`gas` = 15,000,000)。公開 RPC がブロックを未取得なら `latest` で 1 回やり直し、`state_block` に実際の値を入れる。`minProfit` は 0(読み取りの試行のみ)。

- [ ] **Step 1: テスト**

```rust
// enrich.test.ts の close factor の期待値を同じ数値で移す
#[test] fn close_limit_matches_phase1_cases() {}
#[test]
fn dust_is_avoided() {
    // 債務 $3,000・上限 $1,500・repay $1,500 → そのまま
    // 債務 $2,500・上限 $2,500(全額可)・repay $1,875 → 2,500
    // 債務 $2,500・上限 $1,800・repay $1,800 → 1,500
}
#[test] fn sizes() { assert_eq!(repay_sizes(U256::from(100)), [100, 50, 25].map(U256::from)); }
#[test]
fn net_subtracts_gas_in_usd() {
    // 利益 10 USDT、gas 1,000,000 × 1 gwei、BNB $600 → 10 − 0.6 = 9.4
    assert!((net - 9.4).abs() < 1e-9);
}
#[tokio::test]
async fn revert_is_recorded_with_reason() { assert!(rec.error.as_deref().unwrap().contains("ProfitTooLow")); }
#[tokio::test]
async fn debt_not_on_aave_is_reported_without_calling() {}
```

- [ ] **Step 2〜4:** 失敗確認 → 実装 → `cargo test` が通る。
- [ ] **Step 5:** `bot/tests/replay.rs` を書く。`verification/cases/*.json` と `verification/reports/*.json` を読み、次を確かめる(NodeReal、`#[ignore]`)。
  - `eligible: true` の Venus 10 件と Aave 3 件が、ブロック B−1 で健全度 1 未満になる。
  - 同じ返済額・資産の組・経路・ガス価格(`FixedInputs`)で、Venus 6 件と Aave 3 件の `net_usd` が正。
  - `At::MidBlock` で、フェーズ1の「直前で実行」が黒字だった Venus 2 件と Aave 2 件が黒字。
  - ボット自身が額と組を選んだ結果は、合否にせず表にして出力する。
- [ ] **Step 6:** `set -a && . ./.env && set +a && cargo test --test replay -- --ignored --nocapture` が通ることを確認する。通らない件は原因を報告する(期待値を緩めない)。
- [ ] **Step 7:** コミット `feat: 試行エンジンとフェーズ1の再生テストを追加`

### Task 7: 稼働中のループ `bot run`

**Files:**
- Create: `bot/src/watch.rs`

**Interfaces:**
- Consumes: Task 1〜6
- Produces: `watch::run(cfg) -> Result<()>`、`watch::HeadTracker::on_head(&mut self, head: &Head) -> HeadEvent`、`enum HeadEvent { Process, Skipped(u64 /*飛ばした数*/), Stale, Gap { from: u64, to: u64 } }`、`HeadTracker::stalled(&self, now_ms) -> bool`

- [ ] **Step 1: テスト**

```rust
#[test]
fn only_the_latest_head_is_processed() { /* 処理中に 3 件届いたら Skipped(2) と最新 1 件 */ }
#[test]
fn missing_numbers_are_a_gap() { assert_eq!(ev, HeadEvent::Gap { from: 101, to: 104 }); }
#[test]
fn silence_of_five_seconds_is_a_stall() {
    assert!(!t.stalled(t0 + 4_999));
    assert!(t.stalled(t0 + 5_000));
}
```

- [ ] **Step 2〜3:** 失敗確認 → 実装。1 ブロックの流れ: 価格の読み取り → `due` → `load_accounts` → 清算可能なら `trial` → 保存。清算可能な間は毎ブロック試し直す。停止や切断は `record_gap` し、再接続後に `catch_up` する。ブロックごとに、受信遅れ(`received_ms − block_time_ms`)と各段階の所要時間を記録する。往復時間は 10 分ごとに測る。
- [ ] **Step 4:** `cargo test` が通る。
- [ ] **Step 5:** `cargo run --release -- run` を 1 時間動かし、処理が次のブロックに間に合った割合、1 ブロックの処理時間の中央値と 95%、公開 RPC の制限回数を記録する。間に合う割合が 9 割未満なら止めて相談する(設計書「最初に確かめること」4)。
- [ ] **Step 6:** コミット `feat: ブロックを追って判定と試行を行うループを追加`

### Task 8: 実際の清算との突き合わせ

**Files:**
- Create: `bot/src/matcher.rs`
- Modify: `bot/src/watch.rs`

**Interfaces:**
- Consumes: `store::{ActualLiquidation, Class, TrialRecord}`、`trial::{trial, At}`
- Produces:
  - `struct Facts { asset_supported: bool, is_vai: bool, forced: bool, repay_usd: Option<f64>, eligible_at_prev: Option<bool>, deadline_ms: u64, trials: Vec<TrialRecord /*state_block < N*/>, miss_reason: Option<String> }`
  - `classify(facts: &Facts) -> (Class, String /*理由*/)`
  - `deadline_ms(block_time_ms: u64, rtt_ms: &[f64]) -> u64` — 候補の往復時間の最小値の半分を引く
  - `resolve_pending(archive, public, store, contracts) -> Result<usize>`

規則は設計書の表の順。`eligible_at_prev` と `repay_usd` が `None` なら `Pending`。使う試行は `finished_ms <= deadline_ms` の最後の 1 件。勝者と資産の組が同じかは別の列に残す。参考値として、締め切りを受信時刻にした分類も保存する。勝者のガス価格で計算し直した差引利益も保存する。

見逃し・遅れた・ブロック内は、NodeReal で後追いの試算をする(見逃し・遅れたは `At::Block(N−1)`、ブロック内は `At::MidBlock { block: N, tx_index }`)。稼働中の値とは別の列に入れる。

- [ ] **Step 1: テスト**

```rust
#[test]
fn order_of_rules() {
    // 対象外は他のすべてに優先する(VAI、借りられない資産、返済 $499.99、強制清算)
    // $500.00 は対象内
    // eligible_at_prev = Some(false) → MidBlock(黒字の試行があっても)
    // 試行なし → Missed
    // 全試行が締め切り後 → Late(赤字でも Late)
    // 締め切り前の最後の試行が赤字 → Unprofitable(その前が黒字でも)
    // 締め切り前の最後の試行が黒字 → InTime
}
#[test] fn deadline_subtracts_half_of_best_rtt() { assert_eq!(deadline_ms(10_000, &[20.0, 10.0]), 9_995); }
#[tokio::test]
async fn archive_failure_leaves_pending() { assert_eq!(class, Class::Pending); }
#[tokio::test]
async fn pending_is_resolved_on_next_run_without_duplicates() {}
#[test] fn removed_log_is_ignored() {}
```

- [ ] **Step 2〜3:** 失敗確認 → 実装。清算は `logs` の購読で受け、再起動時は `cursor` から `getLogs`(公開 RPC で足りない古い範囲は NodeReal)で埋める。停止中の清算は「見逃し(停止中)」。強制清算は `isForcedLiquidationEnabled(vToken)` と `isForcedLiquidationEnabledForUser` を N−1 で読む。照合は本体のループを止めない別タスクで行う。NodeReal の呼び出しは 1 日 2 万回を上限にし、超えた分は `Pending` のまま翌日に回す。
- [ ] **Step 4:** `cargo test` が通る。
- [ ] **Step 5:** コミット `feat: 実際の清算との突き合わせと分類を追加`

### Task 9: 集計と MCP

**Files:**
- Create: `bot/src/{stats,mcp}.rs`
- Modify: `bot/src/main.rs`

**Interfaces:**
- Consumes: `Store::open_readonly`
- Produces:
  - `stats::health(&Store, now_ms) -> Health`(稼働中か、最終ブロック、欠落区間と割合、当日の RPC 回数)
  - `stats::daily(&Store, from, to) -> Vec<DailyRow>`(日 × プロトコル: 機会数、清算されなかった機会数、分類ごとの件数、想定利益、清算イベント数・借り手数・取引数)
  - `stats::recent(&Store, limit) -> Vec<OpportunityRow>`
  - `stats::misses(&Store, from, to) -> MissSummary`(理由別の件数、後追いの想定利益、遅延の中央値と 95%)
  - `mcp::bind_addr(port: u16) -> SocketAddr`(アドレスは常に `127.0.0.1`)、`mcp::serve(store_path, port) -> Result<()>`(パスは `/mcp`)
  - MCP ツール: `get_bot_health`, `get_daily_summary`, `list_recent_opportunities`, `get_miss_summary`

日付は JST。

- [ ] **Step 1: テスト**

```rust
#[test] fn gap_ratio_counts_downtime() { /* 1 時間中 6 分の欠落 → 0.1 */ }
#[test] fn live_and_after_the_fact_profit_are_separate() {}
#[test] fn empty_db_returns_zeros_not_errors() {}
#[test] fn mcp_binds_loopback_only() { assert_eq!(bind_addr(8787).to_string(), "127.0.0.1:8787"); }
#[tokio::test]
async fn mcp_lists_exactly_four_tools_and_cannot_write() {}
#[tokio::test]
async fn mcp_rejects_foreign_host_or_origin() { /* Host や Origin が localhost 以外なら 403(DNS リバインディング対策) */ }
```

- [ ] **Step 2〜4:** 失敗確認 → 実装(`rmcp` の Streamable HTTP)→ `cargo test` が通る。
- [ ] **Step 5:** `bot mcp` を起動し、`curl` で `http://127.0.0.1:8787/mcp` に `initialize` と `tools/list` を送って 4 ツールが返ることを確認する。`ss -ltn` で待ち受けが `127.0.0.1:8787` だけであることを確かめる。
- [ ] **Step 6:** コミット `feat: 集計と読み取り専用 MCP を追加`

### Task 10: 常駐と手順書

**Files:**
- Create: `deploy/onchain-bot.service`, `deploy/onchain-mcp.service`
- Modify: `README.md`

- [ ] **Step 1:** ユーザーサービスを書く。`WorkingDirectory` はリポジトリ、`ExecStart=%h/Projects/onchain-executor/bot/target/release/bot run`、`EnvironmentFile=%h/Projects/onchain-executor/.env`、`Restart=always`、`RestartSec=5`、`UMask=0077`。`onchain-mcp.service` は `ExecStart=… bot mcp` で同じ設定(`EnvironmentFile` は付けない。MCP は RPC のキーを必要としない)。
- [ ] **Step 2:** `systemctl --user enable --now onchain-bot onchain-mcp` で起動する。ログアウト後も動くように `loginctl enable-linger` が必要。権限が足りなければ、利用者に実行してもらうコマンドを報告する。
- [ ] **Step 3:** `systemctl --user restart onchain-bot` のあと、`get_bot_health` で稼働中になり、欠落区間が 1 件記録されることを確認する。
- [ ] **Step 4:** README に、準備(`forge build`、`doctor`、`backfill`)、常駐、手元の端末から MCP を使う手順(`ssh -N -L 8787:127.0.0.1:8787 <host>` のあと `claude mcp add --transport http onchain http://127.0.0.1:8787/mcp`)、状態の表を書く。ホスト名や IP は書かない。
- [ ] **Step 5:** `cargo test`、`cargo clippy --all-targets -- -D warnings`、`forge test --match-path 'verification/test/unit/*'` がすべて通ることを確認する。
- [ ] **Step 6:** コミット `docs: ボットの常駐設定と実行手順を追加`
