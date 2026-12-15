# 清算に近い口座と発火見込み Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans. Steps use checkbox (`- [ ]`) syntax.

**Goal:** 清算に近い口座の一覧と発火見込みを、管理画面と MCP で読めるようにする。
**Architecture:** 監視プロセスが 5 秒おきに HF の一覧を SQLite へ書き、読み取り側は集計して返す。
**Tech Stack:** Rust, rusqlite, rmcp, axum, 素の JS。
**Spec:** docs/superpowers/specs/2026-12-16-near-liquidation-design.md

## Global Constraints
- 稼働中のサービスは再起動しない。`cargo build --release` と `forge build` を実行しない(テストは debug のみ、`nice -n 19 cargo test -j 1`)。
- `.env` を読まない。管理画面と MCP は読み取り専用。
- 一覧: HF < 1.10、借入 500 ドル以上、30 秒で「更新が止まっています」。下落率 `max(0, 1 - 1/HF)`。
- 見込み: 直近 7 日、`downtime`・`restart` を除く日数、確率は出さない。

## Review Focus
- 古い監視プロセスの DB(表が無い): エラーにせず「まだありません」。
- トークンの symbol に HTML が入る: 画面に出る前に英数字と `.-_+` のみ 20 文字へ絞る。
- 監視プロセスが止まる/ヘッドが来ない: 一覧を新しく見せない。
- 記録が 1 時間未満: 1 日平均を出さない。
- 読み取りに失敗し続ける口座: 古い `checked_ms` のまま表示し、新しく見せない。

### Task 1: 保存と集計
**Files:** Modify `bot/src/store.rs`, `bot/src/stats.rs`; Create `bot/src/stats/near.rs`, `bot/src/stats/near_tests.rs`
**Produces:**
- `store::NearRow { protocol: Protocol, borrower: Address, health: f64, debt_usd: f64, assets: Vec<Address>, checked_ms: u64 }`
- `Store::replace_near(&self, rows: &[NearRow], updated_ms: u64, warming: bool) -> Result<()>`
- `Store::save_symbol(&self, Protocol, Address, &str) -> Result<()>`(保存時に絞る)、`Store::has_symbol(&self, Protocol, Address) -> Result<bool>`
- `stats::near(store, now_ms, limit: u32) -> Result<NearList { available, stale, warming, updated_ms, total, accounts }>`
- `stats::outlook(store, now_ms) -> Result<Outlook { observed_days, protocols: Vec<{ protocol, eligible, liquidated, profitable: { count, per_day: Option<f64> } }> }>`
- [ ] テスト: HF 順と limit と total / drop_percent(1.25 → 20.0、0.9 → 0) / 30000ms は新しく 30001ms は stale / 表なしで available=false / symbol `<img src=x>` → `imgsrcx` / outlook の重複除去・OutOfScope と Pending 除外・欠落日数の除外・1 時間未満は per_day=None
- [ ] 失敗を確認 → 実装 → `cargo test near` が通る → コミット

### Task 2: 監視プロセスが書く
**Files:** Modify `bot/src/watch.rs`, `bot/src/abi.rs`(`TokenMetadata::symbol`)
**Produces:** `Schedule::observe(&mut self, key, &Screen, at)`、`Schedule::near_rows(&self) -> Vec<NearRow>`
- [ ] テスト: Near の口座だけが最新の HF で出る / Far に移ると消える / 非有限の HF は出ない
- [ ] `record` と `judge_block` で observe、`persist_usage` で保存し未取得の symbol を 1 回 10 件まで取得。失敗はログに残して監視を続ける
- [ ] 全テストが通る → コミット

### Task 3: MCP と管理画面
**Files:** Modify `bot/src/mcp.rs`, `bot/src/stats/overview.rs`, `bot/src/dashboard.html`, `README.md`
**Produces:** MCP `list_near_liquidations`(limit 既定 20、最大 1000)、`get_liquidation_outlook`; `Overview.near`(上位 20、借り手は省略表示)、`Overview.outlook`
- [ ] テスト: tools/list に 2 件 / overview の借り手が省略表示で全アドレスを含まない
- [ ] 実装、README 追記、clippy と全テスト → コミット
