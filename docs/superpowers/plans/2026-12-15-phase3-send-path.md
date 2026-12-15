# Phase 3: Send Path and Safety Gate Implementation Plan

> **For agentic workers:** implement task by task, test first. Do not commit, push, or use the network; the controller does that.

**Goal:** a send path behind one safety gate, usable as `shadow` in the running bot and as `fork` in an end-to-end test. Nothing can reach mainnet.

**Architecture:** a new `bot/src/send.rs` (+ `send/` submodules) owns the gate, the `sends` table access, signing and receipt tracking. `watch/trials.rs` hands the best profitable trial to it. The gate is a pure function; `Sender::submit` is the only code that calls `eth_sendRawTransaction`.

**Tech Stack:** Rust, alloy 2.8 (add `consensus`, `eips`, `signer-local` features as needed), rusqlite, anvil.

**Spec:** docs/superpowers/specs/2026-12-15-phase3-send-path-design.md (read it first; it is authoritative).

## Global Constraints

- No mainnet send mode exists. `bot run` accepts `off` (default) and `shadow` only. `fork` is test-only, accepts only loopback URLs, and checks `web3_clientVersion` starts with `anvil`.
- No key file loading in this phase. `off`/`shadow` never touch a key. Keys and RPC URLs never appear in logs, DB, errors or MCP.
- `contracts/` and `verification/` unchanged. MCP stays read-only.
- A production measurement is running on this machine: run cargo/forge only as `nice -n 19 ... -j 1`. Never touch `/home/ubuntu/Projects/onchain-executor/{state,bot/target}` or the services.
- Never read or print `.env`.
- Gate limits (settings in `.env`, defaults): `SEND_MODE=off`, `SEND_MIN_GROSS_USD=25`, `SEND_MAX_GAS_PERCENT=10`, `SEND_DAILY_LOSS_USD=5`, `SEND_MAX_FAILURES=3`; fixed: block lag >= 2 skips, borrower cooldown 60 s, receipt timeout 30 s, one in-flight send, gas limit = gas_used × 1.2, replacement gas price >= 1.1 × released send's.

## Review Focus

- Missing or NaN price / gross / gas values must skip, not send.
- A crash between persisting a send and broadcasting it must leave a row that blocks further sends until resolved.
- A DB read error inside the gate must skip, not default to zero loss / zero failures.
- A shadow run must not fill the DB with one skip row per block for the same borrower and reason.
- An unrecognised `SEND_MODE` (including `fork` or `live`) must stop startup, not fall back silently.

### Task 1: Gate and records

**Files:** create `bot/src/send.rs`, `bot/src/send/gate.rs`, `bot/src/send/records.rs`, tests beside them; modify `bot/src/store.rs` (schema), `bot/src/lib.rs`.

**Produces:**
- `enum SendMode { Off, Shadow, Fork }`; `struct Limits { min_gross_usd, max_gas_ratio, daily_loss_usd: f64, max_failures: u32, max_block_lag, cooldown_ms, receipt_timeout_ms: u64 }` with `Default` = the values above.
- `struct Candidate { protocol: Protocol, borrower: Address, state_block: u64, debt, collateral: Address, repay: U256, path: Bytes, profit: U256, gross_usd: f64, gas_usd: f64, gas_used: u64, gas_price: u128 }`
- `fn gate(limits: &Limits, candidate: &Candidate, ctx: &Context) -> Result<(), Skip>` — `Context` carries head block, stop-file present, in-flight flag, today's failed gas USD, consecutive failures, last send to borrower, now. `Skip` is an enum with a stable `as_str()` per spec row plus `Unavailable`.
- Table `sends` (id, mode, created_ms, block, protocol, borrower, debt, collateral, repay, gross_usd, gas_usd, nonce, gas_price, tx_hash, status, reason, gas_used, failed_gas_usd, profit, latency_ms) and a reset marker. Status: `Shadow | Skipped | Pending | Success | Reverted | Unknown | Released`. Consecutive failures and daily loss (UTC) are derived from rows after the last reset marker (loss is not cleared by reset).

**Tests:** one per gate row with boundary values ($24.99/$25, 10%/10.01%, loss + gas×1.2 vs $5, 2/3 failures, lag 1/2, 59.999/60 s, stop file); counts restored after reopening the DB; success breaks a failure streak; reset clears the streak but not daily loss; repeated identical skips within 60 s store one row.

### Task 2: Sender

**Files:** create `bot/src/send/sender.rs` + tests; modify `bot/src/main.rs` (commands), `bot/Cargo.toml`.

**Consumes:** Task 1.

**Produces:**
- `Sender::shadow(db: &Path, stop_file, limits) -> Result<Sender>`; `Sender::fork(url, key: PrivateKeySigner, venus: Address, aave: Address, db, stop_file, limits) -> Result<Sender>`.
- `Sender::submit(&self, candidate: Candidate, head_block: u64) -> Result<Submitted>` (`Skipped(Skip) | Shadow | Sent { id, tx_hash }`), `Sender::settle(&self, id) -> Result<Status>`, `Sender::recover(&self)`.
- Calldata as in `trial.rs` but `minProfit = profit × gas_usd / gross_usd` (rounded up). Legacy tx, chain id from the node. Insert `Pending` row with nonce and tx hash before broadcasting.
- `settle`: receipt success → `Success` with profit from `LiquidationExecuted`; status 0 → `Reverted` with `failed_gas_usd`; timeout → `Unknown`, still in flight. `recover` re-checks `Pending`/`Unknown` rows; if the chain nonce passed the row's nonce with no receipt, mark `Released`.
- CLI `bot send-reset` (failure streak) and `bot send-release` (prints the chain nonce is to be checked against, then marks the stuck row `Released`; requires `--confirm`). The nonce is read from the public RPC (read only).
- Warn in the log when the signer balance exceeds $200.

**Tests:** non-loopback and non-anvil refused; key and URL absent from logs/DB/errors; `Pending` persisted even when broadcast fails; timeout keeps blocking; recover resolves each case; replacement gas price >= 1.1×. Use a fake RPC, as existing tests do.

### Task 3: Wiring into the bot

**Files:** modify `bot/src/config.rs`, `bot/src/store.rs` (`TrialRecord.path: Bytes`, not persisted), `bot/src/trial.rs`, `bot/src/watch.rs`, `bot/src/watch/trials.rs`, `bot/src/mcp.rs`, `bot/src/stats.rs`, `.env.example`.

**Consumes:** `Sender::shadow`, `Sender::submit`.

- `Config.send: (SendMode, Limits)`; unknown values and `fork` are startup errors.
- In `shadow`, when a trial job's best record has `net_usd > 0`, call `submit` right after the trial returns, before the trial rows are stored. A sender error is logged and never stops watching. `off` constructs no sender.
- MCP: `get_bot_health` gains `send` (mode, stop file, consecutive failures, today's failed gas, in-flight); new tool `list_recent_sends` with skip counts by reason.

**Tests:** config parsing; `off` writes no `sends` rows; shadow records one `Shadow` row for a profitable fake trial; MCP lists five tools and stays read-only.

### Task 4: Fork end-to-end and documents

**Files:** create `bot/tests/fork_send.rs` (`#[ignore]`), `docs/live-checklist.md`; modify `README.md` (Japanese).

**Consumes:** everything above; `verification/cases`, `verification/reports` (same selection helpers as `bot/tests/replay.rs`).

- For one Venus and one Aave case with positive B-1 net and gross >= $25: start `anvil --fork-url $BSC_ARCHIVE_RPC_URL --fork-block-number B-1` with its output discarded (the URL must not be printed), deploy the contract from `out/` with the test signer as owner and a fresh receiver, judge (`load_accounts`, health < 1), `trial`, `submit`, `settle`.
- Assert: status `Success`, receiver's debt-token balance rose by the recorded profit. Then submit the same candidate again with cooldown 0: `Reverted`, `failed_gas_usd > 0`, streak 1.
- Test signer: a constant test-only key; fund its gas with `anvil_setBalance` (gas only; never edit other balances or prices).
- `docs/live-checklist.md` (Japanese): mainnet send mode, deploy, key file (separate from `.env`, mode <= 600), funding, stuck-nonce replacement, what to check in `shadow` first.

**Run:** `nice -n 19 cargo test -j 1 --manifest-path bot/Cargo.toml -- --test-threads=1`; clippy `-D warnings`. The controller runs the ignored fork test.
