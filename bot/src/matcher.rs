use crate::{
    abi::{
        AAVE_POOL, AaveOracle, AavePool, COMPTROLLER, Contracts, TokenMetadata, VenusComptroller,
        WBNB,
    },
    borrowers,
    config::{PUBLIC_RPC_URLS, WS_URL},
    log::Logger,
    rpc::{Head, Rpc, RpcError, subscribe_observed},
    store::{ActualLiquidation, Class, Protocol, Store, TrialRecord},
    trial::{At, State, TrialCache, VAI, best, trial},
};
use alloy::{
    primitives::{Address, B256, U256},
    rpc::types::Log,
    sol,
    sol_types::SolEvent,
};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, watch},
    time,
};

sol! {
    event LiquidateBorrow(address liquidator, address borrower, uint256 repayAmount, address vTokenCollateral, uint256 seizeTokens);
    event LiquidateVAI(address liquidator, address borrower, uint256 repayAmount, address vTokenCollateral, uint256 seizeTokens);
    event LiquidationCall(address indexed collateralAsset, address indexed debtAsset, address indexed user,
        uint256 debtToCover, uint256 liquidatedCollateralAmount, address liquidator, bool receiveAToken);
    function isForcedLiquidationEnabled(address vToken) returns (bool);
    function isForcedLiquidationEnabledForUser(address borrower, address vToken) returns (bool);
    function getConfiguration(address asset) returns (uint256 data);
}

pub struct Facts {
    pub asset_supported: bool,
    pub is_vai: bool,
    pub forced: bool,
    pub repay_usd: Option<f64>,
    pub eligible_at_prev: Option<bool>,
    pub deadline_ms: u64,
    pub trials: Vec<TrialRecord>,
    pub miss_reason: Option<String>,
}

pub fn deadline_ms(block_time_ms: u64, rtt_ms: &[f64]) -> u64 {
    let half = rtt_ms
        .iter()
        .copied()
        .filter(|ms| ms.is_finite() && *ms > 0.0)
        .reduce(f64::min)
        .unwrap_or(500.0)
        / 2.0;
    block_time_ms.saturating_sub(half.ceil() as u64)
}

fn selected_trial(records: &[TrialRecord], deadline: u64) -> Option<&TrialRecord> {
    let mut batches = HashMap::<u64, (u64, &TrialRecord)>::new();
    let net = |record: &TrialRecord| {
        record
            .net_usd
            .filter(|net| net.is_finite() && record.error.is_none())
            .unwrap_or(f64::NEG_INFINITY)
    };
    for record in records {
        let (finish, selected) = batches
            .entry(record.state_block)
            .or_insert((record.finished_ms, record));
        *finish = (*finish).max(record.finished_ms);
        if net(record) > net(selected) {
            *selected = record;
        }
    }
    batches
        .into_iter()
        .filter(|(_, (finish, _))| *finish <= deadline)
        .max_by_key(|(block, _)| *block)
        .map(|(_, (_, record))| record)
}

pub fn classify(facts: &Facts) -> (Class, String) {
    let rule = if !facts.asset_supported {
        (Class::OutOfScope, "unsupported debt asset")
    } else if facts
        .repay_usd
        .is_some_and(|repay| repay < crate::config::floors().debt)
    {
        return (
            Class::OutOfScope,
            format!("repay below ${}", crate::config::floors().debt),
        );
    } else if facts.forced {
        (Class::OutOfScope, "forced liquidation without shortfall")
    } else if facts.repay_usd.is_none() || facts.eligible_at_prev.is_none() {
        (Class::Pending, "missing archive facts")
    } else if facts.eligible_at_prev == Some(false) {
        (Class::MidBlock, "not eligible at previous block")
    } else if facts.trials.is_empty() || facts.miss_reason.as_deref() == Some("downtime") {
        (
            Class::Missed,
            facts.miss_reason.as_deref().unwrap_or("no completed trial"),
        )
    } else if let Some(record) = selected_trial(&facts.trials, facts.deadline_ms) {
        if record.error.is_none()
            && record
                .net_usd
                .is_some_and(|net| net.is_finite() && net > 0.0)
        {
            (Class::InTime, "profitable trial")
        } else {
            (
                Class::Unprofitable,
                record.error.as_deref().unwrap_or("trial not profitable"),
            )
        }
    } else {
        (Class::Late, "no batch completed by deadline")
    };
    (rule.0, rule.1.to_owned())
}

fn decode_liquidation(log: &Log) -> Option<ActualLiquidation> {
    if log.removed {
        return None;
    }
    let (protocol, borrower, liquidator, debt, collateral, repay) = match *log.topic0()? {
        LiquidateBorrow::SIGNATURE_HASH => {
            let event = log
                .log_decode_validate::<LiquidateBorrow>()
                .ok()?
                .inner
                .data;
            (
                Protocol::Venus,
                event.borrower,
                event.liquidator,
                log.address(),
                event.vTokenCollateral,
                event.repayAmount,
            )
        }
        LiquidateVAI::SIGNATURE_HASH => {
            let event = log.log_decode_validate::<LiquidateVAI>().ok()?.inner.data;
            (
                Protocol::Venus,
                event.borrower,
                event.liquidator,
                VAI,
                event.vTokenCollateral,
                event.repayAmount,
            )
        }
        LiquidationCall::SIGNATURE_HASH if log.address() == AAVE_POOL => {
            let event = log
                .log_decode_validate::<LiquidationCall>()
                .ok()?
                .inner
                .data;
            (
                Protocol::Aave,
                event.user,
                event.liquidator,
                event.debtAsset,
                event.collateralAsset,
                event.debtToCover,
            )
        }
        _ => return None,
    };
    Some(ActualLiquidation {
        protocol,
        borrower,
        liquidator,
        debt,
        collateral,
        repay,
        tx_hash: log.transaction_hash?,
        log_index: log.log_index?,
        block: log.block_number?,
        tx_index: log.transaction_index?,
        block_time_ms: 0,
        received_ms: 0,
        gas_price: 0,
    })
}

async fn read_facts(archive: &Rpc, store: &mut Store, actual: &ActualLiquidation) -> Result<Facts> {
    let mut facts = Facts {
        asset_supported: true,
        is_vai: actual.debt == VAI,
        forced: false,
        repay_usd: None,
        eligible_at_prev: None,
        deadline_ms: deadline_ms(
            actual.block_time_ms,
            &store.latest_rtts(actual.block_time_ms)?,
        ),
        trials: Vec::new(),
        miss_reason: None,
    };
    let at = At::Block(
        actual
            .block
            .checked_sub(1)
            .context("liquidation at genesis")?,
    );
    let state = State { rpc: archive, at };
    let asset = state.underlying(actual.protocol, actual.debt).await?;
    let config = state
        .read(AAVE_POOL, getConfigurationCall { asset })
        .await?;
    // Aave V3 reserve flags: active, paused and flash loans enabled.
    facts.asset_supported = config.bit(56) && !config.bit(60) && config.bit(63);
    if !facts.asset_supported {
        return Ok(facts);
    }
    let (raw_price, decimals, scale) = match actual.protocol {
        // The Venus oracle has no VAI market; the protocol treats VAI as $1.
        Protocol::Venus if facts.is_vai => (U256::from(10u64.pow(18)), 0, 1e36),
        Protocol::Venus => {
            let oracle = state
                .read(COMPTROLLER, VenusComptroller::oracleCall {})
                .await?;
            let price = state
                .read(
                    oracle,
                    crate::abi::VenusOracle::getUnderlyingPriceCall {
                        vToken: actual.debt,
                    },
                )
                .await?;
            (price, 0, 1e36)
        }
        Protocol::Aave => {
            let oracle = state.oracle().await?;
            let price = state
                .read(oracle, AaveOracle::getAssetPriceCall { asset })
                .await?;
            let decimals = state.read(asset, TokenMetadata::decimalsCall {}).await?;
            (price, decimals, 1e8)
        }
    };
    ensure!(!raw_price.is_zero(), "missing repay asset price");
    facts.repay_usd =
        Some(f64::from(actual.repay) * f64::from(raw_price) / scale / 10_f64.powi(decimals.into()));
    if facts
        .repay_usd
        .is_some_and(|repay| repay < crate::config::floors().debt)
    {
        return Ok(facts);
    }
    facts.eligible_at_prev = Some(match actual.protocol {
        Protocol::Venus => {
            let data = state
                .read(
                    COMPTROLLER,
                    VenusComptroller::getAccountLiquidityCall {
                        borrower: actual.borrower,
                    },
                )
                .await?;
            ensure!(data.error.is_zero(), "Venus liquidity error");
            let eligible = !data.shortfall.is_zero();
            // Forced liquidation is a per-market setting; VAI has no market.
            if !eligible && !facts.is_vai {
                let (market, user) = tokio::try_join!(
                    state.read(
                        COMPTROLLER,
                        isForcedLiquidationEnabledCall {
                            vToken: actual.debt
                        }
                    ),
                    state.read(
                        COMPTROLLER,
                        isForcedLiquidationEnabledForUserCall {
                            borrower: actual.borrower,
                            vToken: actual.debt
                        }
                    ),
                )?;
                facts.forced = market || user;
            }
            eligible
        }
        Protocol::Aave => {
            let data = state
                .read(
                    AAVE_POOL,
                    AavePool::getUserAccountDataCall {
                        user: actual.borrower,
                    },
                )
                .await?;
            data.healthFactor < U256::from(10u64.pow(18))
        }
    });
    facts.trials = store.opportunity_trials(actual.protocol, actual.borrower, actual.block)?;
    // VAI trials run in their own job: they say nothing about the other debts.
    facts
        .trials
        .retain(|trial| (trial.debt == VAI) == facts.is_vai);
    facts.miss_reason = store.miss_reason(actual)?;
    Ok(facts)
}

async fn reprice(
    archive: &Rpc,
    record: Option<&TrialRecord>,
    gas_price: u128,
    at: impl FnOnce(&TrialRecord) -> At,
) -> Result<Option<f64>> {
    let Some((record, gross)) =
        record.and_then(|record| record.profit_usd.map(|gross| (record, gross)))
    else {
        return Ok(None);
    };
    let state = State {
        rpc: archive,
        at: at(record),
    };
    let oracle = state.oracle().await?;
    let bnb_price = state
        .read(oracle, AaveOracle::getAssetPriceCall { asset: WBNB })
        .await?;
    ensure!(!bnb_price.is_zero(), "missing BNB price");
    Ok(Some(
        gross - record.gas_used as f64 * gas_price as f64 / 1e18 * (f64::from(bnb_price) / 1e8),
    ))
}

async fn resolve_actual(
    archive: &Rpc,
    store: &mut Store,
    actual: &ActualLiquidation,
) -> Result<bool> {
    let denials = archive.matcher_budget_denials();
    let mut facts = read_facts(archive, store, actual).await?;
    let (class, reason) = classify(&facts);
    if class == Class::Pending {
        return Ok(false);
    }
    let deadline = facts.deadline_ms;
    let selected = matches!(class, Class::InTime | Class::Unprofitable)
        .then(|| selected_trial(&facts.trials, deadline))
        .flatten();
    let same_pair =
        selected.map(|record| record.debt == actual.debt && record.collateral == actual.collateral);
    let live_net = selected.and_then(|record| record.net_usd);
    let winner_net = reprice(archive, selected, actual.gas_price, |record| {
        At::Block(record.state_block)
    })
    .await?;
    let selected_block = selected.map(|record| record.state_block);
    let received_class = receipt_deadline(actual).map(|receipt| {
        facts.deadline_ms = receipt;
        classify(&facts).0
    });
    let key = (actual.tx_hash, actual.log_index);
    ensure!(
        archive.matcher_budget_denials() == denials,
        RpcError::ArchiveBudget
    );
    store.set_live_estimate(key, received_class, same_pair, live_net, winner_net)?;
    store.set_class(key, class, &reason, json!({
        "asset_supported": facts.asset_supported, "is_vai": facts.is_vai, "forced": facts.forced,
        "repay_usd": facts.repay_usd, "eligible_at_prev": facts.eligible_at_prev,
        "deadline_ms": deadline, "selected_state_block": selected_block,
    }))?;
    Ok(true)
}

fn receipt_deadline(actual: &ActualLiquidation) -> Option<u64> {
    (actual.received_ms != 0).then_some(actual.received_ms)
}

async fn resolve_estimate(
    archive: &Rpc,
    store: &mut Store,
    contracts: &Contracts,
    actual: &ActualLiquidation,
    class: Class,
) -> Result<()> {
    let denials = archive.matcher_budget_denials();
    let key = (actual.tx_hash, actual.log_index);
    let at = if class == Class::MidBlock {
        At::MidBlock {
            block: actual.block,
            tx_index: actual.tx_index,
        }
    } else {
        At::Block(actual.block - 1)
    };
    let account =
        borrowers::load_accounts_at(archive, actual.protocol, &[actual.borrower], at, None)
            .await
            .pop()
            .context("missing replay account")?
            .map_err(|(_, error)| anyhow::anyhow!(error))?;
    let records = trial(
        archive,
        contracts,
        &account,
        at,
        None,
        receipt_deadline(actual).unwrap_or(actual.block_time_ms),
        &mut if actual.debt == VAI {
            TrialCache::vai()
        } else {
            TrialCache::default()
        },
    )
    .await;
    let estimate = best(&records);
    let errors = records
        .iter()
        .filter_map(|record| record.error.as_deref())
        .collect::<Vec<_>>();
    if let Some(error) = errors.iter().find(|error| {
        [
            "RPC transport failure",
            "RPC endpoint is lagging",
            "RPC rate limit exceeded",
        ]
        .iter()
        .any(|message| error.contains(message))
    }) {
        anyhow::bail!("archive replay temporarily unavailable: {error}");
    }
    ensure!(
        archive.matcher_budget_denials() == denials,
        RpcError::ArchiveBudget
    );
    let replay_winner_net = reprice(archive, estimate, actual.gas_price, |_| at).await?;
    store.set_estimate(key, estimate.and_then(|record| record.net_usd), json!({
            "state_block": at.block(), "tx_index": (class == Class::MidBlock).then_some(actual.tx_index),
            "winner_net_usd": replay_winner_net, "errors": errors,
        }))?;
    Ok(())
}

const UTC_DAY_MS: u64 = 86_400_000;

fn retry_delay_ms(prior_failures: u32) -> u64 {
    const DELAYS_SECS: [u64; 7] = [5, 60, 900, 3_600, 10_800, 21_600, 43_200];
    // A failure after the last scheduled retry is terminal.
    DELAYS_SECS
        .get(prior_failures as usize)
        .copied()
        .unwrap_or(0)
        * 1_000
}

fn archive_resume(store: &Store, now: u64) -> Result<Option<u64>> {
    store.archive_resume_ms(&crate::log::utc_day(now / UTC_DAY_MS))
}

#[derive(Default)]
struct LogRetry {
    next_ms: u64,
    failures: u32,
}

impl LogRetry {
    fn ready(&self, now: u64) -> bool {
        now >= self.next_ms
    }

    fn failed(&mut self, now: u64, archive_resume: Option<u64>) {
        let delay = (200 << self.failures.min(9)).min(60_000);
        self.next_ms = archive_resume.unwrap_or(now + delay);
        self.failures = self.failures.saturating_add(1);
    }
}

pub async fn resolve_pending(
    archive: &Rpc,
    _public: &Rpc,
    store: &mut Store,
    contracts: &Contracts,
) -> Result<usize> {
    resolve_ready(archive, store, contracts, &AtomicU64::new(0)).await
}

async fn resolve_ready(
    archive: &Rpc,
    store: &mut Store,
    contracts: &Contracts,
    active: &AtomicU64,
) -> Result<usize> {
    let mut resolved = 0;
    loop {
        let now = now_ms();
        if archive_resume(store, now)?.is_some() {
            break;
        }
        let block = active.load(Ordering::Acquire);
        let Some((actual, class, attempts)) = store.ready_matches(now, block)?.into_iter().next()
        else {
            break;
        };
        let latest_active = active.load(Ordering::Acquire);
        if class == Class::Pending && latest_active != 0 && latest_active < actual.block {
            continue;
        }
        let denials = archive.matcher_budget_denials();
        let result = if class == Class::Pending {
            resolve_actual(archive, store, &actual).await
        } else {
            resolve_estimate(archive, store, contracts, &actual, class)
                .await
                .map(|()| true)
        };
        let now = now_ms();
        if archive.matcher_budget_denials() != denials {
            break;
        }
        if matches!(result, Ok(true)) {
            resolved += usize::from(class == Class::Pending);
        } else {
            let error = result
                .err()
                .map_or_else(|| "missing archive facts".into(), |err| format!("{err:#}"));
            let retry_at = now + retry_delay_ms(attempts);
            store.fail_match((actual.tx_hash, actual.log_index), retry_at, &error)?;
            archive.log_match(
                if class == Class::Pending { "resolve" } else { "estimate" },
                json!({"tx_hash": actual.tx_hash, "log_index": actual.log_index, "attempt": attempts + 1}),
                Some(&error),
            );
        }
    }
    Ok(resolved)
}

pub(crate) const CURSOR: &str = "liquidations";
pub(crate) const OBSERVED: &str = "liquidation_observed_head";
const ARCHIVE_RANGE: u64 = 50_000;
const PUBLIC_RANGE: u64 = 100;
type LogKey = (B256, u64);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn filter() -> Value {
    json!({"topics": [[LiquidateBorrow::SIGNATURE_HASH, LiquidationCall::SIGNATURE_HASH, LiquidateVAI::SIGNATURE_HASH]]})
}

async fn subscribe_logs(public: Rpc, tx: mpsc::Sender<(Log, u64)>) {
    let mut retry = Duration::from_secs(1);
    loop {
        let stream = subscribe_observed(WS_URL, filter(), || public.count_request("eth_subscribe"));
        tokio::pin!(stream);
        while let Some(result) = stream.next().await {
            match result.and_then(|value| serde_json::from_value::<Log>(value).map_err(Into::into))
            {
                Ok(log) => {
                    retry = Duration::from_secs(1);
                    if tx.send((log, now_ms())).await.is_err() {
                        return;
                    }
                }
                Err(error) => {
                    public.log_match("logs_subscription", json!({}), Some(&error.to_string()));
                    break;
                }
            }
        }
        time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(60));
    }
}

async fn logs(rpc: &Rpc, from: u64, through: u64) -> Result<Vec<Log>, RpcError> {
    let mut filter = filter();
    filter["fromBlock"] = json!(format!("{from:#x}"));
    filter["toBlock"] = json!(format!("{through:#x}"));
    let reply = rpc.call("eth_getLogs", json!([filter])).await?;
    serde_json::from_value(reply).map_err(|_| RpcError::Other("invalid liquidation logs".into()))
}

#[derive(Debug)]
struct ArchiveRangeBudget;

impl std::fmt::Display for ArchiveRangeBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("archive budget exhausted for historical liquidation logs")
    }
}

impl std::error::Error for ArchiveRangeBudget {}

async fn collect_range(
    public: &Rpc,
    archive: Option<&Rpc>,
    from: u64,
    through: u64,
) -> Result<(Vec<Log>, u64, bool)> {
    let public_through = through.min(from.saturating_add(PUBLIC_RANGE - 1));
    match logs(public, from, public_through).await {
        Ok(logs) => Ok((logs, public_through, false)),
        Err(RpcError::Lagging) if through.saturating_sub(from) < PUBLIC_RANGE => {
            Err(RpcError::Lagging.into())
        }
        Err(error) => {
            let historical = error == RpcError::HistoryUnavailable;
            let archive = archive.context(error)?;
            let mut end = through.min(from.saturating_add(ARCHIVE_RANGE - 1));
            loop {
                match logs(archive, from, end).await {
                    Ok(logs) => return Ok((logs, end, true)),
                    Err(RpcError::Range) if end > from => end = from + (end - from) / 2,
                    Err(RpcError::ArchiveBudget) if historical => {
                        return Err(ArchiveRangeBudget.into());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }
}

#[derive(Default)]
struct Observations {
    logs: HashMap<LogKey, (Log, u64)>,
    heads: HashMap<u64, Head>,
}

impl Observations {
    fn observe_log(&mut self, log: Log, received: u64, cursor: u64) {
        if let (Some(hash), Some(index), Some(block)) =
            (log.transaction_hash, log.log_index, log.block_number)
        {
            if log.removed {
                self.logs.remove(&(hash, index));
            } else if block > cursor && decode_liquidation(&log).is_some() {
                self.logs.entry((hash, index)).or_insert((log, received));
            }
        }
    }
}

async fn insert_logs(
    rpc: &Rpc,
    store: &mut Store,
    logs: Vec<Log>,
    from: u64,
    through: u64,
    observations: &Observations,
) -> Result<usize> {
    let mut logs = logs;
    let mut keys: HashSet<_> = logs
        .iter()
        .filter_map(|log| Some((log.transaction_hash?, log.log_index?)))
        .collect();
    for (key, (log, _)) in &observations.logs {
        if let Some(block) = log.block_number
            && (from..=through).contains(&block)
            && observations
                .heads
                .get(&block)
                .is_some_and(|head| Some(head.hash) == log.block_hash)
            && keys.insert(*key)
        {
            logs.push(log.clone());
        }
    }
    let mut known_venus = HashMap::<u64, (HashSet<Address>, Option<Address>)>::new();
    let mut headers = HashMap::new();
    let mut receipts = HashMap::new();
    let mut inserted = 0;
    for log in logs {
        let Some(mut actual) = decode_liquidation(&log) else {
            continue;
        };
        ensure!(
            (from..=through).contains(&actual.block),
            "liquidation outside requested range"
        );
        if actual.protocol == Protocol::Venus {
            let state = State {
                rpc,
                at: At::Block(actual.block),
            };
            let (markets, controller) = known_venus.entry(actual.block).or_default();
            if actual.debt == VAI {
                let controller = match *controller {
                    Some(controller) => controller,
                    None => {
                        let address = state
                            .read(COMPTROLLER, VenusComptroller::vaiControllerCall {})
                            .await?;
                        *controller = Some(address);
                        address
                    }
                };
                if log.address() != controller {
                    continue;
                }
            } else {
                if markets.is_empty() {
                    markets.extend(
                        state
                            .read(COMPTROLLER, VenusComptroller::getAllMarketsCall {})
                            .await?,
                    );
                }
                if !markets.contains(&log.address()) {
                    continue;
                }
            }
        }
        let hash = log.block_hash.context("missing liquidation block hash")?;
        let header = match observations
            .heads
            .get(&actual.block)
            .filter(|head| head.hash == hash)
            .or_else(|| headers.get(&hash))
        {
            Some(header) => header,
            None => {
                let header = rpc.call("eth_getBlockByHash", json!([hash, false])).await?;
                headers
                    .entry(hash)
                    .or_insert(Head::parse(&header, now_ms())?)
            }
        };
        ensure!(
            header.number == actual.block && header.hash == hash,
            "liquidation header mismatch"
        );
        actual.block_time_ms = header.block_time_ms;
        let key = (actual.tx_hash, actual.log_index);
        actual.received_ms = observations
            .heads
            .get(&actual.block)
            .filter(|head| head.hash == hash)
            .map(|head| head.received_ms)
            .or_else(|| {
                observations
                    .logs
                    .get(&key)
                    .filter(|(observed, _)| observed.block_hash == log.block_hash)
                    .map(|(_, received)| *received)
            })
            .unwrap_or_default();
        actual.gas_price = match receipts.get(&actual.tx_hash) {
            Some(&price) => price,
            None => {
                let receipt = rpc
                    .call("eth_getTransactionReceipt", json!([actual.tx_hash]))
                    .await?;
                ensure!(
                    receipt["blockHash"] == json!(hash),
                    "liquidation receipt block mismatch"
                );
                let quantity = receipt["effectiveGasPrice"]
                    .as_str()
                    .and_then(|price| price.strip_prefix("0x"))
                    .context("missing effective gas price")?;
                let price = u128::from_str_radix(quantity, 16)?;
                receipts.insert(actual.tx_hash, price);
                price
            }
        };
        inserted += usize::from(store.insert_actual(&actual)?);
    }
    Ok(inserted)
}

pub(crate) async fn ingest(
    db: &Path,
    logger: Logger,
    archive_url: Option<String>,
    mut heads: watch::Receiver<Option<(u64, Head)>>,
) -> Result<()> {
    let public = Rpc::public(PUBLIC_RPC_URLS.map(str::to_owned).to_vec(), logger.clone());
    let archive = archive_url
        .map(|url| {
            Ok::<_, anyhow::Error>(Rpc::matcher_archive(url, logger.clone(), Store::open(db)?))
        })
        .transpose()?;
    let mut store = Store::open(db)?;
    let (tx, mut ws) = mpsc::channel(512);
    let socket = tokio::spawn(subscribe_logs(
        Rpc::public(PUBLIC_RPC_URLS.map(str::to_owned).to_vec(), logger),
        tx,
    ));
    struct Abort(tokio::task::AbortHandle);
    impl Drop for Abort {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _socket = Abort(socket.abort_handle());

    heads.wait_for(|value| value.is_some()).await?;
    let first = heads.borrow_and_update().as_ref().unwrap().1.clone();
    let mut cursor = match store.cursor(CURSOR)? {
        Some(cursor) => {
            let last_observed = store.cursor(OBSERVED)?.unwrap_or(cursor).max(cursor);
            if first.number.saturating_sub(last_observed) > 1 {
                store.record_gap(
                    first.received_ms,
                    first.received_ms,
                    last_observed + 1,
                    first.number - 1,
                    "downtime",
                )?;
            }
            cursor
        }
        None => {
            let cursor = first.number.saturating_sub(1);
            store.set_cursor(CURSOR, cursor)?;
            cursor
        }
    };
    let mut tip = first.number;
    store.set_cursor(OBSERVED, tip)?;
    let mut observed = Observations::default();
    observed.heads.insert(tip, first);
    let mut timer = time::interval(Duration::from_millis(200));
    timer.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let mut retry = LogRetry::default();
    loop {
        tokio::select! {
            Some((log, received)) = ws.recv() => observed.observe_log(log, received, cursor),
            changed = heads.changed() => {
                changed?;
                if let Some((_, head)) = heads.borrow_and_update().as_ref() {
                    tip = tip.max(head.number);
                    store.set_cursor(OBSERVED, tip)?;
                    let oldest = tip.saturating_sub(1024);
                    observed.heads.retain(|&block, _| block >= oldest);
                    observed.logs.retain(|_, (log, _)| log.block_number.is_some_and(|block| block >= oldest));
                    observed.heads.insert(head.number, head.clone());
                }
            }
            _ = timer.tick() => {
                // Give the log stream and the public endpoint time to catch up.
                let through = if observed.heads.get(&tip)
                    .is_some_and(|head| now_ms().saturating_sub(head.received_ms) >= 900)
                {
                    tip
                } else {
                    tip.saturating_sub(2)
                };
                if through <= cursor || !retry.ready(now_ms()) { continue }
                let from = cursor + 1;
                let scan = async {
                    let (logs, end, historical) = collect_range(&public, archive.as_ref(), from, through).await?;
                    let rpc = if historical { archive.as_ref().unwrap() } else { &public };
                    let count = if !historical && through.saturating_sub(from) >= PUBLIC_RANGE
                        && let Some(archive) = &archive
                    {
                        match insert_logs(rpc, &mut store, logs.clone(), from, end, &observed).await {
                            Ok(count) => count,
                            Err(_) => insert_logs(archive, &mut store, logs, from, end, &observed).await?,
                        }
                    } else {
                        insert_logs(rpc, &mut store, logs, from, end, &observed).await?
                    };
                    store.set_cursor(CURSOR, end)?;
                    Ok::<_, anyhow::Error>((end, count))
                }.await;
                match scan {
                    Ok((end, count)) => {
                        retry = LogRetry::default();
                        cursor = end;
                        observed.heads.retain(|&block, _| block > cursor);
                        observed.logs.retain(|_, (log, _)| log.block_number.is_some_and(|block| block > cursor));
                        if count > 0 {
                            public.log_match("liquidations", json!({"from": from, "through": end, "inserted": count}), None);
                        }
                    }
                    Err(error) => {
                        let now = now_ms();
                        let resume = if error.is::<ArchiveRangeBudget>() {
                            archive_resume(&store, now)?
                        } else {
                            None
                        };
                        retry.failed(now, resume);
                        public.log_match("liquidations", json!({"from": from, "retry_ms": retry.next_ms}), Some(&error.to_string()));
                    }
                }
            }
        }
    }
}

pub(crate) async fn resolve_loop(
    db: &Path,
    logger: Logger,
    url: String,
    contracts: &Contracts,
    active: &AtomicU64,
) -> Result<()> {
    let archive = Rpc::matcher_archive(url, logger.clone(), Store::open(db)?);
    let mut store = Store::open(db)?;
    loop {
        match resolve_ready(&archive, &mut store, contracts, active).await {
            Ok(0) => {}
            Ok(count) => archive.log_match("resolved", json!({"count": count}), None),
            Err(error) => archive.log_match("resolve", json!({}), Some(&error.to_string())),
        }
        let now = now_ms();
        let delay = archive_resume(&store, now)?.map_or(5_000, |resume| resume - now);
        time::sleep(Duration::from_millis(delay)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::{Address, B256, U256};
    use serde_json::json;

    fn record(block: u64, finish: u64, net: f64) -> TrialRecord {
        TrialRecord {
            partial_quote: false,
            path: Default::default(),
            protocol: Protocol::Aave,
            borrower: Address::ZERO,
            state_block: block,
            head_received_ms: 0,
            started_ms: 0,
            finished_ms: finish,
            debt: Address::ZERO,
            collateral: Address::ZERO,
            repay: U256::ONE,
            profit: None,
            profit_usd: None,
            gas_used: 0,
            gas_estimated: false,
            gas_price: 0,
            net_usd: Some(net),
            error: None,
        }
    }

    #[test]
    fn order_of_rules() {
        let mut facts = Facts {
            asset_supported: true,
            is_vai: true,
            forced: false,
            repay_usd: Some(19.99),
            eligible_at_prev: Some(false),
            deadline_ms: 10,
            trials: vec![],
            miss_reason: None,
        };
        facts.is_vai = false;
        assert_eq!(classify(&facts).0, Class::OutOfScope);
        facts.repay_usd = Some(20.0);
        facts.asset_supported = false;
        assert_eq!(classify(&facts).0, Class::OutOfScope);
        facts.asset_supported = true;
        facts.forced = true;
        assert_eq!(classify(&facts).0, Class::OutOfScope);
        facts.forced = false;
        facts.trials.push(record(1, 9, 1.0));
        assert_eq!(classify(&facts).0, Class::MidBlock);
        facts.eligible_at_prev = None;
        assert_eq!(classify(&facts).0, Class::Pending);
        facts.eligible_at_prev = Some(true);
        facts.repay_usd = None;
        assert_eq!(classify(&facts).0, Class::Pending);
        facts.repay_usd = Some(20.0);
        facts.trials.clear();
        assert_eq!(classify(&facts).0, Class::Missed);
        facts.trials.push(record(2, 11, -1.0));
        assert_eq!(classify(&facts).0, Class::Late);
        facts.trials.push(record(1, 9, 1.0));
        assert_eq!(classify(&facts).0, Class::InTime);
        facts.trials.push(record(2, 10, -1.0));
        assert_eq!(classify(&facts).0, Class::InTime);
        facts.trials[0].finished_ms = 10;
        assert_eq!(classify(&facts).0, Class::Unprofitable);
        facts.trials.push(record(2, 8, 2.0));
        assert_eq!(classify(&facts).0, Class::InTime);
    }

    #[test]
    fn deadline_subtracts_half_of_best_rtt() {
        assert_eq!(deadline_ms(10_000, &[20.0, 10.0]), 9_995);
    }

    pub(super) fn pending_fixture() -> (Store, ActualLiquidation, Contracts, Logger) {
        let store = Store::open(":memory:").unwrap();
        let actual = ActualLiquidation {
            protocol: Protocol::Venus,
            tx_hash: B256::ZERO,
            log_index: 0,
            block: 42,
            tx_index: 1,
            block_time_ms: 50,
            received_ms: 55,
            borrower: Address::ZERO,
            liquidator: Address::ZERO,
            debt: VAI,
            collateral: Address::ZERO,
            repay: U256::ONE,
            gas_price: 0,
        };
        let contracts = Contracts {
            venus_code: Default::default(),
            aave_code: Default::default(),
            vai_code: Default::default(),
        };
        let logger = Logger::new(&std::env::temp_dir().join("task8-matcher"), vec![]);
        (store, actual, contracts, logger)
    }

    #[tokio::test]
    async fn closed_opportunity_is_missed_even_if_its_trial_was_profitable() {
        use alloy::sol_types::{SolCall, SolValue};

        let (mut store, mut actual, contracts, logger) = pending_fixture();
        actual.protocol = Protocol::Aave;
        actual.debt = Address::with_last_byte(2);
        actual.repay = U256::from(700);
        actual.block_time_ms = 10_000;
        actual.received_ms = 10_005;
        let old = record(30, 2_000, 10.0);
        store.open_or_extend_opportunity(&old).unwrap();
        store.insert_trial(&old).unwrap();
        store
            .close_opportunity(old.protocol, old.borrower, 31)
            .unwrap();
        store
            .record_eligible(old.protocol, old.borrower, 41, 9_950)
            .unwrap();
        store.insert_actual(&actual).unwrap();

        let rpc = Rpc::fake(logger, |request| {
            let data = request["params"][0]["data"].as_str().unwrap();
            let has_selector =
                |selector| data.starts_with(&format!("0x{}", alloy::hex::encode(selector)));
            let bytes = if has_selector(getConfigurationCall::SELECTOR) {
                U256::from((1u64 << 56) | (1u64 << 63)).abi_encode()
            } else if [
                AavePool::ADDRESSES_PROVIDERCall::SELECTOR,
                crate::abi::AaveAddressesProvider::getPriceOracleCall::SELECTOR,
            ]
            .into_iter()
            .any(has_selector)
            {
                Address::with_last_byte(1).abi_encode()
            } else if has_selector(AaveOracle::getAssetPriceCall::SELECTOR) {
                U256::from(100_000_000).abi_encode()
            } else if has_selector(TokenMetadata::decimalsCall::SELECTOR) {
                U256::ZERO.abi_encode()
            } else if has_selector(AavePool::getUserAccountDataCall::SELECTOR) {
                [U256::ZERO; 6].abi_encode()
            } else {
                return json!({"error": {"code": -32000, "message": "replay archive failure"}});
            };
            json!({"result": alloy::primitives::Bytes::from(bytes)})
        });
        assert_eq!(
            resolve_pending(&rpc, &rpc, &mut store, &contracts)
                .await
                .unwrap(),
            1
        );
        assert!(store.pending_actuals().unwrap().is_empty());
        let pending = store
            .ready_matches(u64::try_from(i64::MAX).unwrap(), 0)
            .unwrap();
        assert_eq!(pending[0].1, Class::Missed);
        assert_eq!(
            resolve_pending(&rpc, &rpc, &mut store, &contracts)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .ready_matches(u64::try_from(i64::MAX).unwrap(), 0)
                .unwrap()[0]
                .2,
            1
        );
        assert!(store.pending_actuals().unwrap().is_empty());
    }

    #[tokio::test]
    async fn exhausted_archive_budget_skips_all_pending_work_until_new_day() {
        let (mut store, actual, contracts, logger) = pending_fixture();
        store.insert_actual(&actual).unwrap();
        let day = crate::log::utc_day(now_ms() / UTC_DAY_MS);
        store
            .add_rpc_usage(&day, "matcher_archive", 20_000)
            .unwrap();
        let rpc = Rpc::fake(logger, |_| panic!("budget already exhausted"));
        assert_eq!(
            resolve_pending(&rpc, &rpc, &mut store, &contracts)
                .await
                .unwrap(),
            0
        );
        assert_eq!(store.ready_matches(now_ms(), 0).unwrap()[0].2, 0);
        assert!(
            !store
                .archive_resume_ms(&crate::log::utc_day(now_ms() / UTC_DAY_MS + 1))
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn eighth_failure_is_unresolved_and_persists_the_error() {
        let (mut store, mut actual, contracts, logger) = pending_fixture();
        actual.debt = Address::with_last_byte(2);
        store.insert_actual(&actual).unwrap();
        let rpc = Rpc::fake(
            logger,
            |_| json!({"error": {"code": -32000, "message": "permanent archive failure"}}),
        );
        for _ in 0..8 {
            store
                .connection()
                .execute("UPDATE actual_liquidations SET match_retry_ms = 0", [])
                .unwrap();
            resolve_pending(&rpc, &rpc, &mut store, &contracts)
                .await
                .unwrap();
        }
        assert!(store.ready_matches(i64::MAX as u64, 0).unwrap().is_empty());
        assert!(store.pending_actuals().unwrap().is_empty());
        let rows = crate::stats::daily(&store, "1970-01-01", "1970-01-01").unwrap();
        assert_eq!(rows[0].classes["Unresolved"], 1);
        let reason: String = store
            .connection()
            .query_row("SELECT reason FROM actual_liquidations", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert!(reason.contains("permanent archive failure"), "{reason}");
    }

    #[tokio::test]
    async fn budget_denied_mid_replay_does_not_spend_an_attempt_or_save_an_estimate() {
        let (mut store, mut actual, contracts, logger) = pending_fixture();
        actual.protocol = Protocol::Aave;
        store.insert_actual(&actual).unwrap();
        let key = (actual.tx_hash, actual.log_index);
        store
            .set_class(key, Class::Missed, "missed", json!({}))
            .unwrap();
        for _ in 0..7 {
            store.fail_match(key, 0, "previous failure").unwrap();
        }
        let budget = Store::open(":memory:").unwrap();
        let day = crate::log::utc_day(now_ms() / UTC_DAY_MS);
        budget
            .add_rpc_usage(&day, "matcher_archive", 19_999)
            .unwrap();
        let rpc = Rpc::fake(
            logger.clone(),
            |_| json!({"error": {"code": 3, "message": "multicall reverted"}}),
        )
        .with_matcher_budget(budget);
        resolve_pending(&rpc, &rpc, &mut store, &contracts)
            .await
            .unwrap();
        assert!(rpc.matcher_budget_denials() > 0);
        assert_eq!(store.ready_matches(now_ms(), 0).unwrap()[0].2, 7);
        let rows = crate::stats::daily(&store, "1970-01-01", "1970-01-01").unwrap();
        assert_eq!(rows[0].replays.pending, 1);
        assert_eq!(rows[0].replays.estimated, 0);

        store
            .set_live_estimate(key, Some(Class::InTime), None, Some(2.0), Some(3.0))
            .unwrap();
        let failing = Rpc::fake(
            logger,
            |_| json!({"error": {"code": -32000, "message": "replay failed"}}),
        );
        resolve_pending(&failing, &failing, &mut store, &contracts)
            .await
            .unwrap();
        let rows = crate::stats::daily(&store, "1970-01-01", "1970-01-01").unwrap();
        assert_eq!(rows[0].classes["Missed"], 1);
        assert_eq!(rows[0].received_classes["InTime"], 1);
        assert_eq!(rows[0].replays.completed_without_estimate, 1);
        assert_eq!(rows[0].replays.pending, 0);
        assert!(store.ready_matches(i64::MAX as u64, 0).unwrap().is_empty());
        let saved: bool = store
            .connection()
            .query_row(
                "SELECT reason = 'missed' AND live_net_usd = 2 AND winner_net_usd = 3
             AND json_extract(estimate_detail, '$.error') LIKE '%replay failed%'
             FROM actual_liquidations",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(saved);
    }

    #[test]
    fn archive_month_cap_includes_other_archive_methods_and_resets_in_january() {
        let (store, _, _, _) = pending_fixture();
        store
            .add_rpc_usage("2026-11-30", "matcher_archive", 220_000)
            .unwrap();
        store
            .add_rpc_usage("2026-12-01", "archive:eth_call", 219_999)
            .unwrap();
        store.add_rpc_usage("2026-12-12", "eth_call", 500).unwrap();
        assert!(
            store
                .reserve_archive_call("2026-12-12", "matcher_archive", 20_000)
                .unwrap()
        );
        assert!(
            !store
                .reserve_archive_call("2026-12-12", "matcher_archive", 20_000)
                .unwrap()
        );
        assert_eq!(
            store.archive_resume_ms("2026-12-12").unwrap(),
            Some(1_798_761_600_000)
        );
        assert!(
            store
                .reserve_archive_call("2027-01-01", "matcher_archive", 20_000)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn archive_failure_leaves_pending() {
        let (mut store, mut actual, contracts, logger) = pending_fixture();
        actual.debt = Address::with_last_byte(2);
        store.insert_actual(&actual).unwrap();
        let rpc = Rpc::fake(logger, |request| {
            assert_eq!(request["params"][1], "0x29");
            json!({"error": {"code": -32000, "message": "unavailable"}})
        });
        assert_eq!(
            resolve_pending(&rpc, &rpc, &mut store, &contracts)
                .await
                .unwrap(),
            0
        );
        assert_eq!(store.pending_actuals().unwrap(), [actual]);
    }

    #[tokio::test]
    async fn pending_is_resolved_on_next_run_without_duplicates() {
        let (_, mut actual, contracts, logger) = pending_fixture();
        actual.protocol = Protocol::Aave;
        actual.debt = Address::with_last_byte(2);
        let directory =
            std::env::temp_dir().join(format!("task8-restart-{}-{}", std::process::id(), now_ms()));
        let db = directory.join("bot.sqlite");
        let public = Rpc::fake(logger.clone(), |_| panic!("archive facts used public RPC"));
        {
            let mut store = Store::open(&db).unwrap();
            assert!(store.insert_actual(&actual).unwrap());
            let failure = Rpc::fake(
                logger.clone(),
                |_| json!({"error": {"code": -32000, "message": "unavailable"}}),
            );
            assert_eq!(
                resolve_pending(&failure, &public, &mut store, &contracts)
                    .await
                    .unwrap(),
                0
            );
        }
        {
            let mut store = Store::open(&db).unwrap();
            assert_eq!(
                store.pending_actuals().unwrap().as_slice(),
                std::slice::from_ref(&actual)
            );
            store
                .fail_match((actual.tx_hash, actual.log_index), 0, "test failure")
                .unwrap();
            let archive = Rpc::fake(logger, |request| {
                assert_eq!(request["params"][1], "0x29");
                json!({"result": format!("0x{:064x}", 0)})
            });
            assert_eq!(
                resolve_pending(&archive, &public, &mut store, &contracts)
                    .await
                    .unwrap(),
                1
            );
            assert!(!store.insert_actual(&actual).unwrap());
            assert_eq!(
                resolve_pending(&archive, &public, &mut store, &contracts)
                    .await
                    .unwrap(),
                0
            );
            assert!(store.pending_actuals().unwrap().is_empty());
        }
        std::fs::remove_dir_all(directory).unwrap();
    }

    fn aave_log() -> Log {
        let event = LiquidationCall {
            collateralAsset: Address::with_last_byte(1),
            debtAsset: Address::with_last_byte(2),
            user: Address::with_last_byte(3),
            debtToCover: U256::ONE,
            liquidatedCollateralAmount: U256::from(2),
            liquidator: Address::with_last_byte(4),
            receiveAToken: false,
        };
        Log {
            inner: alloy::primitives::Log {
                address: AAVE_POOL,
                data: event.encode_log_data(),
            },
            block_hash: Some(B256::repeat_byte(1)),
            block_number: Some(42),
            transaction_hash: Some(B256::repeat_byte(2)),
            transaction_index: Some(1),
            log_index: Some(0),
            ..Default::default()
        }
    }

    #[test]
    fn removed_log_is_ignored() {
        let mut log = aave_log();
        let mut observed = Observations::default();
        let actual = decode_liquidation(&log).unwrap();
        assert_eq!(actual.debt, Address::with_last_byte(2));
        observed.observe_log(log.clone(), 55, 41);
        assert_eq!(observed.logs.len(), 1);
        log.removed = true;
        assert!(decode_liquidation(&log).is_none());
        observed.observe_log(log, 56, 41);
        assert!(observed.logs.is_empty());
    }

    #[tokio::test]
    async fn subscribed_log_keeps_head_times_and_receipt_gas() {
        let (mut store, _, _, logger) = pending_fixture();
        let log = aave_log();
        let hash = log.block_hash.unwrap();
        let mut observed = Observations::default();
        observed.heads.insert(
            42,
            Head {
                number: 42,
                hash,
                block_time_ms: 50,
                received_ms: 55,
            },
        );
        observed.observe_log(log, 56, 41);
        let rpc = Rpc::fake(logger, move |request| {
            assert_eq!(request["method"], "eth_getTransactionReceipt");
            json!({"result": {"blockHash": hash, "effectiveGasPrice": "0x19"}})
        });
        assert_eq!(
            insert_logs(&rpc, &mut store, vec![], 42, 42, &observed)
                .await
                .unwrap(),
            1
        );
        let actual = store.pending_actuals().unwrap().pop().unwrap();
        assert_eq!(
            (actual.block_time_ms, actual.received_ms, actual.gas_price),
            (50, 55, 25)
        );
    }

    #[tokio::test]
    async fn recovered_log_has_no_observed_receipt_deadline() {
        let (mut store, _, _, logger) = pending_fixture();
        let log = aave_log();
        let hash = log.block_hash.unwrap();
        let rpc = Rpc::fake(logger, move |request| {
            match request["method"].as_str().unwrap() {
                "eth_getBlockByHash" => {
                    json!({"result": {"hash": hash, "number": "0x2a", "timestamp": "0x64", "mixHash": "0x5"}})
                }
                "eth_getTransactionReceipt" => {
                    json!({"result": {"blockHash": hash, "effectiveGasPrice": "0x19"}})
                }
                _ => panic!("unexpected RPC"),
            }
        });
        insert_logs(
            &rpc,
            &mut store,
            vec![log],
            42,
            42,
            &Observations::default(),
        )
        .await
        .unwrap();
        let actual = store.pending_actuals().unwrap().pop().unwrap();
        assert_eq!(actual.received_ms, 0);
        assert!(receipt_deadline(&actual).is_none());
    }

    #[tokio::test]
    async fn fresh_log_lag_retries_public_and_pruned_history_uses_archive() {
        let (_, _, _, logger) = pending_fixture();
        let calls = std::sync::Arc::new(AtomicU64::new(0));
        let public = Rpc::fake(logger.clone(), {
            let calls = calls.clone();
            move |request| {
                assert_eq!(request["method"], "eth_getLogs");
                if calls.fetch_add(1, Ordering::Relaxed) == 1 {
                    json!({"result": []})
                } else {
                    json!({"error": {"code": 4444, "message": "block not found"}})
                }
            }
        });
        let archive = Rpc::fake(logger, |request| {
            assert_eq!(request["params"][0]["fromBlock"], "0x1");
            assert_eq!(request["params"][0]["toBlock"], "0xc350");
            json!({"result": []})
        });
        assert_eq!(
            collect_range(&public, Some(&archive), 42, 42)
                .await
                .unwrap(),
            (vec![], 42, false)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            collect_range(&public, Some(&archive), 1, 60_000)
                .await
                .unwrap(),
            (vec![], 50_000, true)
        );
    }

    #[test]
    fn archive_budget_is_daily_and_trial_query_is_strict() {
        let (store, _, _, _) = pending_fixture();
        assert!(
            store
                .reserve_archive_call("2026-12-15", "matcher_archive", 1)
                .unwrap()
        );
        assert!(
            !store
                .reserve_archive_call("2026-12-15", "matcher_archive", 1)
                .unwrap()
        );
        assert!(
            store
                .reserve_archive_call("2026-12-16", "matcher_archive", 1)
                .unwrap()
        );
        let prior = record(10, 20, 1.0);
        let target = record(11, 20, 2.0);
        store.insert_trial_batch(&[prior.clone(), target]).unwrap();
        assert_eq!(
            store
                .trials_before(Protocol::Aave, Address::ZERO, 11)
                .unwrap(),
            [prior]
        );
        assert!(
            store
                .trials_before(Protocol::Venus, Address::ZERO, 11)
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;

    #[tokio::test]
    async fn intake_budget_denial_only_delays_history() {
        let (store, _, _, logger) = super::tests::pending_fixture();
        let day = crate::log::utc_day(now_ms() / UTC_DAY_MS);
        store
            .add_rpc_usage(&day, "matcher_archive", 20_000)
            .unwrap();
        let archive = Rpc::matcher_archive("invalid".into(), logger.clone(), store);
        let public = Rpc::fake(logger, |request| {
            let from = request["params"][0]["fromBlock"].as_str().unwrap();
            if from == "0x1" {
                json!({"error": {"code": 4444, "message": "pruned history unavailable"}})
            } else {
                json!({"error": {"code": 429, "message": "rate limited"}})
            }
        });
        let recent = collect_range(&public, Some(&archive), 42, 42)
            .await
            .unwrap_err();
        let historical = collect_range(&public, Some(&archive), 1, 60_000)
            .await
            .unwrap_err();
        assert!(recent.downcast_ref::<ArchiveRangeBudget>().is_none());
        assert!(historical.downcast_ref::<ArchiveRangeBudget>().is_some());
    }

    #[test]
    fn log_retry_backs_off_and_resets_after_success() {
        let mut retry = LogRetry::default();
        retry.failed(100, None);
        assert!(!retry.ready(299));
        assert!(retry.ready(300));
        retry.failed(300, None);
        assert!(!retry.ready(699));
        assert!(retry.ready(700));
        retry = LogRetry::default();
        retry.failed(700, Some(UTC_DAY_MS));
        assert!(!retry.ready(UTC_DAY_MS - 1));
        assert!(retry.ready(UTC_DAY_MS));
    }

    #[test]
    fn missing_rtt_never_uses_zero_network_latency() {
        assert!(deadline_ms(10_000, &[]) < 10_000);
        assert!(deadline_ms(10_000, &[0.0, f64::NAN]) < 10_000);
    }

    #[test]
    fn retry_schedule_spans_at_least_twenty_two_hours() {
        let delays = [0, 1, 2, 3, 4, 5, 6].map(retry_delay_ms);
        assert_eq!(
            delays,
            [5, 60, 900, 3_600, 10_800, 21_600, 43_200].map(|seconds| seconds * 1_000)
        );
        assert!(delays.iter().sum::<u64>() >= 22 * 3_600_000);
    }
}
