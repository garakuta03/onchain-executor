mod heads;
mod history;
mod initial;
mod trials;

use crate::{
    abi::{Contracts, TokenMetadata, read},
    borrowers::{self, Health, Screen},
    config::{Config, PUBLIC_RPC_NAMES, PUBLIC_RPC_URLS, WS_URL},
    judge::{self, Tier, WatchEntry, WatchList},
    log::{Logger, utc_day},
    matcher,
    notify::{Kind, Notifier},
    rpc::{Head, Rpc, subscribe_observed},
    store::{NearRow, Protocol, Store},
};
use alloy::primitives::{Address, U256};
use anyhow::{Context, Result};
use futures_util::{StreamExt, future::join_all};
use heads::receive_heads;
use serde_json::json;
use std::{
    cell::{Cell, RefCell},
    cmp::Reverse,
    collections::{BTreeSet, HashMap, HashSet},
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{broadcast, watch},
    time::{self, Instant},
};
use trials::{Job, Trials};

const BLOCK_MS: u64 = 450;
const STALL_MS: u64 = 5_000;
const BATCH: usize = 150;
/// Near accounts with at least this much debt are read every block. Smaller ones
/// share the remaining slots, oldest reading first.
const EVERY_BLOCK_DEBT_USD: f64 = 500.0;
const PROTOCOLS: [Protocol; 2] = [Protocol::Venus, Protocol::Aave];
type Key = (Protocol, Address);
type Latest = Option<(u64, Head)>;

#[derive(Debug, PartialEq, Eq)]
pub enum HeadEvent {
    Process,
    Skipped(u64),
    Stale,
    Gap { from: u64, to: u64 },
}

#[derive(Default)]
pub struct HeadTracker {
    last: Option<(u64, u64)>,
}

impl HeadTracker {
    pub fn on_head(&mut self, head: &Head) -> HeadEvent {
        let previous = self.last;
        if previous.is_some_and(|(number, _)| head.number <= number) {
            return HeadEvent::Stale;
        }
        self.last = Some((head.number, head.received_ms));
        match previous {
            Some((number, _)) if head.number > number + 1 => HeadEvent::Gap {
                from: number + 1,
                to: head.number - 1,
            },
            _ => HeadEvent::Process,
        }
    }

    pub fn stalled(&self, now_ms: u64) -> bool {
        self.last
            .is_some_and(|(_, at)| now_ms.saturating_sub(at) >= STALL_MS)
    }
}

#[cfg(test)]
fn skipped(previous: u64, current: u64) -> Option<HeadEvent> {
    let count = current.saturating_sub(previous).saturating_sub(1);
    (count > 0).then_some(HeadEvent::Skipped(count))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn elapsed_ms(start: Instant) -> u64 {
    start.elapsed().as_millis() as u64
}

fn log(logger: &Logger, action: &str, input: serde_json::Value, error: Option<&str>) {
    logger.log("watch", action, input, error);
}

const FOLLOW_MIN_BLOCKS: u64 = 10;
const FOLLOW_LAG: u64 = 32;
const FOLLOW_OVERLAP: u64 = 3;

#[derive(Clone, Copy)]
struct ReadStats {
    price_ms: u64,
    health_ms: u64,
    near: usize,
    selected: usize,
    /// Large near accounts that did not fit this block.
    missed: usize,
    failed: usize,
    prices: usize,
    price_failures: usize,
}

fn near_limit(count: usize, remaining: Duration) -> usize {
    if remaining.is_zero() {
        return 0;
    }
    let batches = if remaining >= Duration::from_millis(200) {
        5
    } else {
        1
    };
    count.min(batches * BATCH)
}

fn price_deadline(now: Instant, deadline: Instant) -> Instant {
    (now + Duration::from_millis(120)).min(deadline - Duration::from_millis(225))
}

fn skipped_block(previous: u64, claimed: u64) -> bool {
    previous > claimed
}

#[derive(Default)]
struct Schedule {
    watch: WatchList,
    by_asset: HashMap<Key, HashSet<Key>>,
    near: BTreeSet<(u64, Key)>,
    by_debt: BTreeSet<(Reverse<u64>, u64, Key)>,
    urgent: BTreeSet<(u64, Key)>,
    priority_urgent: BTreeSet<(Reverse<u64>, u64, Key)>,
    screened_at: HashMap<Key, u64>,
    priority: HashMap<Key, Reverse<u64>>,
    versions: HashMap<Key, (u64, u64)>,
    dirty: HashMap<Key, (u64, u64)>,
    far: BTreeSet<(u64, Key)>,
    far_at: HashMap<Key, u64>,
    /// Latest health, USD debt and check time for the near tier only.
    readings: HashMap<Key, (f64, f64, u64)>,
    debt_assets: HashMap<Key, Vec<Address>>,
    /// Time and number of the last judged block.
    judged: Option<(u64, u64)>,
}

impl Schedule {
    fn invalidate(&mut self, key: Key, block: u64, at: u64) {
        if let Some((required, _)) = self.dirty.get_mut(&key) {
            *required = (*required).max(block);
            return;
        }
        if let Some(old) = self.far_at.remove(&key) {
            self.far.remove(&(old, key));
        }
        self.dirty.insert(key, (block, at));
        if let Some(&rank) = self.priority.get(&key) {
            self.priority_urgent.insert((rank, at, key));
        } else {
            self.urgent.insert((at, key));
        }
        if let Some(entry) = self.watch.get_mut(&key) {
            entry.unknown = true;
        }
    }

    fn invalidate_prices(&mut self, moved: &[Key], block: u64, at: u64) {
        let affected: HashSet<_> = moved
            .iter()
            .filter_map(|asset| self.by_asset.get(asset))
            .flatten()
            .copied()
            .collect();
        for key in affected {
            self.versions.entry(key).or_default().0 = block;
            if !self.dirty.contains_key(&key) {
                self.invalidate(key, block, at);
            }
        }
    }

    fn schedule_far(&mut self, key: Key, at: u64) {
        if let Some(old) = self.far_at.insert(key, at) {
            self.far.remove(&(old, key));
        }
        self.far.insert((at, key));
    }

    fn record(&mut self, key: Key, at: u64, block: u64, mut screen: Screen) {
        if let Some(&(required, queued)) = self.dirty.get(&key) {
            if required > block {
                return;
            }
            self.dirty.remove(&key);
            if let Some(&rank) = self.priority.get(&key) {
                self.priority_urgent.remove(&(rank, queued, key));
            } else {
                self.urgent.remove(&(queued, key));
            }
        }
        let entry = self.watch.entry(key).or_insert(WatchEntry {
            tier: Tier::Ignored,
            last_checked_ms: 0,
            assets: Vec::new(),
            unknown: false,
        });
        if self.near.remove(&(entry.last_checked_ms, key)) {
            self.by_debt
                .remove(&(self.priority[&key], entry.last_checked_ms, key));
        }
        if let Some(old) = self.far_at.remove(&key) {
            self.far.remove(&(old, key));
        }
        // Keep the 20% buffer for price moves across the debt floor.
        if screen.debt_usd < 0.8 * crate::config::floors().debt {
            screen.assets.clear();
        }
        if entry.assets != screen.assets {
            for asset in &entry.assets {
                if let Some(keys) = self.by_asset.get_mut(&(key.0, *asset)) {
                    keys.remove(&key);
                }
            }
            for &asset in &screen.assets {
                self.by_asset.entry((key.0, asset)).or_default().insert(key);
            }
            entry.assets = screen.assets;
        }
        if screen.debt_usd >= crate::config::floors().debt {
            self.priority
                .insert(key, Reverse(screen.debt_usd.to_bits()));
        } else {
            self.priority.remove(&key);
        }
        entry.record_health(at, Some((screen.health, screen.debt_usd)));
        if key.0 == Protocol::Venus && entry.tier == Tier::Near {
            self.screened_at.insert(key, at);
        } else {
            self.screened_at.remove(&key);
        }
        match entry.tier {
            Tier::Near => {
                self.readings
                    .insert(key, (screen.health, screen.debt_usd, at));
                self.debt_assets.insert(key, screen.debt_assets);
                self.near.insert((at, key));
                self.by_debt.insert((self.priority[&key], at, key));
            }
            Tier::Far | Tier::Ignored => {
                self.readings.remove(&key);
                self.debt_assets.remove(&key);
                if entry.tier == Tier::Far {
                    self.schedule_far(key, at + 300_000 + judge::far_jitter(key.1));
                }
            }
        }
    }

    fn background_batch(&self, at: u64, initial: &mut impl Iterator<Item = Key>) -> Vec<Key> {
        let due = self
            .far
            .iter()
            .take_while(|&&(due, _)| due <= at)
            .map(|&(_, key)| key);
        let ready = |key: &Key| self.far_at.get(key).is_none_or(|due| *due <= at);
        let mut priority = self
            .priority_urgent
            .iter()
            .map(|&(_, _, key)| key)
            .filter(ready);
        let urgent = self.urgent.iter().map(|&(_, key)| key).filter(ready);
        let mut keys: Vec<_> = priority.by_ref().take(BATCH / 3).collect();
        keys.extend(urgent.take(BATCH / 2 - keys.len()));
        keys.extend(priority.take(BATCH / 2 - keys.len()));
        keys.extend(
            initial
                .take(BATCH - keys.len())
                .filter(|key| !self.watch.contains_key(key) && !self.dirty.contains_key(key)),
        );
        let remaining = BATCH - keys.len();
        let seen: HashSet<_> = keys.iter().copied().collect();
        keys.extend(due.filter(|key| !seen.contains(key)).take(remaining));
        keys
    }

    fn observe(&mut self, key: Key, screen: &Screen, at: u64) {
        self.readings
            .insert(key, (screen.health, screen.debt_usd, at));
    }

    fn near_rows(&self) -> Vec<NearRow> {
        self.readings
            .iter()
            .filter_map(|(&key, &(health, debt_usd, checked_ms))| {
                let entry = self.watch.get(&key)?;
                (judge::tier(health, debt_usd) == Tier::Near && health.is_finite()).then(|| {
                    NearRow {
                        protocol: key.0,
                        borrower: key.1,
                        health,
                        debt_usd,
                        assets: entry.assets.clone(),
                        debt_assets: self.debt_assets.get(&key).cloned().unwrap_or_default(),
                        checked_ms,
                    }
                })
            })
            .collect()
    }

    fn large(&self) -> impl Iterator<Item = Key> + '_ {
        self.by_debt
            .iter()
            .take_while(|&&(Reverse(debt), _, _)| f64::from_bits(debt) >= EVERY_BLOCK_DEBT_USD)
            .map(|&(_, _, key)| key)
    }

    fn missed(&self, selected: &[Key]) -> usize {
        let selected: HashSet<_> = selected.iter().copied().collect();
        self.large().filter(|key| !selected.contains(key)).count()
    }

    fn hot(&self, limit: usize) -> Vec<Key> {
        if self.near.len() <= limit {
            return self.by_debt.iter().map(|&(_, _, key)| key).collect();
        }
        // Keep one eighth for the oldest readings even if large debts fill the
        // rest. Both indexes are updated incrementally, so nothing is sorted here.
        let mut keys: Vec<_> = self.large().take(limit - limit / 8).collect();
        let selected: HashSet<_> = keys.iter().copied().collect();
        keys.extend(
            self.near
                .iter()
                .map(|&(_, key)| key)
                .filter(|key| !selected.contains(key))
                .take(limit - selected.len()),
        );
        keys
    }

    fn rotate(&mut self, key: Key, at: u64) {
        if let Some(entry) = self.watch.get_mut(&key) {
            if self.near.remove(&(entry.last_checked_ms, key)) {
                self.by_debt
                    .remove(&(self.priority[&key], entry.last_checked_ms, key));
            }
            entry.last_checked_ms = at;
            if entry.tier == Tier::Near {
                self.near.insert((at, key));
                self.by_debt.insert((self.priority[&key], at, key));
            }
        }
    }
}

fn record_watch_tier(store: &Store, key: Key, block: u64, tier: Tier) -> Result<()> {
    // Any observed departure from the far tier ends its recorded interval.
    let reason = if tier == Tier::Far {
        "far_tier"
    } else {
        "near_tier"
    };
    store.record_watch_reason(key.0, key.1, block, reason)
}

async fn sweep(
    runtime: &Runtime,
    db: &Path,
    latest: watch::Receiver<Latest>,
    hints: initial::Hints,
    started: Instant,
) -> Result<()> {
    let db = db.to_owned();
    let mut initial = tokio::task::spawn_blocking(move || {
        initial::Initial::load(&Store::open_readonly(db)?, hints)
    })
    .await??;
    let prioritised = initial.prioritised();
    log(
        &runtime.logger,
        "initial_screen",
        json!({"total": initial.keys.len(), "prioritised": prioritised}),
        None,
    );
    let Runtime {
        background,
        store,
        logger,
        schedule,
        ..
    } = runtime;
    let mut ticks = time::interval(Duration::from_millis(500));
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let Some(block) = latest
            .borrow()
            .as_ref()
            .filter(|(_, head)| now_ms().saturating_sub(head.received_ms) < STALL_MS)
            .map(|(_, head)| head.number)
        else {
            continue;
        };
        let at = now_ms();
        let keys = initial.batch(&schedule.borrow(), at);
        if keys.is_empty() {
            initial.update_progress(runtime, &schedule.borrow(), prioritised, started);
            if initial.keys.len() == 0 && !runtime.warmed.get() {
                runtime.warmup_gap(block, at)?;
            }
            continue;
        }
        let results = borrowers::screen_accounts(
            &background.public,
            &keys,
            block,
            Instant::now() + Duration::from_secs(2),
        )
        .await;
        let mut state = schedule.borrow_mut();
        let mut failures = 0;
        let selected = keys.len();
        for (key, result) in keys.into_iter().zip(results) {
            if state
                .dirty
                .get(&key)
                .is_some_and(|&(required, _)| required > block)
                || state
                    .watch
                    .get(&key)
                    .is_some_and(|entry| !entry.unknown && entry.last_checked_ms >= at)
            {
                continue;
            }
            match result {
                Ok(screen) => {
                    if judge::tier(screen.health, screen.debt_usd) == Tier::Ignored
                        || screen.health >= 1.0
                    {
                        store.close_opportunity(key.0, key.1, block)?;
                        trials::record_drop(store, runtime.trials.recovered(key))?;
                    }
                    let tier = judge::tier(screen.health, screen.debt_usd);
                    if state.watch.get(&key).is_none_or(|entry| entry.tier != tier) {
                        record_watch_tier(store, key, block, tier)?;
                    }
                    state.record(key, at, block, screen);
                }
                Err(_) => {
                    failures += 1;
                    store.record_watch_reason(key.0, key.1, block, "rpc_error")?;
                    state.schedule_far(key, at + 5_000);
                }
            }
        }
        initial.update_progress(runtime, &state, prioritised, started);
        if failures > 0 {
            store.record_gap(at, now_ms().max(at), block, block, "sweep_degraded")?;
        }
        log(
            logger,
            "sweep",
            json!({"block": block, "selected": selected, "failed": failures}),
            (failures > 0).then_some("borrower screen failed"),
        );
        if initial.keys.len() == 0 && !runtime.warmed.get() {
            runtime.warmup_gap(block, now_ms())?;
        }
    }
}
async fn follow(
    runtime: &Runtime,
    protocol: Protocol,
    mut latest: watch::Receiver<Latest>,
) -> Result<()> {
    latest.changed().await?;
    let startup = latest.borrow_and_update().as_ref().unwrap().1.number;
    let cursor_name = borrowers::cursor_name(protocol);
    let cursor = runtime
        .store
        .cursor(cursor_name)?
        .context("borrowers need an archive backfill first")?;
    if cursor < startup
        && let Some(archive) = &runtime.background.archive
    {
        let result = retry_archive(Duration::from_secs(1), async || {
            borrowers::catch_up_observed(
                archive,
                &runtime.store,
                protocol,
                startup - 1,
                |through, keys| runtime.borrowed(protocol, through, keys),
            )
            .await
        })
        .await;
        if let Err(error) = result {
            let at = now_ms();
            let remaining = runtime.store.cursor(cursor_name)?.unwrap_or(cursor);
            if remaining < startup {
                runtime.store.record_gap(
                    at,
                    at,
                    remaining + 1,
                    startup,
                    "borrow_archive_fallback",
                )?;
            }
            log(
                &runtime.logger,
                "catch_up",
                json!({"protocol": protocol.as_str()}),
                Some(&error.to_string()),
            );
        }
    }
    let mut seen = HashSet::new();
    let mut last_lag = 0;
    loop {
        let block = latest.borrow_and_update().as_ref().unwrap().1.number;
        let cursor = runtime
            .store
            .cursor(cursor_name)?
            .context("missing Borrow cursor")?;
        let Some((from, to)) = follow_range(cursor, block) else {
            latest.changed().await?;
            continue;
        };
        runtime.follower_gap(protocol, cursor, block, &mut last_lag)?;
        let result = async {
            let assets = if protocol == Protocol::Venus {
                borrowers::load_venus_markets(
                    &runtime.background.public,
                    block,
                    Instant::now() + Duration::from_secs(2),
                )
                .await?
            } else {
                Vec::new()
            };
            borrowers::follow_borrows(
                &runtime.background.public,
                &runtime.store,
                protocol,
                &assets,
                from,
                to,
            )
            .await
        }
        .await;
        match result {
            Ok(events) => {
                for (block, borrower) in new_borrows(&mut seen, events, to) {
                    runtime.borrowed(protocol, block, &[borrower]);
                }
                if to < block {
                    time::sleep(Duration::from_millis(100)).await;
                }
            }
            Err(error) => {
                log(
                    &runtime.logger,
                    "follow_borrows",
                    json!({
                        "protocol": protocol.as_str(), "from": from, "to": to,
                    }),
                    Some(&error.to_string()),
                );
                time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

fn follow_range(cursor: u64, head: u64) -> Option<(u64, u64)> {
    (head.saturating_sub(cursor) >= FOLLOW_MIN_BLOCKS).then_some((
        cursor.saturating_sub(FOLLOW_OVERLAP - 1),
        head.min(cursor.saturating_add(20)),
    ))
}

fn new_borrows(
    seen: &mut HashSet<(u64, Address)>,
    events: Vec<(u64, Address)>,
    through: u64,
) -> Vec<(u64, Address)> {
    let fresh = events
        .into_iter()
        .filter(|event| seen.insert(*event))
        .collect();
    seen.retain(|&(block, _)| block > through.saturating_sub(FOLLOW_OVERLAP));
    fresh
}

async fn retry_archive(
    delay: Duration,
    mut catch_up: impl AsyncFnMut() -> Result<()>,
) -> Result<()> {
    for attempt in 0..3 {
        let result = match time::timeout(Duration::from_secs(10), catch_up()).await {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        if result.is_ok() || attempt == 2 {
            return result;
        }
        time::sleep(delay * (1 << attempt)).await;
    }
    unreachable!()
}

fn flash_loan_supported(config: U256) -> bool {
    config.bit(56) && !config.bit(60) && config.bit(63)
}

fn venus_reading(liquidity: U256, shortfall: U256, debt_usd: f64, assets: Vec<Address>) -> Screen {
    let health = if debt_usd == 0.0 {
        f64::INFINITY
    } else {
        judge::venus_health_with_debt(liquidity, shortfall, debt_usd * 1e18)
    };
    Screen {
        health,
        debt_usd,
        assets,
        debt_assets: Vec::new(),
    }
}

#[derive(Default)]
struct PriceWatch {
    observed: Option<history::Batch>,
    markets: [Vec<Address>; 2],
    baselines: [HashMap<Address, U256>; 2],
    pending: HashSet<Key>,
    unavailable: HashMap<Key, (u8, u64)>,
}

impl PriceWatch {
    fn assets(&self, now: u64) -> Vec<Key> {
        let mut assets: Vec<_> = PROTOCOLS
            .into_iter()
            .zip(&self.markets)
            .flat_map(|(protocol, assets)| assets.iter().map(move |&asset| (protocol, asset)))
            .collect();
        assets.retain(|key| {
            self.unavailable
                .get(key)
                .is_none_or(|&(_, retry)| now >= retry)
        });
        assets.sort_by_key(|key| !self.pending.contains(key));
        assets
    }

    fn note_failure(&mut self, key: Key, now: u64, permanent: bool) -> Option<u64> {
        let (attempts, retry) = if permanent {
            let state = self.unavailable.entry(key).or_default();
            state.0 = state.0.saturating_add(1);
            state
        } else {
            let state = self.unavailable.get_mut(&key)?;
            if state.0 < 3 {
                state.0 = 0;
            }
            state
        };
        if *attempts >= 3 && now >= *retry {
            *retry = now + 300_000;
            return Some(*retry);
        }
        None
    }

    fn observe(&mut self, readings: impl IntoIterator<Item = (Key, Option<U256>)>) -> Vec<Key> {
        let mut prices = [HashMap::new(), HashMap::new()];
        for (key @ (protocol, asset), price) in readings {
            if let Some(price) = price {
                self.pending.remove(&key);
                self.unavailable.remove(&key);
                prices[usize::from(protocol == Protocol::Aave)].insert(asset, price);
            } else {
                self.pending.insert(key);
            }
        }
        PROTOCOLS
            .into_iter()
            .zip(self.baselines.iter_mut().zip(prices))
            .flat_map(|(protocol, (baseline, prices))| {
                judge::update_price_baseline(baseline, &prices)
                    .into_iter()
                    .map(move |asset| (protocol, asset))
            })
            .collect()
    }
}

struct Background {
    public: Rpc,
    archive: Option<Rpc>,
}

struct Runtime {
    rpc: Rpc,
    /// Polled for block heads next to the subscription; `None` turns polling off.
    head_rpc: Option<Rpc>,
    background: Background,
    store: Store,
    logger: Logger,
    schedule: RefCell<Schedule>,
    usage: RefCell<HashMap<String, u64>>,
    trials: Arc<Trials>,
    trial_rpc: Arc<Rpc>,
    claimed: Cell<u64>,
    first_head: RefCell<Option<Head>>,
    warmed: Cell<bool>,
}

impl Runtime {
    fn new(db: &Path, logger: Logger, archive_url: Option<String>) -> Result<Self> {
        let public = Rpc::public(PUBLIC_RPC_URLS.map(str::to_owned).to_vec(), logger.clone());
        let archive = archive_url
            .map(|url| {
                Store::open(db).map(|store| Rpc::metered_archive(url, logger.clone(), store))
            })
            .transpose()?;
        Ok(Self {
            head_rpc: None,
            background: Background {
                public: public.public_peer(),
                archive,
            },
            store: Store::open(db)?,
            trial_rpc: Arc::new(public.public_peer()),
            rpc: public,
            logger,
            schedule: RefCell::default(),
            usage: RefCell::default(),
            trials: Arc::default(),
            claimed: Cell::default(),
            first_head: RefCell::default(),
            warmed: Cell::default(),
        })
    }

    fn start_head(&self, head: &Head) -> Result<()> {
        if let Some((block, recorded)) = self.store.last_block_timing()? {
            if block + 1 < head.number {
                self.store.record_gap(
                    recorded,
                    head.received_ms.max(recorded),
                    block + 1,
                    head.number - 1,
                    "restart",
                )?;
            } else {
                self.store.record_gap(
                    recorded,
                    head.received_ms.max(recorded),
                    None,
                    None,
                    "restart",
                )?;
            }
        }
        self.store.close_all_opportunities(head.number)?;
        self.store.record_gap(
            head.received_ms,
            head.received_ms,
            head.number,
            head.number,
            "warmup",
        )?;
        *self.first_head.borrow_mut() = Some(head.clone());
        Ok(())
    }

    fn extend_warmup(&self, block: u64, at: u64) -> Result<()> {
        if let Some(first) = self.first_head.borrow().as_ref() {
            self.store
                .extend_warmup(first.received_ms, first.number, block, at)?;
        }
        Ok(())
    }

    fn warmup_gap(&self, block: u64, at: u64) -> Result<()> {
        self.extend_warmup(block, at)?;
        self.warmed.set(true);
        Ok(())
    }

    fn record_skipped(&self, old: &Head, received: u64) -> Result<()> {
        self.store.record_gap(
            old.received_ms,
            received.max(old.received_ms),
            old.number,
            old.number,
            "skipped_heads",
        )?;
        log(
            &self.logger,
            "skipped_heads",
            json!({"from": old.number, "to": old.number, "count": 1}),
            None,
        );
        Ok(())
    }

    fn follower_gap(
        &self,
        protocol: Protocol,
        cursor: u64,
        block: u64,
        last: &mut u64,
    ) -> Result<()> {
        if block.saturating_sub(cursor) < FOLLOW_LAG {
            *last = 0;
        } else if *last == 0 || block.saturating_sub(*last) >= FOLLOW_LAG {
            let from = (cursor + 1).max(last.saturating_add(1));
            let at = now_ms();
            self.store
                .record_gap(at, at, from, block, "borrow_follower_lag")?;
            log(
                &self.logger,
                "borrow_follower_lag",
                json!({
                    "protocol": protocol.as_str(), "from": from, "to": block,
                }),
                None,
            );
            *last = block;
        }
        Ok(())
    }

    fn record_degraded(&self, head: &Head, stats: ReadStats) -> Result<()> {
        if stats.failed > 0 || stats.missed > 0 || stats.price_failures > 0 {
            self.store.record_gap(
                head.received_ms,
                now_ms().max(head.received_ms),
                head.number,
                head.number,
                "judge_degraded",
            )?;
        }
        Ok(())
    }

    fn borrowed(&self, protocol: Protocol, through: u64, keys: &[Address]) {
        let at = now_ms();
        let mut state = self.schedule.borrow_mut();
        for &address in keys {
            let key = (protocol, address);
            let version = &mut state.versions.entry(key).or_default().1;
            *version = version.saturating_add(1).max(through);
            state.invalidate(key, through, at);
        }
        if !keys.is_empty() {
            log(
                &self.logger,
                "borrow_events",
                json!({
                    "protocol": protocol.as_str(), "through": through, "events": keys.len(),
                }),
                None,
            );
        }
    }

    fn flush_usage(&self, probes: &[(&str, Rpc)]) -> Result<()> {
        let day = utc_day(now_ms() / 86_400_000);
        let mut totals = HashMap::new();
        for rpc in std::iter::once(&self.rpc)
            .chain(std::iter::once(&self.background.public))
            .chain(std::iter::once(self.trial_rpc.as_ref()))
            .chain(self.head_rpc.iter())
            .chain(probes.iter().map(|(_, rpc)| rpc))
        {
            for (method, count) in rpc.usage() {
                *totals.entry(method).or_insert(0) += count;
            }
        }
        let mut usage = self.usage.borrow_mut();
        for (method, count) in totals {
            let previous = usage.entry(method.clone()).or_insert(0);
            if count > *previous {
                self.store.add_rpc_usage(&day, &method, count - *previous)?;
                *previous = count;
            }
        }
        Ok(())
    }

    /// The list is for reading only, so a failure here must not stop the watcher.
    async fn publish_near(&self, failed: &mut HashMap<Key, u8>) {
        if let Err(error) = self.try_publish_near(failed).await {
            log(
                &self.logger,
                "near_list",
                json!({}),
                Some(&format!("{error:#}")),
            );
        }
    }

    async fn try_publish_near(&self, failed: &mut HashMap<Key, u8>) -> Result<()> {
        let (rows, judged) = {
            let state = self.schedule.borrow();
            (state.near_rows(), state.judged)
        };
        let Some((updated_ms, block)) = judged else {
            return Ok(());
        };
        self.store
            .replace_near(&rows, updated_ms, !self.warmed.get())?;
        // Resolve flash-loan support only on the background publisher. Failed
        // reads leave no cache entry, so the next snapshot retries them.
        let state = crate::trial::State {
            rpc: &self.background.public,
            at: crate::trial::At::Block(block),
        };
        let debts: HashSet<_> = rows
            .iter()
            .flat_map(|row| row.debt_assets.iter().map(|&asset| (row.protocol, asset)))
            .collect();
        // Bound the work per snapshot even when the RPC is unavailable.
        let deadline = Instant::now() + Duration::from_secs(3);
        for (protocol, market) in debts {
            if Instant::now() >= deadline {
                break;
            }
            // VAI is only recorded, so it does not count as a supported target.
            if market == crate::trial::VAI || self.store.asset_support(protocol, market)?.is_some()
            {
                continue;
            }
            let lookup = async {
                let asset = state.underlying(protocol, market).await?;
                state
                    .read(
                        crate::abi::AAVE_POOL,
                        matcher::getConfigurationCall { asset },
                    )
                    .await
            };
            if let Ok(Ok(config)) = time::timeout(Duration::from_secs(1), lookup).await {
                self.store
                    .save_support(protocol, market, flash_loan_supported(config))?;
            }
        }
        let mut wanted = Vec::new();
        let mut seen = HashSet::new();
        for key in rows
            .iter()
            .flat_map(|row| row.assets.iter().map(|&asset| (row.protocol, asset)))
        {
            if seen.insert(key)
                && failed.get(&key).is_none_or(|&count| count < 3)
                && !self.store.has_symbol(key.0, key.1)?
            {
                wanted.push(key);
            }
        }
        for key in wanted.into_iter().take(10) {
            let call = TokenMetadata::symbolCall {};
            match time::timeout(
                Duration::from_secs(1),
                read(&self.background.public, key.1, block, call),
            )
            .await
            {
                Ok(Ok(symbol)) => self.store.save_symbol(key.0, key.1, &symbol)?,
                _ => *failed.entry(key).or_default() += 1,
            }
        }
        Ok(())
    }

    fn note_price_failure(
        &self,
        prices: &mut PriceWatch,
        (protocol, asset): Key,
        block: u64,
        now: u64,
        permanent: bool,
    ) -> Result<()> {
        if let Some(retry_ms) = prices.note_failure((protocol, asset), now, permanent) {
            self.store
                .record_price_cooldown(protocol, asset, block, now, retry_ms)?;
            log(
                &self.logger,
                "price_cooldown",
                json!({"block": block, "protocol": protocol.as_str(), "asset": asset,
                       "started_ms": now, "retry_ms": retry_ms}),
                None,
            );
        }
        Ok(())
    }

    async fn prices(
        &self,
        block: u64,
        deadline: Instant,
        prices: &mut PriceWatch,
    ) -> Result<(Vec<Key>, usize, usize)> {
        let mut failures = 0;
        let discovery = borrowers::load_market_assets(&self.rpc, block, deadline).await;
        for (protocol, (markets, result)) in PROTOCOLS
            .into_iter()
            .zip(prices.markets.iter_mut().zip(discovery))
        {
            match result {
                Ok(markets_at_block) => *markets = markets_at_block,
                Err(error) => {
                    failures += 1;
                    log(
                        &self.logger,
                        "market_discovery",
                        json!({
                            "block": block, "protocol": protocol.as_str(),
                        }),
                        Some(&error.to_string()),
                    );
                }
            }
        }
        let now = now_ms();
        let assets = prices.assets(now);
        let results = borrowers::load_prices_until(&self.rpc, &assets, block, Some(deadline)).await;
        let selected = assets.len();
        let readings: Vec<_> = assets
            .into_iter()
            .zip(results)
            .map(|(key, result)| {
                let permanent = match &result {
                    Ok(price) => price.is_zero(),
                    Err((_, error)) => [
                        "multicall subcall failed",
                        "execution reverted",
                        "decoding",
                        "buffer overrun",
                    ]
                    .iter()
                    .any(|reason| error.contains(reason)),
                };
                let price = result.ok().filter(|price| !price.is_zero());
                if price.is_none() {
                    failures += 1;
                    self.note_price_failure(prices, key, block, now, permanent)?;
                    log(
                        &self.logger,
                        "price_read",
                        json!({
                            "block": block, "protocol": key.0.as_str(), "asset": key.1,
                        }),
                        Some("oracle price unavailable"),
                    );
                }
                Ok((key, price))
            })
            .collect::<Result<_>>()?;
        let moved = prices.observe(readings.iter().copied());
        prices.observed = Some(history::Batch {
            block,
            observed_ms: now_ms(),
            readings,
        });
        Ok((moved, selected, failures))
    }

    fn candidate(&self, key: Key, screen: &Screen, head: &Head) -> Result<Option<Job>> {
        if judge::tier(screen.health, screen.debt_usd) != Tier::Near || screen.health >= 1.0 {
            self.store.close_opportunity(key.0, key.1, head.number)?;
            trials::record_drop(&self.store, self.trials.recovered(key))?;
            return Ok(None);
        }
        self.store
            .record_eligible(key.0, key.1, head.number, head.received_ms)?;
        let (price, position) = self
            .schedule
            .borrow()
            .versions
            .get(&key)
            .copied()
            .unwrap_or_default();
        Ok(Some(Job {
            key,
            block: head.number,
            received: head.received_ms,
            debt: screen.debt_usd,
            price,
            position,
        }))
    }

    async fn judge_block(
        &self,
        head: &Head,
        deadline: Instant,
        prices: &mut PriceWatch,
    ) -> Result<(Vec<Job>, ReadStats)> {
        let at = now_ms();
        let block = head.number;
        // Price moves only reorder reads once the near tier outgrows one block, so
        // the accounts are chosen first and read while the prices are in flight.
        let (near, count, missed) = {
            let state = self.schedule.borrow();
            let count = state.near.len();
            let remaining = deadline.saturating_duration_since(Instant::now());
            let near = state.hot(near_limit(count, remaining));
            let missed = state.missed(&near);
            (near, count, missed)
        };
        let price_cutoff = price_deadline(Instant::now(), deadline);
        let (priced, (readings, health_ms)) = tokio::join!(
            async {
                let started = Instant::now();
                let result = self.prices(block, price_cutoff, prices).await;
                (result, elapsed_ms(started))
            },
            async {
                let started = Instant::now();
                let readings = borrowers::load_health(&self.rpc, &near, block, deadline).await;
                (readings, elapsed_ms(started))
            },
        );
        let (result, price_ms) = priced;
        let (moved, prices, price_failures) = result?;
        self.schedule
            .borrow_mut()
            .invalidate_prices(&moved, block, at);
        let mut stats = ReadStats {
            price_ms,
            health_ms,
            near: count,
            selected: near.len(),
            missed,
            failed: 0,
            prices,
            price_failures,
        };
        let mut candidates = Vec::new();
        for (key, reading) in near.into_iter().zip(readings) {
            let (debt, assets, dirty) = {
                let mut state = self.schedule.borrow_mut();
                state.rotate(key, now_ms());
                let Some(entry) = state
                    .watch
                    .get(&key)
                    .filter(|entry| entry.tier == Tier::Near)
                else {
                    continue;
                };
                let Some(&(_, debt, _)) = state.readings.get(&key) else {
                    continue;
                };
                (debt, entry.assets.clone(), state.dirty.contains_key(&key))
            };
            let screen = match reading {
                Ok(Health::Aave { health, debt_usd }) => Screen {
                    health,
                    debt_usd,
                    assets,
                    debt_assets: self
                        .schedule
                        .borrow()
                        .debt_assets
                        .get(&key)
                        .cloned()
                        .unwrap_or_default(),
                },
                Ok(Health::Venus {
                    liquidity,
                    shortfall,
                }) => venus_reading(liquidity, shortfall, debt, assets),
                Err((_, error)) => {
                    stats.failed += 1;
                    self.store
                        .record_watch_reason(key.0, key.1, block, "rpc_error")?;
                    self.failed_read(key, block, &error);
                    continue;
                }
            };
            // Clean Aave readings are stored by record below.
            if dirty || key.0 == Protocol::Venus {
                self.schedule.borrow_mut().observe(key, &screen, at);
            }
            if let Some(job) = self.candidate(key, &screen, head)? {
                candidates.push(job);
            }
            if !dirty {
                let mut state = self.schedule.borrow_mut();
                if key.0 == Protocol::Aave {
                    let tier = judge::tier(screen.health, screen.debt_usd);
                    if tier != Tier::Near {
                        record_watch_tier(&self.store, key, block, tier)?;
                    }
                    state.record(key, now_ms(), block, screen);
                } else if screen.health >= 1.10
                    || state
                        .screened_at
                        .get(&key)
                        .is_none_or(|checked| at.saturating_sub(*checked) >= 5_000)
                {
                    state.invalidate(key, block, now_ms());
                }
            }
        }
        self.schedule.borrow_mut().judged = Some((now_ms(), block));
        Ok((candidates, stats))
    }

    fn failed_read(&self, key: Key, block: u64, error: &str) {
        log(
            &self.logger,
            "account_read",
            json!({
                "block": block, "protocol": key.0.as_str(), "borrower": key.1,
            }),
            Some(error),
        );
    }
}

async fn process(
    runtime: &Runtime,
    mut latest: watch::Receiver<Latest>,
    history: tokio::sync::mpsc::Sender<history::Batch>,
) -> Result<()> {
    let mut prices = PriceWatch::default();
    loop {
        latest.changed().await?;
        let (sequence, head) = latest.borrow_and_update().clone().unwrap();
        runtime.claimed.set(sequence);
        runtime.trials.judging(head.number);
        let started = Instant::now();
        let (jobs, stats) = runtime
            .judge_block(
                &head,
                started + Duration::from_millis(BLOCK_MS),
                &mut prices,
            )
            .await?;
        let judge_ms = elapsed_ms(started);
        let trial_ms = 0;
        runtime.record_degraded(&head, stats)?;
        let recv_delay_ms =
            i64::try_from(i128::from(head.received_ms) - i128::from(head.block_time_ms))?;
        runtime
            .store
            .record_block_timing_signed(head.number, recv_delay_ms, judge_ms, trial_ms)?;
        let trial_candidates = jobs.len();
        let ((trial_offered, trial_pending, trial_running), dropped) = runtime.trials.submit(jobs);
        trials::record_drop(&runtime.store, dropped)?;
        if let Some(batch) = prices.observed.take() {
            // History is best effort: never make the judge loop wait for it.
            if history.try_send(batch).is_err() {
                log(
                    &runtime.logger,
                    "price_history",
                    json!({}),
                    Some("batch dropped"),
                );
            }
        }
        let newer_received = latest
            .borrow()
            .as_ref()
            .and_then(|(current, latest)| (*current > sequence).then_some(latest.received_ms));
        log(
            &runtime.logger,
            "block",
            json!({
                "block": head.number, "recv_delay_ms": recv_delay_ms,
                "judge_ms": judge_ms, "price_ms": stats.price_ms, "health_ms": stats.health_ms, "near": stats.near, "selected": stats.selected, "missed": stats.missed, "failed": stats.failed,
                "prices": stats.prices, "price_failures": stats.price_failures,
                "trial_candidates": trial_candidates, "trial_offered": trial_offered,
                "trial_pending": trial_pending, "trial_running": trial_running,
                "finished_ms": now_ms(), "newer_head_received_ms": newer_received,
            }),
            None,
        );
    }
}

async fn persist_usage(runtime: &Runtime, probes: &[(&str, Rpc)]) -> Result<()> {
    let mut timer = time::interval(Duration::from_secs(5));
    timer.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let mut failed_symbols = HashMap::new();
    loop {
        timer.tick().await;
        runtime.publish_near(&mut failed_symbols).await;
        runtime.flush_usage(probes)?;
    }
}

fn ntp_offset(output: &str) -> Option<&str> {
    output.lines().find_map(|line| {
        let (label, value) = line.split_once(':')?;
        let value = value.trim();
        (label.trim() == "Offset" && !value.is_empty()).then_some(value)
    })
}

async fn telemetry(runtime: &Runtime, probes: &[(&str, Rpc)]) -> Result<()> {
    let mut timer = time::interval(Duration::from_secs(600));
    timer.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        let measurements = join_all(probes.iter().map(|(endpoint, rpc)| async move {
            (*endpoint, rpc.call_timed("eth_chainId", json!([])).await)
        }))
        .await;
        for (endpoint, result) in measurements {
            match result {
                Ok((chain, duration)) if chain == "0x38" => {
                    let ms = duration.as_secs_f64() * 1_000.0;
                    runtime.store.record_rtt(endpoint, ms)?;
                    log(
                        &runtime.logger,
                        "rtt",
                        json!({"endpoint": endpoint, "ms": ms}),
                        None,
                    );
                }
                _ => log(
                    &runtime.logger,
                    "rtt",
                    json!({"endpoint": endpoint}),
                    Some("RTT probe failed"),
                ),
            }
        }
        let offset = time::timeout(
            Duration::from_secs(2),
            tokio::process::Command::new("timedatectl")
                .env("LC_ALL", "C")
                .arg("timesync-status")
                .kill_on_drop(true)
                .output(),
        )
        .await;
        let offset = match &offset {
            Ok(Ok(output)) if output.status.success() => std::str::from_utf8(&output.stdout)
                .ok()
                .and_then(ntp_offset),
            _ => None,
        };
        log(
            &runtime.logger,
            "ntp",
            json!({"offset": offset}),
            offset
                .is_none()
                .then_some("NTP offset unavailable; check synchronization on the host"),
        );
        runtime.flush_usage(probes)?;
    }
}

// 09:00 JST is midnight UTC, also the send loss accounting boundary.
const DAY_MS: u64 = 86_400_000;

fn summary(db: &Path, day: u64) -> rusqlite::Result<String> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.query_row(
        "SELECT count(*) FILTER (WHERE status='Success'),
                count(*) FILTER (WHERE status='Reverted'),
                count(*) FILTER (WHERE status IN ('Pending','Unknown')),
                count(*) FILTER (WHERE status='Shadow'),
                coalesce(sum(failed_gas_usd),0)
         FROM sends WHERE created_ms>=? AND created_ms<?",
        [(day * DAY_MS) as i64, ((day + 1) * DAY_MS) as i64],
        |row| {
            Ok(format!(
                "{} UTC success={} failed={} unresolved={} shadow={} failed gas USD={:.2}",
                utc_day(day),
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, f64>(4)?
            ))
        },
    )
}

fn summary_due(last_day: &mut u64, now: u64) -> Option<u64> {
    let day = now / DAY_MS;
    if day <= *last_day {
        return None;
    }
    *last_day = day;
    Some(day - 1)
}

fn check_silence(notifier: &Notifier, now: u64, received: u64) {
    let silence = now.saturating_sub(received);
    if silence > 120_000 {
        notifier.notify(Kind::Silence, &format!("No blocks for {}s", silence / 1000));
    }
}

async fn monitor(notifier: &Notifier, latest: watch::Receiver<Latest>, db: &Path, stop: &Path) {
    if !notifier.enabled() {
        return std::future::pending().await;
    }
    notifier.notify(Kind::Startup, "Bot started");
    let started = now_ms();
    let mut day = started / DAY_MS;
    let mut tick = time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    let mut stopped = false;
    loop {
        tick.tick().await;
        let now = now_ms();
        let received = latest
            .borrow()
            .as_ref()
            .map_or(started, |(_, head)| head.received_ms);
        check_silence(notifier, now, received);
        if let Some(previous) = summary_due(&mut day, now) {
            let path = db.to_owned();
            if let Ok(Ok(text)) =
                tokio::task::spawn_blocking(move || summary(&path, previous)).await
            {
                notifier.notify(Kind::Summary, &text);
            }
        }
        if let Ok(present) = tokio::fs::try_exists(stop).await {
            if present && !stopped {
                notifier.notify(Kind::Stop, "STOP file present");
            }
            stopped = present;
        }
    }
}

pub async fn run(cfg: Config) -> Result<()> {
    run_with_blocks(cfg, None).await
}

#[cfg(unix)]
fn termination_signal() -> std::io::Result<tokio::signal::unix::Signal> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
}

/// Optional feed of observed block numbers for the liquidation matcher. Consumers
/// should fill gaps by number, including when a broadcast receiver reports lag.
pub async fn run_with_blocks(cfg: Config, blocks: Option<broadcast::Sender<u64>>) -> Result<()> {
    crate::send::disarm(&cfg.state_dir)?;
    let logger = Logger::background(&cfg.log_dir, cfg.archive_rpc_url.iter().cloned().collect())?;
    let db = cfg.state_dir.join("bot.sqlite");
    let mut runtime = Runtime::new(&db, logger, cfg.archive_rpc_url.clone())?;
    runtime.head_rpc = cfg
        .head_poll
        .then(|| Rpc::public(vec![PUBLIC_RPC_URLS[0].to_owned()], runtime.logger.clone()));
    let run_id = history::start(&runtime.store, cfg.send)?;
    for protocol in PROTOCOLS {
        runtime
            .store
            .cursor(borrowers::cursor_name(protocol))?
            .context("borrowers need an archive backfill first")?;
    }
    let probes = PUBLIC_RPC_NAMES
        .into_iter()
        .zip(PUBLIC_RPC_URLS.map(|url| Rpc::public(vec![url.to_owned()], runtime.logger.clone())))
        .collect::<Vec<_>>();
    let contracts = Contracts::load(&runtime.rpc, &cfg.out_dir).await?;
    #[cfg(unix)]
    let mut terminate = termination_signal()?;
    let notifier = Notifier::start(cfg.webhook);
    let stop_file = cfg.state_dir.join("STOP");
    let mut sender = match cfg.send.0 {
        crate::send::SendMode::Off => None,
        crate::send::SendMode::Live => Some(
            crate::send::Sender::live(
                cfg.live.context("live requires explicit SEND_MODE=live")?,
                &db,
                &stop_file,
                cfg.send.1,
                notifier.clone(),
            )
            .await?,
        ),
        crate::send::SendMode::Shadow => Some(
            crate::send::Sender::shadow(&db, &stop_file, cfg.send.1)?
                .with_notifier(notifier.clone()),
        ),
        crate::send::SendMode::Fork => anyhow::bail!("fork is test-only"),
    };
    if let Some(sender) = &mut sender {
        sender.logger = runtime.logger.clone();
    }
    runtime.store.connection().execute(
        "INSERT OR REPLACE INTO send_runtime VALUES(1,?)",
        [cfg.send.0.as_str()],
    )?;
    tokio::spawn(crate::backup::daily(
        cfg.state_dir.clone(),
        runtime.logger.clone(),
        notifier.clone(),
    ));
    let (send, latest) = watch::channel(None);
    let (stop_matcher, matcher_stop) = watch::channel(false);
    let mut ingestion = tokio::task::spawn_blocking({
        let (db, logger, url, latest) = (
            db.clone(),
            runtime.logger.clone(),
            cfg.archive_rpc_url.clone(),
            latest.clone(),
        );
        let mut stop = matcher_stop.clone();
        let handle = tokio::runtime::Handle::current();
        move || {
            handle.block_on(async {
                tokio::select! {
                    result = matcher::ingest(&db, logger, url, latest) => result,
                    _ = stop.changed() => Ok(()),
                }
            })
        }
    });
    let mut resolver = cfg.archive_rpc_url.map(|url| tokio::task::spawn_blocking({
        let (db, logger, contracts) = (db.clone(), runtime.logger.clone(), contracts.clone());
        let mut stop = matcher_stop;
        let active_trial_block = runtime.trials.active.clone();
        let handle = tokio::runtime::Handle::current();
        move || handle.block_on(async {
            tokio::select! {
                result = matcher::resolve_loop(&db, logger, url, &contracts, &active_trial_block) => result,
                _ = stop.changed() => Ok(()),
            }
        })
    }));
    let mut trial_worker = tokio::task::spawn_blocking({
        let (db, logger, rpc, contracts, queue) = (
            db.clone(),
            runtime.logger.clone(),
            runtime.trial_rpc.clone(),
            contracts.clone(),
            runtime.trials.clone(),
        );
        let latest = latest.clone();
        let mut stop = stop_matcher.subscribe();
        let handle = tokio::runtime::Handle::current();
        move || {
            handle.block_on(async {
                tokio::select! {
                    result = trials::run(&db, &rpc, &logger, &contracts, &queue, sender.as_ref(), &latest) => result,
                    _ = stop.changed() => Ok(()),
                }
            })
        }
    });
    let final_head = latest.clone();
    let (history_tx, history_rx) = tokio::sync::mpsc::channel(32);
    let db_history = db.clone();
    let history_logger = runtime.logger.clone();
    let writer = tokio::task::spawn_blocking(move || {
        history::write(&db_history, history_rx, &history_logger);
    });
    log(
        &runtime.logger,
        "start",
        json!({"head_poll": cfg.head_poll}),
        None,
    );
    // Capture both hints before receive_heads closes opportunities or publish_near
    // replaces the prior run’s accounts. Only the full borrower scan runs concurrently.
    let started = Instant::now();
    let hints = initial::Hints::capture(&runtime.store);
    let outcome = tokio::select! {
        _ = monitor(&notifier, final_head.clone(), &db, &stop_file) => Ok(()),
        result = async { tokio::try_join!(
            receive_heads(&runtime, send, blocks),
            process(&runtime, latest.clone(), history_tx),
            persist_usage(&runtime, &probes),
            crate::nodereal::poll(&runtime.store, &runtime.logger, cfg.nodereal_account_api_key.as_deref()),
            follow(&runtime, Protocol::Venus, latest.clone()),
            follow(&runtime, Protocol::Aave, latest.clone()),
            sweep(&runtime, &db, latest, hints, started),
            telemetry(&runtime, &probes),
        ) } => result.map(|_| ()),
        result = &mut trial_worker => result.map_err(Into::into).and_then(|result| result),
        result = &mut ingestion => result.map_err(Into::into).and_then(|result| result),
        result = async {
            match resolver.as_mut() {
                Some(task) => task.await,
                None => std::future::pending().await,
            }
        } => result.map_err(Into::into).and_then(|result| result),
        result = async {
            #[cfg(unix)]
            tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                _ = terminate.recv() => Ok(()),
            }
            #[cfg(not(unix))]
            tokio::signal::ctrl_c().await
        } => result.map_err(Into::into),
    };
    let _ = stop_matcher.send(true);
    writer.await?;
    if !runtime.warmed.get()
        && let Some((_, head)) = final_head.borrow().as_ref()
    {
        runtime.warmup_gap(head.number, now_ms())?;
    }
    runtime.flush_usage(&probes)?;
    log(
        &runtime.logger,
        "stop",
        json!({}),
        outcome.as_ref().err().map(ToString::to_string).as_deref(),
    );
    outcome?;
    history::stop(&runtime.store, run_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::B256;

    #[tokio::test]
    async fn startup_revokes_old_arm_before_backfill_checks() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("startup-arm-{}", std::process::id()));
        crate::send::arm(&dir, 1)?;
        let cfg = Config {
            state_dir: dir.clone(),
            log_dir: dir.join("logs"),
            out_dir: dir.join("out"),
            send: (crate::send::SendMode::Live, crate::send::Limits::default()),
            live: None,
            webhook: None,
            head_poll: false,
            archive_rpc_url: None,
            nodereal_account_api_key: None,
        };
        assert!(run(cfg).await.is_err());
        assert!(!dir.join("ARMED").try_exists()?);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn watchdog_and_jst_summary_boundaries() {
        let (notifier, mut alerts) = Notifier::capture();
        check_silence(&notifier, 121_000, 1000);
        assert!(alerts.try_recv().is_err());
        check_silence(&notifier, 121_001, 1000);
        assert_eq!(alerts.try_recv().unwrap().0, Kind::Silence);
        let mut day = 1;
        assert_eq!(summary_due(&mut day, 2 * DAY_MS - 1), None);
        assert_eq!(summary_due(&mut day, 2 * DAY_MS), Some(1));
        assert_eq!(summary_due(&mut day, 2 * DAY_MS + 1), None);
        assert_eq!(summary_due(&mut day, 3 * DAY_MS + 1), Some(2));
    }

    #[test]
    fn summary_counts_only_the_completed_day() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("notify-summary-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("test.sqlite");
        let db = rusqlite::Connection::open(&path)?;
        db.execute_batch(
            "CREATE TABLE sends(created_ms INTEGER, status TEXT, failed_gas_usd REAL);
            INSERT INTO sends VALUES (86399999,'Success',NULL),(86400000,'Success',NULL),
            (86400001,'Reverted',1.25),(86400002,'Unknown',NULL),(86400003,'Shadow',NULL),
            (172800000,'Reverted',3.5);",
        )?;
        assert_eq!(
            summary(&path, 1)?,
            "1970-01-02 UTC success=1 failed=1 unresolved=1 shadow=1 failed gas USD=1.25"
        );
        drop(db);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_signal_handles_sigterm() {
        const CHILD: &str = "BOT_SIGTERM_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "watch::tests::shutdown_signal_handles_sigterm"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            return;
        }
        let mut terminate = termination_signal().unwrap();
        let mut send = tokio::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .spawn()
            .unwrap();
        let (status, received) = tokio::join!(
            send.wait(),
            time::timeout(Duration::from_secs(2), terminate.recv()),
        );
        assert!(status.unwrap().success());
        received.unwrap().unwrap();
    }

    fn head(number: u64, received_ms: u64) -> Head {
        Head {
            number,
            hash: B256::ZERO,
            block_time_ms: received_ms,
            received_ms,
        }
    }

    #[test]
    fn only_the_latest_head_is_processed() {
        let (send, mut receive) = tokio::sync::watch::channel(None);
        let mut tracker = HeadTracker::default();
        assert_eq!(tracker.on_head(&head(100, 1000)), HeadEvent::Process);
        send.send_replace(Some((1, head(100, 1000))));
        receive.borrow_and_update();
        for number in 101..=103 {
            assert_eq!(
                tracker.on_head(&head(number, 1000 + number)),
                HeadEvent::Process
            );
            send.send_replace(Some((number - 99, head(number, 1000 + number))));
        }
        let (sequence, latest) = receive.borrow_and_update().clone().unwrap();
        assert_eq!(latest.number, 103);
        assert_eq!(skipped(1, sequence), Some(HeadEvent::Skipped(2)));
        assert!(!receive.has_changed().unwrap());
    }

    #[test]
    fn missing_numbers_are_a_gap() {
        let mut tracker = HeadTracker::default();
        assert_eq!(tracker.on_head(&head(100, 1000)), HeadEvent::Process);
        assert_eq!(
            tracker.on_head(&head(105, 2000)),
            HeadEvent::Gap { from: 101, to: 104 }
        );
        assert_eq!(tracker.on_head(&head(104, 2100)), HeadEvent::Stale);
    }

    #[test]
    fn silence_of_five_seconds_is_a_stall() {
        let mut tracker = HeadTracker::default();
        let t0 = 1000;
        tracker.on_head(&head(100, t0));
        assert!(!tracker.stalled(t0 + 4_999));
        assert!(tracker.stalled(t0 + 5_000));
    }

    #[test]
    fn flash_loans_require_active_unpaused_and_enabled_reserves() {
        let active = U256::from(1_u64 << 56);
        let paused = U256::from(1_u64 << 60);
        let enabled = U256::from(1_u64 << 63);
        assert!(flash_loan_supported(active | enabled));
        assert!(!flash_loan_supported(active | paused | enabled));
        assert!(!flash_loan_supported(enabled));
        assert!(!flash_loan_supported(active));
    }

    #[test]
    fn near_rows_follow_the_latest_reading_of_near_accounts() {
        let mut schedule = Schedule::default();
        let key = (Protocol::Venus, Address::with_last_byte(1));
        let screen = |health, debt_usd| Screen {
            health,
            debt_usd,
            assets: vec![Address::with_last_byte(2)],
            debt_assets: Vec::new(),
        };
        let mut full = screen(1.05, 900.0);
        full.debt_assets = full.assets.clone();
        schedule.record(key, 100, 10, full);
        schedule.observe(key, &screen(1.02, 900.0), 200);
        let rows = schedule.near_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].health, rows[0].checked_ms), (1.02, 200));
        assert_eq!(rows[0].assets, vec![Address::with_last_byte(2)]);
        assert_eq!(rows[0].debt_assets, rows[0].assets);
        for hidden in [
            screen(f64::NAN, 900.0),
            screen(1.2, 900.0),
            screen(1.02, 19.99),
        ] {
            schedule.observe(key, &hidden, 300);
            assert!(schedule.near_rows().is_empty());
        }
        schedule.record(key, 400, 11, screen(1.3, 900.0));
        assert!(schedule.near_rows().is_empty());
    }

    #[test]
    fn price_moves_and_borrows_requeue_ignored_accounts() {
        let mut schedule = Schedule::default();
        let borrower = (Protocol::Venus, Address::with_last_byte(1));
        let asset = Address::with_last_byte(2);
        schedule.record(
            borrower,
            100,
            10,
            Screen {
                health: 1.2,
                debt_usd: 19.99,
                assets: vec![asset],
                debt_assets: Vec::new(),
            },
        );
        schedule.invalidate_prices(&[(Protocol::Aave, asset)], 11, 200);
        assert!(
            schedule
                .background_batch(200, &mut std::iter::empty())
                .is_empty()
        );
        schedule.invalidate_prices(&[(Protocol::Venus, asset)], 11, 200);
        assert_eq!(
            schedule.background_batch(200, &mut std::iter::empty()),
            vec![borrower]
        );

        schedule.invalidate(borrower, 12, 201);
        schedule.record(
            borrower,
            200,
            11,
            Screen {
                health: 0.99,
                debt_usd: 510.0,
                assets: vec![asset],
                debt_assets: Vec::new(),
            },
        );
        assert_eq!(
            schedule.background_batch(201, &mut std::iter::empty()),
            vec![borrower]
        );
        schedule.record(
            borrower,
            201,
            12,
            Screen {
                health: 0.99,
                debt_usd: 510.0,
                assets: vec![asset],
                debt_assets: Vec::new(),
            },
        );
        assert_eq!(schedule.hot(1), vec![borrower]);
    }

    #[test]
    fn far_rechecks_stay_out_of_the_hot_path() {
        let mut schedule = Schedule::default();
        let borrower = (Protocol::Aave, Address::with_last_byte(1));
        schedule.record(
            borrower,
            1000,
            10,
            Screen {
                health: 1.3,
                debt_usd: 500.0,
                assets: Vec::new(),
                debt_assets: Vec::new(),
            },
        );
        let due = 301_000 + judge::far_jitter(borrower.1);
        assert_eq!(schedule.far.first(), Some(&(due, borrower)));
        assert!(schedule.hot(1).is_empty());
        schedule.invalidate(borrower, 11, due);
        assert!(schedule.far.is_empty());
        assert_eq!(
            schedule.background_batch(due, &mut std::iter::empty()),
            vec![borrower]
        );
    }

    #[test]
    fn parses_signed_ntp_offset() {
        assert_eq!(
            ntp_offset("Server: test\n  Offset: -854us\n"),
            Some("-854us")
        );
        assert_eq!(ntp_offset("Server: test\nDelay: 3ms"), None);
    }

    #[test]
    fn startup_keys_wait_for_background_and_do_not_consume_near_slots() {
        let mut schedule = Schedule::default();
        let near = (Protocol::Venus, Address::with_last_byte(1));
        let startup = (Protocol::Venus, Address::with_last_byte(2));
        schedule.record(
            near,
            100,
            10,
            Screen {
                health: 1.01,
                debt_usd: 600.0,
                assets: Vec::new(),
                debt_assets: Vec::new(),
            },
        );
        assert_eq!(
            schedule.background_batch(100, &mut [startup, near].into_iter()),
            vec![startup]
        );
        assert_eq!(schedule.hot(1), vec![near]);
    }

    #[test]
    fn venus_health_uses_cached_debt_and_zero_debt_is_known_ignored() {
        let mut schedule = Schedule::default();
        let borrower = (Protocol::Venus, Address::with_last_byte(1));
        let usd = U256::from(10u64.pow(18));
        let asset = Address::with_last_byte(2);
        let reading = venus_reading(usd * U256::from(40), U256::ZERO, 500.0, vec![asset]);
        assert!((reading.health - 1.08).abs() < 1e-9);
        schedule.record(borrower, 100, 10, reading);
        assert_eq!(schedule.readings[&borrower].1, 500.0);

        let no_debt = venus_reading(U256::ZERO, U256::ZERO, 0.0, vec![asset]);
        schedule.record(borrower, 200, 11, no_debt);
        assert_eq!(schedule.watch[&borrower].tier, Tier::Ignored);
        assert!(!schedule.watch[&borrower].unknown);
    }

    #[test]
    fn zero_debt_removes_existing_asset_dependencies() {
        let mut schedule = Schedule::default();
        for protocol in PROTOCOLS {
            let asset = Address::with_last_byte(2);
            let key = (protocol, Address::with_last_byte(1));
            schedule.record(
                key,
                10,
                1,
                Screen {
                    debt_usd: 500.0,
                    health: 1.0,
                    assets: vec![asset],
                    debt_assets: Vec::new(),
                },
            );
            schedule.record(
                key,
                20,
                2,
                Screen {
                    debt_usd: 0.0,
                    health: f64::INFINITY,
                    assets: vec![asset],
                    debt_assets: Vec::new(),
                },
            );
            assert!(schedule.watch[&key].assets.is_empty());
            schedule.invalidate_prices(&[(protocol, asset)], 3, 30);
            assert!(
                schedule
                    .background_batch(30, &mut std::iter::empty())
                    .is_empty()
            );
        }
    }

    #[test]
    fn missed_prices_stay_pending_and_keep_protocol_baselines() {
        let mut prices = PriceWatch::default();
        let asset = Address::with_last_byte(1);
        prices.markets = [vec![asset], vec![asset]];
        let [venus, aave] = PROTOCOLS.map(|protocol| (protocol, asset));
        assert!(
            prices
                .observe([
                    (venus, Some(U256::from(1000))),
                    (aave, Some(U256::from(1000)))
                ])
                .is_empty()
        );
        assert_eq!(
            prices.observe([(venus, Some(U256::from(1001))), (aave, None)]),
            vec![venus]
        );
        assert_eq!(prices.assets(0), vec![aave, venus]);
        assert_eq!(
            prices.observe([
                (aave, Some(U256::from(1001))),
                (venus, Some(U256::from(1001)))
            ]),
            vec![aave]
        );
        assert!(prices.pending.is_empty());
    }

    #[test]
    fn background_rpc_cannot_take_the_hot_multicall_slots() {
        let logger = Logger::new(
            &std::env::temp_dir().join("task7-background-slots"),
            Vec::new(),
        );
        let runtime = Runtime::new(Path::new(":memory:"), logger, None).unwrap();
        let background = &runtime.background.public.multicall_slots;
        let slots = borrowers::multicall::MAX_CONCURRENT as u32;
        let _all = background.try_acquire_many(slots).unwrap();
        assert!(background.try_acquire().is_err());
        assert!(runtime.rpc.multicall_slots.try_acquire_many(slots).is_ok());
    }

    #[tokio::test]
    async fn judge_reads_prices_and_accounts_concurrently() -> Result<()> {
        let logger = Logger::new(&std::env::temp_dir().join("judge-concurrent"), Vec::new());
        let mut runtime = Runtime::new(Path::new(":memory:"), logger.clone(), None)?;
        let starts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = starts.clone();
        runtime.rpc = Rpc::fake_async(logger, move |_| {
            seen.lock().unwrap().push(Instant::now());
            async {
                time::sleep(Duration::from_millis(80)).await;
                json!({"jsonrpc": "2.0", "error": {"code": -32000, "message": "unavailable"}})
            }
        });
        let key = (Protocol::Venus, Address::with_last_byte(1));
        runtime.schedule.borrow_mut().record(
            key,
            now_ms(),
            41,
            Screen {
                health: 1.05,
                debt_usd: 600.0,
                assets: vec![],
                debt_assets: Vec::new(),
            },
        );
        let (_, stats) = runtime
            .judge_block(
                &head(42, now_ms()),
                Instant::now() + Duration::from_secs(1),
                &mut PriceWatch::default(),
            )
            .await?;
        let starts = starts.lock().unwrap();
        assert!(starts.len() >= 2);
        assert!(starts[1] - starts[0] < Duration::from_millis(40));
        assert!(stats.price_ms >= 80 && stats.health_ms >= 80);
        Ok(())
    }

    #[tokio::test]
    async fn judge_uses_only_public_rpc_even_when_archive_is_configured() {
        let logger = Logger::new(&std::env::temp_dir().join("task7-judge-rpc"), Vec::new());
        let mut runtime = Runtime::new(Path::new(":memory:"), logger.clone(), None).unwrap();
        runtime.background.archive = Some(Rpc::fake(logger.clone(), |_| {
            panic!("archive on block path")
        }));
        runtime.background.public =
            Rpc::fake(logger.clone(), |_| panic!("background RPC on block path"));
        runtime.rpc = Rpc::fake(logger, |request| {
            assert_eq!(request["method"], "eth_call");
            assert_eq!(request["params"][1], "0x2a");
            json!({"jsonrpc": "2.0", "error": {"code": -32000, "message": "unavailable"}})
        });
        let accounts = runtime
            .judge_block(
                &head(42, now_ms()),
                Instant::now() + Duration::from_secs(1),
                &mut PriceWatch::default(),
            )
            .await
            .unwrap();
        assert!(accounts.0.is_empty());
        assert_eq!(runtime.rpc.usage(), vec![("eth_call".to_owned(), 1)]);
    }

    #[test]
    fn large_debts_lead_even_when_small_accounts_are_older() {
        let mut schedule = Schedule::default();
        for n in 1..=10 {
            let key = (Protocol::Aave, Address::with_last_byte(n));
            schedule.record(
                key,
                n.into(),
                1,
                Screen {
                    health: 1.01,
                    debt_usd: if n == 10 { 600. } else { 20. * f64::from(n) },
                    assets: Vec::new(),
                    debt_assets: Vec::new(),
                },
            );
        }
        assert_eq!(schedule.hot(1)[0].1, Address::with_last_byte(10));
        assert!(
            schedule
                .hot(8)
                .contains(&(Protocol::Aave, Address::with_last_byte(1)))
        );
    }

    #[test]
    fn rotating_failed_near_reads_moves_them_back_without_leaking_far_entries() {
        let mut schedule = Schedule::default();
        let [first, second, far] =
            [1, 2, 3].map(|id| (Protocol::Venus, Address::with_last_byte(id)));
        for (key, health) in [(first, 1.0), (second, 1.0), (far, 1.3)] {
            schedule.record(
                key,
                1,
                1,
                Screen {
                    health,
                    debt_usd: 700.0,
                    assets: Vec::new(),
                    debt_assets: Vec::new(),
                },
            );
        }
        assert_eq!(schedule.hot(1), vec![first]);
        schedule.rotate(first, 2);
        schedule.rotate(far, 2);
        assert_eq!(schedule.hot(2), vec![second, first]);
        assert!(!schedule.readings.contains_key(&far));
    }

    #[test]
    fn health_keeps_a_budget_and_selects_only_what_fits() {
        let now = Instant::now();
        let deadline = now + Duration::from_millis(450);
        assert!(deadline - price_deadline(now, deadline) >= Duration::from_millis(225));
        let aged = now + Duration::from_millis(250);
        assert_eq!(
            price_deadline(aged, deadline),
            deadline - Duration::from_millis(225)
        );
        assert_eq!(near_limit(17, Duration::from_millis(330)), 17);
        assert_eq!(near_limit(900, Duration::from_millis(330)), 750);
        assert_eq!(near_limit(354, Duration::from_millis(225)), 354);
        assert_eq!(near_limit(500, Duration::ZERO), 0);
    }

    #[test]
    fn price_moves_skip_dust_and_prioritize_larger_eligible_accounts() {
        let mut schedule = Schedule::default();
        let asset = Address::with_last_byte(42);
        let [dust, close, safer, urgent] =
            [1, 2, 3, 4].map(|id| (Protocol::Aave, Address::with_last_byte(id)));
        for (key, debt_usd, health) in [
            (dust, 15.9, 0.8),
            (close, 16.0, 0.7),
            (safer, 100.0, 0.8),
            (urgent, 500.0, 0.9),
        ] {
            schedule.record(
                key,
                1,
                1,
                Screen {
                    health,
                    debt_usd,
                    assets: vec![asset],
                    debt_assets: Vec::new(),
                },
            );
        }
        schedule.invalidate_prices(&[(Protocol::Aave, asset)], 2, 2);
        assert!(!schedule.dirty.contains_key(&dust));
        assert_eq!(
            schedule.background_batch(2, &mut std::iter::empty()),
            vec![urgent, safer, close]
        );
        assert_eq!(schedule.hot(10), vec![urgent, safer]);
    }

    #[test]
    fn overload_keeps_large_debts_every_block_and_rotates_small_ones() {
        let mut schedule = Schedule::default();
        let keys: Vec<_> = (1..=10)
            .map(|id| (Protocol::Aave, Address::with_last_byte(id)))
            .collect();
        // Two large debts, checked most recently, and eight small ones.
        for (i, &key) in keys.iter().enumerate() {
            let debt_usd = if i < 2 { 600.0 } else { 100.0 };
            let at = if i < 2 { 100 } else { i as u64 };
            schedule.record(
                key,
                1,
                at,
                Screen {
                    health: 1.01,
                    debt_usd,
                    assets: Vec::new(),
                    debt_assets: Vec::new(),
                },
            );
        }
        let first = schedule.hot(4);
        assert!(first.contains(&keys[0]) && first.contains(&keys[1]));
        assert_eq!(&first[2..], &[keys[2], keys[3]]);
        assert_eq!(schedule.missed(&first), 0);
        for &key in &first {
            schedule.rotate(key, 200);
        }
        assert_eq!(&schedule.hot(4)[2..], &[keys[4], keys[5]]);
        assert_eq!(schedule.missed(&schedule.hot(1)), 1);
    }

    #[test]
    fn restart_warmup_skipped_degraded_and_follower_gaps_keep_exact_ranges() {
        let dir = std::env::temp_dir().join(format!("task7-gaps-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("bot.sqlite");
        let runtime = Runtime::new(&db, Logger::new(&dir, vec![]), None).unwrap();
        runtime.store.record_block_timing(9, 0, 0, 0).unwrap();
        runtime
            .store
            .record_eligible(Protocol::Venus, Address::ZERO, 9, 100)
            .unwrap();
        let started = now_ms();
        runtime.start_head(&head(12, started)).unwrap();
        assert!(skipped_block(3, 2));
        assert!(!skipped_block(3, 3));
        runtime
            .record_skipped(&head(13, started + 1), started + 2)
            .unwrap();
        runtime
            .record_degraded(
                &head(15, started + 3),
                ReadStats {
                    price_ms: 0,
                    health_ms: 0,
                    near: 20,
                    selected: 10,
                    missed: 10,
                    failed: 8,
                    prices: 2,
                    price_failures: 0,
                },
            )
            .unwrap();
        runtime.warmup_gap(16, started + 4).unwrap();
        let mut lag = 0;
        runtime
            .follower_gap(Protocol::Venus, 100, 131, &mut lag)
            .unwrap();
        runtime
            .follower_gap(Protocol::Venus, 100, 132, &mut lag)
            .unwrap();
        runtime
            .follower_gap(Protocol::Venus, 100, 133, &mut lag)
            .unwrap();
        let conn = rusqlite::Connection::open(&db).unwrap();
        let gaps: Vec<_> = conn
            .prepare("SELECT reason, from_block, to_block FROM gaps ORDER BY rowid")
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            gaps,
            [
                ("restart".into(), 10, 11),
                ("warmup".into(), 12, 16),
                ("skipped_heads".into(), 13, 13),
                ("judge_degraded".into(), 15, 15),
                ("borrow_follower_lag".into(), 101, 132),
            ]
        );
        let closed: i64 = conn
            .query_row("SELECT closed_block FROM opportunities", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(closed, 10);
        drop(conn);
        drop(runtime);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn follower_waits_for_ten_blocks_and_caps_catch_up() {
        assert_eq!(follow_range(100, 99), None);
        assert_eq!(follow_range(100, 109), None);
        assert_eq!(follow_range(100, 110), Some((98, 110)));
        assert_eq!(follow_range(100, 150), Some((98, 120)));
    }

    #[tokio::test]
    async fn archive_retries_end_and_overlap_finds_only_new_events() {
        let mut attempts = 0;
        assert!(
            retry_archive(Duration::ZERO, async || {
                attempts += 1;
                anyhow::bail!("offline");
            })
            .await
            .is_err()
        );
        assert_eq!(attempts, 3);
        let borrower = Address::with_last_byte(1);
        let mut seen = HashSet::new();
        assert_eq!(
            new_borrows(&mut seen, vec![(99, borrower)], 100),
            vec![(99, borrower)]
        );
        assert_eq!(
            new_borrows(
                &mut seen,
                vec![(99, borrower), (100, borrower), (101, borrower)],
                101
            ),
            vec![(100, borrower), (101, borrower)]
        );
    }

    #[test]
    fn entering_price_cooldown_is_logged_and_persisted() {
        let dir = std::env::temp_dir().join(format!("task9-price-cooldown-{}", std::process::id()));
        let runtime =
            Runtime::new(Path::new(":memory:"), Logger::new(&dir, Vec::new()), None).unwrap();
        let key = (Protocol::Aave, Address::with_last_byte(15));
        let mut prices = PriceWatch::default();
        for now in 1..=3 {
            runtime
                .note_price_failure(&mut prices, key, 12, now, true)
                .unwrap();
        }
        let saved: (String, Vec<u8>, i64, i64, i64) = runtime
            .store
            .connection()
            .query_row(
                "SELECT protocol, asset, block, started_ms, retry_ms FROM price_cooldowns",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(saved, ("Aave".into(), key.1.to_vec(), 12, 3, 300_003));
        let logs: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .flat_map(|path| {
                std::fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0]["action"], "price_cooldown");
        assert_eq!(logs[0]["input"]["retry_ms"], 300_003);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn unavailable_price_cools_down_and_recovers_without_losing_baseline() {
        let mut prices = PriceWatch::default();
        let bad = (Protocol::Aave, Address::with_last_byte(15));
        let healthy = (Protocol::Aave, Address::with_last_byte(16));
        prices.markets[1] = vec![bad.1, healthy.1];
        prices.observe([(bad, Some(U256::from(1000)))]);
        for now in 1..=3 {
            assert_eq!(prices.assets(now)[0], bad);
            prices.note_failure(bad, now, true);
            prices.observe([(bad, None)]);
        }
        assert_eq!(prices.assets(300_002), vec![healthy]);
        assert_eq!(prices.assets(300_003), vec![bad, healthy]);
        prices.note_failure(bad, 300_003, false);
        assert_eq!(prices.assets(300_004), vec![healthy]);
        assert_eq!(prices.observe([(bad, Some(U256::from(1001)))]), vec![bad]);
        assert_eq!(prices.assets(600_003), vec![bad, healthy]);
        for now in 600_004..600_009 {
            prices.note_failure(healthy, now, false);
        }
        assert!(prices.assets(600_010).contains(&healthy));
    }
}
