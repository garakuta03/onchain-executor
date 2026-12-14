use crate::{
    abi::Contracts,
    borrowers::{self, Health, Screen},
    config::{Config, PUBLIC_RPC_NAMES, PUBLIC_RPC_URLS, WS_URL},
    judge::{self, Tier, WatchEntry, WatchList},
    log::{Logger, utc_day},
    matcher,
    rpc::{Head, Rpc, subscribe_observed},
    store::{Protocol, Store},
    trial::{At, TrialCache, trial},
};
use alloy::primitives::{Address, U256};
use anyhow::{Context, Result};
use futures_util::{StreamExt, future::join_all};
use serde_json::json;
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet},
    path::Path,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{broadcast, watch},
    time::{self, Instant},
};

const BLOCK_MS: u64 = 450;
const STALL_MS: u64 = 5_000;
const BATCH: usize = 150;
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

async fn receive_heads(
    runtime: &Runtime,
    latest: watch::Sender<Latest>,
    blocks: Option<broadcast::Sender<u64>>,
) -> Result<()> {
    let store = &runtime.store;
    let logger = &runtime.logger;
    let mut tracker = HeadTracker::default();
    let mut sequence = 0;
    let mut backoff = Duration::from_secs(1);
    let mut outage = None;
    loop {
        let started = now_ms();
        let disconnect = {
            let stream = subscribe_observed(WS_URL, "newHeads", || {
                runtime.rpc.count_request("eth_subscribe")
            });
            tokio::pin!(stream);
            let mut deadline = Instant::now() + Duration::from_millis(STALL_MS);
            loop {
                let value = match time::timeout_at(deadline, stream.next()).await {
                    Ok(Some(Ok(value))) => value,
                    Ok(Some(Err(error))) => break error.to_string(),
                    Ok(None) => break "subscription ended".into(),
                    Err(_) => break "head silence for five seconds".into(),
                };
                let head = match Head::parse(&value, now_ms()) {
                    Ok(head) => head,
                    Err(error) => {
                        log(logger, "invalid_head", json!({}), Some(&error.to_string()));
                        continue;
                    }
                };
                let previous = tracker.last;
                match tracker.on_head(&head) {
                    HeadEvent::Stale => continue,
                    HeadEvent::Gap { from, to } => {
                        store.record_gap(
                            previous.unwrap().1,
                            head.received_ms,
                            from,
                            to,
                            "missing_heads",
                        )?;
                        log(
                            logger,
                            "missing_heads",
                            json!({"from": from, "to": to}),
                            None,
                        );
                    }
                    _ => {}
                }
                if let Some(from) = outage.take() {
                    store.record_gap(
                        from,
                        head.received_ms.max(from),
                        None,
                        None,
                        "head_disconnect",
                    )?;
                }
                deadline = Instant::now() + Duration::from_millis(STALL_MS);
                backoff = Duration::from_secs(1);
                sequence += 1;
                log(
                    logger,
                    "head",
                    json!({
                        "block": head.number, "recv_delay_ms":
                        i128::from(head.received_ms) - i128::from(head.block_time_ms),
                    }),
                    None,
                );
                if let Some(blocks) = &blocks {
                    let _ = blocks.send(head.number);
                }
                latest.send_replace(Some((sequence, head)));
            }
        };
        let detected = now_ms();
        let from = outage.unwrap_or_else(|| tracker.last.map_or(started, |(_, received)| received));
        store.record_gap(from.min(detected), detected, None, None, "head_disconnect")?;
        outage = Some(detected);
        log(
            logger,
            "head_disconnect",
            json!({"retry_ms": backoff.as_millis()}),
            Some(&disconnect),
        );
        time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

#[derive(Default)]
struct Schedule {
    watch: WatchList,
    debt: HashMap<Key, f64>,
    by_asset: HashMap<Key, HashSet<Key>>,
    near: BTreeSet<(u64, Key)>,
    urgent: BTreeSet<(u64, Key)>,
    urgent_near: BTreeSet<(u64, Key)>,
    dirty: HashMap<Key, (u64, u64)>,
    far: BTreeSet<(u64, Key)>,
    far_at: HashMap<Key, u64>,
}

impl Schedule {
    fn invalidate(&mut self, key: Key, block: u64, at: u64) {
        if let Some((required, _)) = self.dirty.get_mut(&key) {
            *required = (*required).max(block);
        } else {
            if let Some(old) = self.far_at.remove(&key) {
                self.far.remove(&(old, key));
            }
            self.dirty.insert(key, (block, at));
            if self
                .watch
                .get(&key)
                .is_some_and(|entry| entry.tier == Tier::Near)
            {
                self.urgent_near.insert((at, key));
            } else {
                self.urgent.insert((at, key));
            }
            if let Some(entry) = self.watch.get_mut(&key) {
                self.near.remove(&(entry.last_checked_ms, key));
                entry.unknown = true;
            }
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
            self.invalidate(key, block, at);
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
            self.urgent.remove(&(queued, key));
            self.urgent_near.remove(&(queued, key));
        }
        if screen.debt_usd == 0.0 {
            screen.assets.clear();
        }
        let entry = self.watch.entry(key).or_insert(WatchEntry {
            tier: Tier::Ignored,
            last_checked_ms: 0,
            assets: Vec::new(),
            unknown: false,
        });
        self.near.remove(&(entry.last_checked_ms, key));
        if let Some(old) = self.far_at.remove(&key) {
            self.far.remove(&(old, key));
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
        entry.record_health(at, Some((screen.health, screen.debt_usd)));
        match entry.tier {
            Tier::Near => {
                self.debt.insert(key, screen.debt_usd);
                self.near.insert((at, key));
            }
            Tier::Far => {
                self.debt.remove(&key);
                self.schedule_far(key, at + 300_000 + judge::far_jitter(key.1));
            }
            Tier::Ignored => {
                self.debt.remove(&key);
            }
        }
    }

    fn background_batch(&self, at: u64, initial: &mut impl Iterator<Item = Key>) -> Vec<Key> {
        let mut due = self
            .far
            .iter()
            .take_while(|&&(due, _)| due <= at)
            .map(|&(_, key)| key);
        let mut keys: Vec<_> = due.by_ref().take(BATCH / 2).collect();
        keys.extend(
            initial
                .take(BATCH - keys.len())
                .filter(|key| !self.watch.contains_key(key) && !self.dirty.contains_key(key)),
        );
        keys.extend(due.take(BATCH - keys.len()));
        keys
    }

    fn hot(&self, at: u64) -> (Vec<Key>, Vec<Key>) {
        let pending = WatchEntry {
            tier: Tier::Ignored,
            last_checked_ms: 0,
            assets: Vec::new(),
            unknown: true,
        };
        let selected = self
            .near
            .iter()
            .take(3 * BATCH)
            .chain(self.urgent_near.iter().take(BATCH))
            .chain(self.urgent.iter().take(BATCH))
            .map(|(_, key)| (key, self.watch.get(key).unwrap_or(&pending)));
        judge::due(at, selected, &[])
            .into_iter()
            .partition(|key| !self.dirty.contains_key(key))
    }

    fn rotate(&mut self, key: Key, at: u64) {
        if let Some(dirty) = self.dirty.get_mut(&key) {
            let queue = if self.urgent_near.remove(&(dirty.1, key)) {
                &mut self.urgent_near
            } else {
                self.urgent.remove(&(dirty.1, key));
                &mut self.urgent
            };
            queue.insert((at, key));
            dirty.1 = at;
        } else if let Some(entry) = self.watch.get_mut(&key) {
            self.near.remove(&(entry.last_checked_ms, key));
            entry.last_checked_ms = at;
            self.near.insert((at, key));
        }
    }
}

async fn sweep(runtime: &Runtime, db: &Path, latest: watch::Receiver<Latest>) -> Result<()> {
    let db = db.to_owned();
    let mut initial = tokio::task::spawn_blocking(move || {
        let store = Store::open_readonly(db)?;
        let venus = store.borrowers(Protocol::Venus)?;
        let mut aave = store.borrowers(Protocol::Aave)?.into_iter();
        let mut initial = Vec::with_capacity(venus.len() + aave.len());
        for address in venus {
            initial.push((Protocol::Venus, address));
            if let Some(address) = aave.next() {
                initial.push((Protocol::Aave, address));
            }
        }
        initial.extend(aave.map(|address| (Protocol::Aave, address)));
        Ok::<_, anyhow::Error>(initial.into_iter())
    })
    .await??;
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
        let keys = schedule.borrow().background_batch(at, &mut initial);
        if keys.is_empty() {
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
                    }
                    state.record(key, at, block, screen);
                }
                Err(_) => {
                    failures += 1;
                    state.schedule_far(key, at + 5_000);
                }
            }
        }
        log(
            logger,
            "sweep",
            json!({"block": block, "failures": failures}),
            (failures > 0).then_some("borrower screen failed"),
        );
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
        loop {
            let result = borrowers::catch_up_observed(
                archive,
                &runtime.store,
                protocol,
                startup - 1,
                |through, keys| runtime.borrowed(protocol, through, keys),
            )
            .await;
            match result {
                Ok(()) => break,
                Err(error) => {
                    log(
                        &runtime.logger,
                        "catch_up",
                        json!({"protocol": protocol.as_str()}),
                        Some(&error.to_string()),
                    );
                    time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
    }
    loop {
        let block = latest.borrow_and_update().as_ref().unwrap().1.number;
        let cursor = runtime
            .store
            .cursor(cursor_name)?
            .context("missing Borrow cursor")?;
        if cursor >= block {
            latest.changed().await?;
            continue;
        }
        let to = block.min(cursor + 20);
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
                cursor + 1,
                to,
            )
            .await
        }
        .await;
        match result {
            Ok(keys) => {
                runtime.borrowed(protocol, to, &keys);
                if to < block {
                    time::sleep(Duration::from_millis(100)).await;
                }
            }
            Err(error) => {
                log(
                    &runtime.logger,
                    "follow_borrows",
                    json!({
                        "protocol": protocol.as_str(), "from": cursor + 1, "to": to,
                    }),
                    Some(&error.to_string()),
                );
                time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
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
    }
}

#[derive(Default)]
struct PriceWatch {
    markets: [Vec<Address>; 2],
    baselines: [HashMap<Address, U256>; 2],
    pending: HashSet<Key>,
}

impl PriceWatch {
    fn assets(&self) -> Vec<Key> {
        let mut assets: Vec<_> = PROTOCOLS
            .into_iter()
            .zip(&self.markets)
            .flat_map(|(protocol, assets)| assets.iter().map(move |&asset| (protocol, asset)))
            .collect();
        assets.sort_by_key(|key| !self.pending.contains(key));
        assets
    }

    fn observe(&mut self, readings: impl IntoIterator<Item = (Key, Option<U256>)>) -> Vec<Key> {
        let mut prices = [HashMap::new(), HashMap::new()];
        for (key @ (protocol, asset), price) in readings {
            if let Some(price) = price {
                self.pending.remove(&key);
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
    background: Background,
    store: Store,
    logger: Logger,
    schedule: RefCell<Schedule>,
    usage: RefCell<HashMap<String, u64>>,
    active_trial_block: Arc<AtomicU64>,
}

impl Runtime {
    fn new(db: &Path, logger: Logger, archive_url: Option<String>) -> Result<Self> {
        let public = || Rpc::public(PUBLIC_RPC_URLS.map(str::to_owned).to_vec(), logger.clone());
        Ok(Self {
            rpc: public(),
            background: Background {
                public: public(),
                archive: archive_url.map(|url| Rpc::archive(url, logger.clone())),
            },
            store: Store::open(db)?,
            logger,
            schedule: RefCell::default(),
            usage: RefCell::default(),
            active_trial_block: Arc::default(),
        })
    }

    fn borrowed(&self, protocol: Protocol, through: u64, keys: &[Address]) {
        let at = now_ms();
        let mut state = self.schedule.borrow_mut();
        for &address in keys {
            state.invalidate((protocol, address), through, at);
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
            .chain(self.background.archive.as_ref())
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

    async fn prices(&self, block: u64, deadline: Instant, prices: &mut PriceWatch) -> Vec<Key> {
        let discovery = borrowers::load_market_assets(&self.rpc, block, deadline).await;
        for (protocol, (markets, result)) in PROTOCOLS
            .into_iter()
            .zip(prices.markets.iter_mut().zip(discovery))
        {
            match result {
                Ok(markets_at_block) => *markets = markets_at_block,
                Err(error) => log(
                    &self.logger,
                    "market_discovery",
                    json!({
                        "block": block, "protocol": protocol.as_str(),
                    }),
                    Some(&error.to_string()),
                ),
            }
        }
        let assets = prices.assets();
        let results = borrowers::load_prices_until(&self.rpc, &assets, block, Some(deadline)).await;
        prices.observe(assets.into_iter().zip(results).map(|(key, result)| {
            let price = result.ok().filter(|price| !price.is_zero());
            if price.is_none() {
                log(
                    &self.logger,
                    "price_read",
                    json!({
                        "block": block, "protocol": key.0.as_str(), "asset": key.1,
                    }),
                    Some("oracle price unavailable"),
                );
            }
            (key, price)
        }))
    }

    fn apply_screen(
        &self,
        key: Key,
        screen: Screen,
        head: &Head,
        at: u64,
        candidates: &mut Vec<Key>,
    ) -> Result<()> {
        let mut state = self.schedule.borrow_mut();
        if state
            .dirty
            .get(&key)
            .is_some_and(|&(required, _)| required > head.number)
        {
            return Ok(());
        }
        if screen.debt_usd >= 500.0 && screen.health < 1.0 {
            self.store
                .record_eligible(key.0, key.1, head.number, head.received_ms)?;
            candidates.push(key);
        } else {
            self.store.close_opportunity(key.0, key.1, head.number)?;
        }
        state.record(key, at, head.number, screen);
        Ok(())
    }

    async fn judge_block(
        &self,
        head: &Head,
        deadline: Instant,
        prices: &mut PriceWatch,
    ) -> Result<Vec<borrowers::Account>> {
        let block = head.number;
        let at = now_ms();
        let price_deadline = deadline.min(Instant::now() + Duration::from_millis(200));
        let moved = self.prices(block, price_deadline, prices).await;
        let (near, unknown) = {
            let mut state = self.schedule.borrow_mut();
            state.invalidate_prices(&moved, block, at);
            let selected = state.hot(at);
            let queued = state.near.len() + state.urgent_near.len() + state.urgent.len();
            let selected_count = selected.0.len() + selected.1.len();
            if queued > selected_count {
                log(
                    &self.logger,
                    "judge_backlog",
                    json!({
                        "block": block, "queued": queued, "selected": selected_count,
                    }),
                    None,
                );
            }
            selected
        };
        let (health, screens) = tokio::join!(
            borrowers::load_health(&self.rpc, &near, block, deadline),
            borrowers::screen_accounts(&self.rpc, &unknown, block, deadline),
        );
        let mut refresh = Vec::new();
        let mut candidates = Vec::new();
        for (key, result) in near.into_iter().zip(health) {
            if self.schedule.borrow().dirty.contains_key(&key) {
                refresh.push(key);
                continue;
            }
            let (debt, assets) = {
                let mut state = self.schedule.borrow_mut();
                state.rotate(key, at);
                (state.debt[&key], state.watch[&key].assets.clone())
            };
            match result {
                Ok(Health::Aave { health, debt_usd }) => {
                    self.apply_screen(
                        key,
                        Screen {
                            health,
                            debt_usd,
                            assets,
                        },
                        head,
                        at,
                        &mut candidates,
                    )?;
                }
                Ok(Health::Venus {
                    liquidity,
                    shortfall,
                }) => {
                    let screen = venus_reading(liquidity, shortfall, debt, assets);
                    if debt > 0.0 && (screen.health >= 1.10 || !shortfall.is_zero()) {
                        refresh.push(key);
                    } else {
                        self.apply_screen(key, screen, head, at, &mut candidates)?;
                    }
                }
                Err((_, error)) => self.failed_read(key, block, &error),
            }
        }
        self.apply_screens(unknown, screens, head, at, &mut candidates)?;
        let confirm_deadline = Instant::now() + Duration::from_secs(1);
        let results =
            borrowers::screen_accounts(&self.rpc, &refresh, block, confirm_deadline).await;
        self.apply_screens(refresh, results, head, at, &mut candidates)?;

        let position_deadline = Instant::now() + Duration::from_secs(1);
        let groups = PROTOCOLS.map(|protocol| {
            candidates
                .iter()
                .filter_map(|&(p, a)| (p == protocol).then_some(a))
                .collect::<Vec<_>>()
        });
        let accounts = join_all(
            PROTOCOLS
                .into_iter()
                .zip(&groups)
                .map(|(protocol, addresses)| {
                    borrowers::load_accounts_until(
                        &self.rpc,
                        protocol,
                        addresses,
                        block,
                        Some(position_deadline),
                    )
                }),
        )
        .await;
        let mut eligible = Vec::new();
        for (protocol, results) in PROTOCOLS.into_iter().zip(accounts) {
            for result in results {
                match result {
                    Ok(account) if account.debt_usd >= 500.0 && account.health < 1.0 => {
                        eligible.push(account)
                    }
                    Ok(account) => {
                        if account.debt_usd == 0.0 {
                            self.schedule.borrow_mut().record(
                                (protocol, account.borrower),
                                at,
                                block,
                                Screen {
                                    health: account.health,
                                    debt_usd: 0.0,
                                    assets: Vec::new(),
                                },
                            );
                        }
                        self.store
                            .close_opportunity(protocol, account.borrower, block)?;
                    }
                    Err((address, error)) => self.failed_read((protocol, address), block, &error),
                }
            }
        }
        Ok(eligible)
    }

    fn apply_screens(
        &self,
        keys: Vec<Key>,
        results: Vec<Result<Screen>>,
        head: &Head,
        at: u64,
        candidates: &mut Vec<Key>,
    ) -> Result<()> {
        for (key, result) in keys.into_iter().zip(results) {
            match result {
                Ok(screen) => self.apply_screen(key, screen, head, at, candidates)?,
                Err(error) => {
                    let mut state = self.schedule.borrow_mut();
                    state.rotate(key, at);
                    if state.dirty.contains_key(&key) && !state.far_at.contains_key(&key) {
                        state.schedule_far(key, at + 500);
                    }
                    self.failed_read(key, head.number, &error.to_string());
                }
            }
        }
        Ok(())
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
    contracts: &Contracts,
    probes: &[(&str, Rpc)],
) -> Result<()> {
    let mut prices = PriceWatch::default();
    let mut cache = TrialCache::default();
    let mut previous = 0;
    let mut previous_received = None;
    loop {
        latest.changed().await?;
        let (sequence, head) = latest.borrow_and_update().clone().unwrap();
        if let Some(HeadEvent::Skipped(count)) = skipped(previous, sequence) {
            let from = previous_received.unwrap_or(head.received_ms);
            runtime.store.record_gap(
                from,
                head.received_ms.max(from),
                None,
                None,
                "skipped_heads",
            )?;
            log(
                &runtime.logger,
                "skipped_heads",
                json!({"block": head.number, "count": count}),
                None,
            );
        }
        previous = sequence;
        previous_received = Some(head.received_ms);

        runtime.active_trial_block.store(head.number, Ordering::Release);
        let started = Instant::now();
        let budget = BLOCK_MS.saturating_sub(now_ms().saturating_sub(head.received_ms));
        let accounts = runtime
            .judge_block(&head, started + Duration::from_millis(budget), &mut prices)
            .await?;
        let judge_ms = elapsed_ms(started);
        let trial_started = Instant::now();
        for account in accounts {
            let records = trial(
                &runtime.rpc,
                contracts,
                &account,
                At::LiveBlock(head.number),
                None,
                head.received_ms,
                &mut cache,
            )
            .await;
            runtime.store.insert_trial_batch(&records)?;
        }
        runtime.active_trial_block.store(0, Ordering::Release);
        let trial_ms = elapsed_ms(trial_started);
        let recv_delay_ms =
            i64::try_from(i128::from(head.received_ms) - i128::from(head.block_time_ms))?;
        runtime
            .store
            .record_block_timing_signed(head.number, recv_delay_ms, judge_ms, trial_ms)?;
        let newer_received = latest
            .borrow()
            .as_ref()
            .and_then(|(current, latest)| (*current > sequence).then_some(latest.received_ms));
        log(
            &runtime.logger,
            "block",
            json!({
                "block": head.number, "recv_delay_ms": recv_delay_ms,
                "judge_ms": judge_ms, "trial_ms": trial_ms,
                "finished_ms": now_ms(), "newer_head_received_ms": newer_received,
            }),
            None,
        );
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
            offset.is_none().then_some("NTP offset unavailable"),
        );
        runtime.flush_usage(probes)?;
    }
}

pub async fn run(cfg: Config) -> Result<()> {
    run_with_blocks(cfg, None).await
}

/// Optional feed of observed block numbers for the liquidation matcher. Consumers
/// should fill gaps by number, including when a broadcast receiver reports lag.
pub async fn run_with_blocks(cfg: Config, blocks: Option<broadcast::Sender<u64>>) -> Result<()> {
    let logger = Logger::new(&cfg.log_dir, cfg.archive_rpc_url.iter().cloned().collect());
    let db = cfg.state_dir.join("bot.sqlite");
    let runtime = Runtime::new(&db, logger, cfg.archive_rpc_url.clone())?;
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
    let (send, latest) = watch::channel(None);
    let (stop_matcher, matcher_stop) = watch::channel(false);
    let mut ingestion = tokio::task::spawn_blocking({
        let (db, logger, url, latest) = (db.clone(), runtime.logger.clone(), cfg.archive_rpc_url.clone(), latest.clone());
        let mut stop = matcher_stop.clone();
        let handle = tokio::runtime::Handle::current();
        move || handle.block_on(async {
            tokio::select! {
                result = matcher::ingest(&db, logger, url, latest) => result,
                _ = stop.changed() => Ok(()),
            }
        })
    });
    let mut resolver = cfg.archive_rpc_url.map(|url| tokio::task::spawn_blocking({
        let (db, logger, contracts) = (db.clone(), runtime.logger.clone(), contracts.clone());
        let mut stop = matcher_stop;
        let active_trial_block = runtime.active_trial_block.clone();
        let handle = tokio::runtime::Handle::current();
        move || handle.block_on(async {
            tokio::select! {
                result = matcher::resolve_loop(&db, logger, url, &contracts, &active_trial_block) => result,
                _ = stop.changed() => Ok(()),
            }
        })
    }));
    log(&runtime.logger, "start", json!({}), None);
    let outcome = tokio::select! {
        result = async { tokio::try_join!(
            receive_heads(&runtime, send, blocks),
            process(&runtime, latest.clone(), &contracts, &probes),
            follow(&runtime, Protocol::Venus, latest.clone()),
            follow(&runtime, Protocol::Aave, latest.clone()),
            sweep(&runtime, &db, latest),
            telemetry(&runtime, &probes),
        ) } => result.map(|_| ()),
        result = &mut ingestion => result.map_err(Into::into).and_then(|result| result),
        result = async {
            match resolver.as_mut() {
                Some(task) => task.await,
                None => std::future::pending().await,
            }
        } => result.map_err(Into::into).and_then(|result| result),
        result = tokio::signal::ctrl_c() => result.map_err(Into::into),
    };
    let _ = stop_matcher.send(true);
    runtime.flush_usage(&probes)?;
    log(
        &runtime.logger,
        "stop",
        json!({}),
        outcome.as_ref().err().map(ToString::to_string).as_deref(),
    );
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::B256;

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
                debt_usd: 499.0,
                assets: vec![asset],
            },
        );
        schedule.invalidate_prices(&[(Protocol::Aave, asset)], 11, 200);
        assert!(schedule.hot(200).1.is_empty());
        schedule.invalidate_prices(&[(Protocol::Venus, asset)], 11, 200);
        assert_eq!(schedule.hot(200).1, vec![borrower]);

        schedule.invalidate(borrower, 12, 201);
        schedule.record(
            borrower,
            200,
            11,
            Screen {
                health: 0.99,
                debt_usd: 510.0,
                assets: vec![asset],
            },
        );
        assert_eq!(schedule.hot(201).1, vec![borrower]);
        schedule.record(
            borrower,
            201,
            12,
            Screen {
                health: 0.99,
                debt_usd: 510.0,
                assets: vec![asset],
            },
        );
        assert_eq!(schedule.hot(201), (vec![borrower], Vec::new()));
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
            },
        );
        let due = 301_000 + judge::far_jitter(borrower.1);
        assert_eq!(schedule.far.first(), Some(&(due, borrower)));
        assert_eq!(schedule.hot(due), (Vec::new(), Vec::new()));
        schedule.invalidate(borrower, 11, due);
        assert!(schedule.far.is_empty());
        assert_eq!(schedule.hot(due).1, vec![borrower]);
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
            },
        );
        assert_eq!(
            schedule.background_batch(100, &mut [startup, near].into_iter()),
            vec![startup]
        );
        assert_eq!(schedule.hot(100), (vec![near], Vec::new()));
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
        assert_eq!(schedule.debt[&borrower], 500.0);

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
                },
            );
            assert!(schedule.watch[&key].assets.is_empty());
            schedule.invalidate_prices(&[(protocol, asset)], 3, 30);
            assert!(schedule.hot(30).1.is_empty());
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
        assert_eq!(prices.assets(), vec![aave, venus]);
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
        let _all = background.try_acquire_many(4).unwrap();
        assert!(background.try_acquire().is_err());
        assert!(runtime.rpc.multicall_slots.try_acquire_many(4).is_ok());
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
        assert!(accounts.is_empty());
        assert_eq!(runtime.rpc.usage(), vec![("eth_call".to_owned(), 1)]);
    }
}
