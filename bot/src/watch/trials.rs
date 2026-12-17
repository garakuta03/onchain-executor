use super::{Key, elapsed_ms, log, now_ms};
use crate::send::{Candidate, Sender, Submitted};
use crate::{
    abi::Contracts,
    borrowers::{Position, load_accounts_until},
    log::Logger,
    rpc::Rpc,
    store::{Store, TrialRecord},
    trial::{At, TrialCache, VAI, best, pairs, trial},
};
use alloy::primitives::{Address, U256};
use anyhow::Result;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{self, Instant},
};

const CAPACITY: usize = 32;
const CONCURRENCY: usize = 2;
const TIMEOUT: Duration = Duration::from_secs(3);
const DUST_REST_MS: u64 = 300_000;
// VAI is only recorded: keep its share of the public RPC small.
const VAI_REST_MS: u64 = 5_000;
const RECHECK: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug)]
pub(super) struct Job {
    pub key: Key,
    pub block: u64,
    pub received: u64,
    pub debt: f64,
    pub price: u64,
    pub position: u64,
}

#[derive(Default)]
struct Policy {
    until: u64,
    failures: u32,
    price: u64,
    position: u64,
    static_failure: Option<Fingerprint>,
    debt_exclusions: Option<DebtExclusions>,
    price_retry_at: u64,
}

type Fingerprint = [Vec<(Address, U256)>; 2];

#[derive(Clone)]
struct DebtExclusions {
    position: Fingerprint,
    revision: u64,
    debts: HashSet<Address>,
}

impl DebtExclusions {
    fn for_position(saved: Option<Self>, position: Fingerprint, revision: u64) -> Self {
        saved
            .filter(|saved| saved.revision == revision && same_position(&saved.position, &position))
            .unwrap_or(Self {
                position,
                revision,
                debts: HashSet::new(),
            })
    }

    fn learn(&mut self, records: &[TrialRecord]) {
        self.debts.extend(
            records
                .iter()
                .filter(|record| {
                    record
                        .error
                        .as_deref()
                        .is_some_and(|error| error.starts_with("DebtNotOnAave"))
                })
                .map(|record| record.debt),
        );
    }

    fn excludes_all(&self, position: &Position) -> bool {
        pairs(position)
            .into_iter()
            .all(|(debt, _)| self.debts.contains(&debt))
    }
}

fn fingerprint(position: &Position) -> Fingerprint {
    [&position.debts, &position.collaterals].map(|assets| {
        let mut values: Vec<_> = assets
            .iter()
            .map(|&(asset, amount, _)| (asset, amount))
            .collect();
        values.sort_unstable();
        values
    })
}

fn same_position(a: &Fingerprint, b: &Fingerprint) -> bool {
    a.iter().zip(b).all(|(a, b)| {
        a.len() == b.len()
            && a.iter()
                .zip(b)
                .all(|(&(a, x), &(b, y))| a == b && x.abs_diff(y) <= x.max(y) / U256::from(100))
    })
}

#[derive(Default)]
struct Queue {
    pending: HashMap<Key, Job>,
    running: HashMap<Key, u64>,
    policies: HashMap<Key, Policy>,
    retired: HashSet<Key>,
    judging: u64,
    dropped: Vec<Job>,
}

impl Queue {
    fn priority(&self, a: &Job, b: &Job) -> std::cmp::Ordering {
        a.debt
            .total_cmp(&b.debt)
            .then_with(|| {
                self.policies
                    .contains_key(&b.key)
                    .cmp(&self.policies.contains_key(&a.key))
            })
            .then_with(|| a.block.cmp(&b.block))
            .then_with(|| a.key.cmp(&b.key))
    }

    fn offer(&mut self, job: Job, now: u64) -> bool {
        if self.running.contains_key(&job.key)
            || self.policies.get(&job.key).is_some_and(|policy| {
                now < policy.until
                    && job.position <= policy.position
                    && (now < policy.price_retry_at || job.price <= policy.price)
            })
        {
            return false;
        }
        if !self.pending.contains_key(&job.key) && self.pending.len() == CAPACITY {
            let worst = *self
                .pending
                .values()
                .min_by(|a, b| self.priority(a, b))
                .unwrap();
            if self.priority(&job, &worst).is_le() {
                self.dropped.push(job);
                return false;
            }
            self.pending.remove(&worst.key);
            self.dropped.push(worst);
        }
        if let Some(previous) = self.pending.insert(job.key, job)
            && previous.block != job.block
        {
            self.dropped.push(previous);
        }
        true
    }

    fn expire(&mut self, now: u64) {
        self.pending.retain(|_, job| {
            if now.saturating_sub(job.received) >= 2_000 {
                self.dropped.push(*job);
                false
            } else {
                true
            }
        });
    }

    fn take(&mut self) -> Option<(Job, Option<Fingerprint>, Option<DebtExclusions>)> {
        if self.running.len() == CONCURRENCY {
            return None;
        }
        // Keep a slot available for the first trial of a newly eligible account.
        let first_only = self.running.len() == CONCURRENCY - 1;
        let job = *self
            .pending
            .values()
            .filter(|job| !first_only || !self.policies.contains_key(&job.key))
            .max_by(|a, b| self.priority(a, b))?;
        self.pending.remove(&job.key);
        self.running.insert(job.key, job.block);
        let policy = self.policies.get(&job.key);
        let cached = policy
            .filter(|policy| job.position <= policy.position)
            .and_then(|policy| policy.static_failure.clone());
        let exclusions = policy.and_then(|policy| policy.debt_exclusions.clone());
        Some((job, cached, exclusions))
    }

    fn finish(&mut self, job: Job, outcome: Outcome, now: u64) {
        self.running.remove(&job.key);
        if self.retired.remove(&job.key) {
            return;
        }
        let policy = self.policies.entry(job.key).or_default();
        if job.position > policy.position {
            policy.failures = 0;
        }
        policy.price = job.price;
        policy.position = job.position;
        policy.static_failure = None;
        let position_only = matches!(
            outcome,
            Outcome::Static(_) | Outcome::NoSupportedDebt | Outcome::Dust
        );
        let delay = match outcome {
            Outcome::Static(position) => {
                policy.static_failure = Some(position);
                10_000
            }
            Outcome::Unprofitable => {
                let delay = (3_000 << policy.failures.min(4)).min(30_000);
                policy.failures = policy.failures.saturating_add(1);
                delay
            }
            Outcome::Profitable => {
                policy.failures = 0;
                0
            }
            Outcome::Unavailable => 3_000,
            Outcome::NoSupportedDebt => 10_000,
            Outcome::Dust => DUST_REST_MS,
        };
        policy.until = now + delay;
        policy.price_retry_at = if position_only {
            policy.until
        } else if policy.failures > 5 {
            now + 3_000
        } else {
            now
        };
    }

    fn minimum_block(&self) -> u64 {
        self.pending
            .values()
            .map(|job| job.block)
            .chain(self.running.values().copied())
            .chain((self.judging != 0).then_some(self.judging))
            .min()
            .unwrap_or(0)
    }
}

#[derive(Default)]
struct VaiQueue {
    borrowers: HashSet<Key>,
    queue: Queue,
}

pub(super) struct Trials {
    queue: Mutex<Queue>,
    vai: Mutex<VaiQueue>,
    changed: Notify,
    pub active: Arc<AtomicU64>,
}

impl Default for Trials {
    fn default() -> Self {
        Self {
            queue: Mutex::default(),
            vai: Mutex::default(),
            changed: Notify::new(),
            active: Arc::default(),
        }
    }
}

impl Trials {
    fn update<T>(&self, f: impl FnOnce(&mut Queue) -> T) -> T {
        let mut queue = self.queue.lock().unwrap();
        let result = f(&mut queue);
        self.active.store(queue.minimum_block(), Ordering::Release);
        result
    }

    pub fn judging(&self, block: u64) {
        self.update(|queue| queue.judging = block);
    }

    fn found_vai(&self, job: Job) {
        let mut vai = self.vai.lock().unwrap();
        // A known borrower already gets newer jobs from `submit`; do not replace them.
        if vai.borrowers.insert(job.key) {
            vai.queue.offer(job, now_ms());
        }
    }

    /// Only when no main trial is waiting for a slot.
    fn take_vai(&self) -> Option<Job> {
        if self.update(|queue| !queue.pending.is_empty()) {
            return None;
        }
        let mut vai = self.vai.lock().unwrap();
        vai.queue.expire(now_ms());
        vai.queue.dropped.clear();
        vai.queue.take().map(|(job, ..)| job)
    }

    fn finish_vai(&self, job: Job, outcome: Outcome, now: u64) {
        let mut vai = self.vai.lock().unwrap();
        vai.queue.finish(job, outcome, now);
        if let Some(policy) = vai.queue.policies.get_mut(&job.key) {
            policy.until = policy.until.max(now + VAI_REST_MS);
            policy.price_retry_at = policy.until;
        }
    }

    pub fn submit(&self, jobs: Vec<Job>) -> ((usize, usize, usize), Vec<Job>) {
        let now = now_ms();
        {
            let mut vai = self.vai.lock().unwrap();
            let VaiQueue { borrowers, queue } = &mut *vai;
            for job in jobs.iter().filter(|job| borrowers.contains(&job.key)) {
                queue.offer(*job, now);
            }
        }
        let stats = self.update(|queue| {
            let mut offered = 0;
            for job in jobs {
                offered += usize::from(queue.offer(job, now));
            }
            queue.judging = 0;
            (
                (offered, queue.pending.len(), queue.running.len()),
                std::mem::take(&mut queue.dropped),
            )
        });
        self.changed.notify_one();
        stats
    }

    pub fn recovered(&self, key: Key) -> Option<Job> {
        {
            let mut vai = self.vai.lock().unwrap();
            vai.borrowers.remove(&key);
            vai.queue.pending.remove(&key);
            vai.queue.policies.remove(&key);
        }
        self.update(|queue| {
            let dropped = queue.pending.remove(&key);
            queue.policies.remove(&key);
            if queue.running.contains_key(&key) {
                queue.retired.insert(key);
            }
            dropped
        })
    }
}

pub(super) fn record_drop(store: &Store, jobs: impl IntoIterator<Item = Job>) -> Result<()> {
    for job in jobs {
        store.record_watch_reason(job.key.0, job.key.1, job.block, "dropped_trial_job")?;
    }
    Ok(())
}

enum Outcome {
    Dust,
    Static(Fingerprint),
    Unprofitable,
    Profitable,
    Unavailable,
    NoSupportedDebt,
}

fn failed(job: Job, started: u64, error: String) -> TrialRecord {
    TrialRecord {
        path: Default::default(),
        protocol: job.key.0,
        borrower: job.key.1,
        state_block: job.block,
        head_received_ms: job.received,
        started_ms: started,
        finished_ms: now_ms(),
        debt: Address::ZERO,
        collateral: Address::ZERO,
        repay: U256::ZERO,
        profit: None,
        profit_usd: None,
        gas_used: 0,
        gas_estimated: false,
        gas_price: 0,
        net_usd: None,
        error: Some(error),
        partial_quote: false,
    }
}

struct Completed {
    job: Job,
    cache: TrialCache,
    outcome: Outcome,
    records: Vec<TrialRecord>,
    elapsed: u64,
    exclusions: Option<DebtExclusions>,
    has_vai: bool,
}

async fn execute(
    rpc: &Rpc,
    contracts: &Contracts,
    job: Job,
    cached: Option<Fingerprint>,
    mut exclusions: Option<DebtExclusions>,
    mut cache: TrialCache,
) -> Completed {
    let start = Instant::now();
    let started = now_ms();
    let mut has_vai = false;
    let (outcome, records) = with_timeout(job, started, TIMEOUT, async {
        let address = [job.key.1];
        let account = load_accounts_until(
            rpc,
            job.key.0,
            &address,
            job.block,
            Some(start + Duration::from_secs(1)),
        )
        .await
        .pop()
        .unwrap();
        let account = match account {
            Ok(account)
                if account.debt_usd >= crate::config::floors().debt && account.health < 1.0 =>
            {
                account
            }
            Ok(_) => return (Outcome::Unavailable, Vec::new()),
            Err((_, error)) => return (Outcome::Unavailable, vec![failed(job, started, error)]),
        };
        if is_dust(&account.position) {
            return (Outcome::Dust, Vec::new());
        }
        has_vai = account.position.debts.iter().any(|asset| asset.0 == VAI);
        let fingerprint = fingerprint(&account.position);
        if let Some(cached) = cached.filter(|cached| same_position(cached, &fingerprint)) {
            return (Outcome::Static(cached), Vec::new());
        }
        if !cache.vai
            && let Some(record) = no_pair(job, started, &account.position)
        {
            return (Outcome::Static(fingerprint), vec![record]);
        }
        let saved = exclusions.take();
        let exclusions = exclusions.insert(DebtExclusions::for_position(
            saved,
            fingerprint,
            job.position,
        ));
        if !cache.vai && exclusions.excludes_all(&account.position) {
            return (Outcome::NoSupportedDebt, Vec::new());
        }
        cache.excluded_debts.clone_from(&exclusions.debts);
        let records = trial(
            rpc,
            contracts,
            &account,
            At::LiveBlock(job.block),
            None,
            job.received,
            &mut cache,
        )
        .await;
        exclusions.learn(&records);
        let result = if !cache.vai && exclusions.excludes_all(&account.position) {
            Outcome::NoSupportedDebt
        } else {
            outcome(&records)
        };
        (result, records)
    })
    .await;
    cache.excluded_debts.clear();
    Completed {
        job,
        cache,
        outcome,
        records,
        elapsed: elapsed_ms(start),
        exclusions,
        has_vai,
    }
}

fn is_dust(position: &Position) -> bool {
    position
        .collaterals
        .iter()
        .all(|&(_, _, usd)| usd < crate::config::floors().debt)
}

fn no_pair(job: Job, started: u64, position: &Position) -> Option<TrialRecord> {
    pairs(position)
        .is_empty()
        .then(|| failed(job, started, "NoDebtCollateralPair".into()))
}

async fn with_timeout(
    job: Job,
    started: u64,
    duration: Duration,
    work: impl Future<Output = (Outcome, Vec<TrialRecord>)>,
) -> (Outcome, Vec<TrialRecord>) {
    time::timeout(duration, work).await.unwrap_or_else(|_| {
        (
            Outcome::Unavailable,
            vec![failed(job, started, "trial deadline elapsed".into())],
        )
    })
}

fn rest_entry(job: Job, records: &[TrialRecord]) -> serde_json::Value {
    let max_profit_usd = records
        .iter()
        .filter_map(|record| record.profit_usd)
        .reduce(f64::max);
    // No records means the collateral check rested it before anything was quoted.
    let reason = if records.is_empty() {
        "small_collateral"
    } else {
        "tiny_profit"
    };
    json!({"reason": reason, "state_block": job.block, "protocol": job.key.0.as_str(), "borrower": job.key.1,
        "max_profit_usd": max_profit_usd, "rest_ms": DUST_REST_MS})
}

fn outcome(records: &[TrialRecord]) -> Outcome {
    let tiny = |record: &TrialRecord| {
        !record.partial_quote
            && record
                .profit_usd
                .is_some_and(|usd| usd < crate::config::floors().gross)
    };
    if !records.is_empty() && records.iter().all(tiny) {
        Outcome::Dust
    } else if best(records).is_some_and(|record| record.net_usd.unwrap_or_default() > 0.0) {
        Outcome::Profitable
    } else {
        Outcome::Unprofitable
    }
}

async fn submit_best<'a>(
    sender: Option<&'a Sender>,
    records: &[TrialRecord],
    head: impl Fn() -> u64,
) -> Result<Option<(&'a Sender, i64)>> {
    if let Some(sender) = sender
        && let Some(rec) = best(records).filter(|r| r.net_usd.is_some_and(|n| n > 0.))
        && let Submitted::Sent { id, .. } =
            sender.submit_with_head(Candidate::from(rec), head).await?
    {
        return Ok(Some((sender, id)));
    }
    Ok(None)
}

pub(super) async fn run(
    db: &Path,
    rpc: &Rpc,
    logger: &Logger,
    contracts: &Contracts,
    trials: &Trials,
    sender: Option<&Sender>,
    latest: &tokio::sync::watch::Receiver<super::Latest>,
) -> Result<()> {
    let store = Store::open(db)?;
    let mut running = FuturesUnordered::new();
    let mut receipts = FuturesUnordered::new();
    // Without this, one send whose receipt is late blocks every later send.
    let mut rechecks = FuturesUnordered::new();
    let mut recheck = tokio::time::interval(RECHECK);
    recheck.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let repay_cap_usd = sender.and_then(Sender::repay_cap_usd);
    let mut caches: Vec<_> = (0..CONCURRENCY).map(|_| TrialCache::default()).collect();
    for cache in &mut caches {
        cache.repay_cap_usd = repay_cap_usd;
    }
    // VAI has one slot of its own and never touches the main slots or records.
    let mut vai_running = FuturesUnordered::new();
    let mut vai_cache = Some(TrialCache::vai());
    loop {
        while !caches.is_empty() {
            let (next, dropped) = trials.update(|queue| {
                queue.expire(now_ms());
                (queue.take(), std::mem::take(&mut queue.dropped))
            });
            record_drop(&store, dropped)?;
            let Some((job, cached, exclusions)) = next else {
                break;
            };
            running.push(execute(
                rpc,
                contracts,
                job,
                cached,
                exclusions,
                caches.pop().unwrap(),
            ));
        }
        if vai_cache.is_some()
            && let Some(job) = trials.take_vai()
        {
            let cache = vai_cache.take().unwrap();
            vai_running.push(execute(rpc, contracts, job, None, None, cache));
        }
        tokio::select! {
            Some(Completed {job, cache, outcome, mut records, elapsed, ..}) = vai_running.next() => {
                // Failures carry no debt; without this the matcher reads them as main trials.
                records.iter_mut().for_each(|record| record.debt = VAI);
                // Record only: a failure here must not disturb the main loop.
                let head = || latest.borrow().as_ref().map_or(0, |(_, h)| h.number);
                if let Err(err) = submit_best(sender, &records, head).await {
                    log(logger, "vai_send", json!({"block": job.block}), Some(&err.to_string()));
                }
                if let Err(err) = store.insert_trial_batch(&records) {
                    log(logger, "vai_trial", json!({"block": job.block}), Some(&err.to_string()));
                }
                trials.finish_vai(job, outcome, now_ms());
                vai_cache = Some(cache);
                log(logger, "vai_trial_job", json!({"state_block": job.block,
                    "borrower": job.key.1, "elapsed_ms": elapsed, "records": records.len()}), None);
            }
            Some(Completed {job, cache, outcome, records, elapsed, exclusions, has_vai}) = running.next() => {
                if has_vai {
                    trials.found_vai(job);
                }
                let head = || latest.borrow().as_ref().map_or(0, |(_, h)| h.number);
                match submit_best(sender, &records, head).await {
                    Ok(Some((sender, id))) => receipts.push(sender.settle(id)),
                    Ok(None) => {},
                    Err(err) => log(logger, "send", json!({"block": job.block}), Some(&err.to_string())),
                }
                if matches!(outcome, Outcome::Unavailable) && !records.is_empty() {
                    store.record_watch_reason(job.key.0, job.key.1, job.block, "rpc_error")?;
                }
                store.insert_trial_batch(&records)?;
                store.add_trial_ms(job.block, elapsed)?;
                let rest = matches!(outcome, Outcome::Dust);
                let retired = trials.update(|queue| {
                    let retired = queue.retired.contains(&job.key);
                    queue.finish(job, outcome, now_ms());
                    if !retired {
                        queue.policies.entry(job.key).or_default().debt_exclusions = exclusions;
                    }
                    retired
                });
                if rest && !retired {
                    log(logger, "trial_rest", rest_entry(job, &records), None);
                }
                caches.push(cache);
                log(logger, "trial_job", json!({"state_block": job.block,
                    "protocol": job.key.0.as_str(), "borrower": job.key.1,
                    "elapsed_ms": elapsed, "records": records.len()}), None);
            }
            Some(result) = receipts.next() => {
                if let Err(err) = result {
                    log(logger, "settle", json!({}), Some(&err.to_string()));
                }
            }
            _ = recheck.tick(), if rechecks.is_empty() => {
                if let Some(sender) = sender {
                    rechecks.push(sender.recheck());
                }
            }
            Some(result) = rechecks.next() => {
                if let Err(err) = result {
                    log(logger, "recheck", json!({}), Some(&err.to_string()));
                }
            }
            _ = trials.changed.notified() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Protocol;

    fn job(id: u8, block: u64, debt: f64) -> Job {
        Job {
            key: (Protocol::Venus, Address::with_last_byte(id)),
            block,
            debt,
            received: 1000,
            price: 0,
            position: 0,
        }
    }

    #[test]
    fn vai_jobs_wait_in_their_own_queue_and_rest_after_each_trial() {
        let trials = Trials::default();
        let now = now_ms();
        let job = Job {
            received: now,
            ..job(1, 1, 800.0)
        };
        // Unknown borrowers are not copied to the VAI queue.
        trials.submit(vec![job]);
        assert!(trials.take_vai().is_none());
        trials.found_vai(job);
        // The main queue has a job waiting, so VAI holds back.
        assert!(trials.take_vai().is_none());
        trials.update(|queue| queue.take()).unwrap();
        assert_eq!(trials.take_vai().unwrap().key, job.key);
        trials.finish_vai(job, Outcome::Profitable, now);
        // Even a price move cannot bypass the rest.
        trials.submit(vec![Job { price: 9, ..job }]);
        trials.update(|queue| queue.pending.clear());
        assert!(trials.take_vai().is_none());
        assert_eq!(trials.update(|queue| queue.pending.len()), 0);
    }

    #[test]
    fn tiny_gross_profit_rests_the_account_only_when_every_pair_was_priced() {
        let record = |profit: Option<f64>| {
            let mut record = failed(job(1, 1, 600.0), 1000, "x".into());
            record.error = profit.is_none().then(|| "quote failed".into());
            record.profit_usd = profit;
            record.net_usd = profit.map(|p| p - 0.1);
            record
        };
        assert!(matches!(
            outcome(&[record(Some(0.003)), record(Some(0.99))]),
            Outcome::Dust
        ));
        assert!(matches!(outcome(&[record(Some(1.0))]), Outcome::Profitable));
        assert!(matches!(
            outcome(&[record(Some(0.003)), record(None)]),
            Outcome::Unprofitable
        ));
        assert!(matches!(outcome(&[]), Outcome::Unprofitable));
        let mut partial = record(Some(0.003));
        partial.partial_quote = true;
        assert!(matches!(
            outcome(&[record(Some(0.003)), partial]),
            Outcome::Unprofitable
        ));
    }

    #[test]
    fn rest_entry_names_the_borrower_profit_and_duration() {
        let mut record = failed(job(1, 7, 600.0), 1000, "x".into());
        record.profit_usd = Some(0.25);
        let entry = rest_entry(job(1, 7, 600.0), &[record]);
        assert_eq!(entry["max_profit_usd"], 0.25);
        assert_eq!(entry["rest_ms"], 300_000);
        assert_eq!(entry["reason"], "tiny_profit");
        assert_eq!(
            rest_entry(job(1, 7, 600.0), &[])["reason"],
            "small_collateral"
        );
        assert_eq!(entry["state_block"], 7);
        assert_eq!(entry["protocol"], Protocol::Venus.as_str());
        assert!(entry["borrower"].is_string());
    }

    #[test]
    fn queue_is_bounded_prioritizes_largest_then_newest_and_runs_one_per_account() {
        let mut queue = Queue::default();
        for id in 1..=CAPACITY as u8 {
            assert!(queue.offer(job(id, 40, 500.0), 1000));
        }
        assert!(queue.offer(job(51, 40, 4000.0), 1000));
        assert!(queue.offer(job(52, 41, 3000.0), 1000));
        assert_eq!(queue.pending.len(), CAPACITY);
        let first = queue.take().unwrap().0;
        assert_eq!(first.key, job(51, 40, 4000.0).key);
        assert!(!queue.offer(job(51, 42, 4000.0), 1000));
        assert_eq!(queue.take().unwrap().0.key, job(52, 41, 3000.0).key);
        assert!(queue.take().is_none());
        assert_eq!(queue.minimum_block(), 40);
        assert_eq!(failed(first, 1000, "timeout".into()).state_block, 40);
    }

    #[test]
    fn backoff_grows_and_equal_size_new_accounts_skip_the_retry_queue() {
        let mut queue = Queue::default();
        let a = job(1, 1, 2000.0);
        queue.finish(a, Outcome::Unprofitable, 1000);
        assert!(!queue.offer(a, 3999));
        assert!(queue.offer(a, 4000));
        let new = job(2, 1, 2000.0);
        assert!(queue.offer(new, 4000));
        assert_eq!(queue.take().unwrap().0.key, new.key);
        queue.finish(new, Outcome::Profitable, 4000);
        assert_eq!(queue.take().unwrap().0.key, a.key);
        queue.finish(a, Outcome::Unprofitable, 4200);
        assert!(!queue.offer(a, 10_199));
        assert!(queue.offer(Job { price: 2, ..a }, 4201));
        queue.take();
        queue.finish(a, Outcome::Unprofitable, 4300);
        assert!(queue.offer(Job { position: 2, ..a }, 4301));
    }

    #[test]
    fn price_bumps_preserve_backoff_and_slow_after_five_losses() {
        let mut queue = Queue::default();
        let mut j = job(1, 1, 800.0);
        for loss in 1..=6 {
            let finished = 1000 * loss;
            queue.finish(j, Outcome::Unprofitable, finished);
            j.price += 1;
            if loss <= 5 {
                assert!(queue.offer(j, finished + 1));
                queue.take().unwrap();
            }
        }
        assert!(!queue.offer(j, 8999));
        assert!(queue.offer(j, 9000));
        queue.take().unwrap();
        queue.finish(j, Outcome::Unprofitable, 9100);
        j.position += 1;
        assert!(queue.offer(j, 9101));
        queue.take().unwrap();
        queue.finish(j, Outcome::Unprofitable, 9200);
        assert_eq!(queue.policies[&j.key].failures, 1);
        queue.finish(j, Outcome::Profitable, 9300);
        assert_eq!(queue.policies[&j.key].failures, 0);
    }

    #[test]
    fn dust_waits_five_minutes_then_rechecks_single_collateral_values() {
        let mut position = Position::default();
        assert!(is_dust(&position));
        position.collaterals = vec![
            (Address::ZERO, U256::ONE, 10.0),
            (Address::with_last_byte(1), U256::ONE, 19.99),
        ];
        assert!(is_dust(&position));
        let mut queue = Queue::default();
        let j = job(1, 1, 800.0);
        queue.finish(j, Outcome::Dust, 1000);
        assert!(!queue.offer(Job { price: 1, ..j }, 300_999));
        assert!(queue.offer(j, 301_000));
        assert!(queue.take().unwrap().1.is_none());
        position.collaterals[1].2 = 20.0;
        assert!(!is_dust(&position));
        queue.finish(j, Outcome::Dust, 301_100);
        assert!(queue.offer(Job { position: 1, ..j }, 301_101));
    }

    #[test]
    fn static_failures_wait_for_position_changes() {
        let mut queue = Queue::default();
        let a = job(1, 1, 600.0);
        let position = [vec![(Address::ZERO, U256::from(1000))], vec![]];
        queue.finish(a, Outcome::Static(position.clone()), 1000);
        assert!(!queue.offer(Job { price: 2, ..a }, 1001));
        assert!(queue.offer(a, 11_000));
        let cached = queue.take().unwrap().1.unwrap();
        assert!(same_position(&cached, &position));
        assert!(!same_position(&cached, &[vec![], vec![]]));
        queue.finish(a, Outcome::Static(position), 11_000);
        assert!(queue.offer(Job { position: 2, ..a }, 11_001));
    }

    #[tokio::test]
    async fn trial_timeout_releases_work_and_records_the_pinned_state() {
        let j = job(1, 42, 800.0);
        let (outcome, records) =
            with_timeout(j, 1000, Duration::from_millis(5), std::future::pending()).await;
        assert!(matches!(outcome, Outcome::Unavailable));
        assert_eq!(records[0].state_block, 42);
        assert_eq!(records[0].error.as_deref(), Some("trial deadline elapsed"));
    }

    #[test]
    fn no_pair_is_recorded_without_simulation() {
        let j = job(1, 42, 800.0);
        let mut position = Position::default();
        assert_eq!(
            no_pair(j, 1000, &position).unwrap().error.as_deref(),
            Some("NoDebtCollateralPair")
        );
        position.debts.push((Address::ZERO, U256::ONE, 800.0));
        position
            .collaterals
            .push((Address::with_last_byte(1), U256::ONE, 900.0));
        assert!(no_pair(j, 1000, &position).is_none());
    }

    #[test]
    fn matcher_watermark_includes_queued_and_in_flight_trials() {
        let trials = Trials::default();
        trials.judging(40);
        assert_eq!(trials.active.load(Ordering::Acquire), 40);
        trials.submit(vec![job(1, 40, 800.0)]);
        let j = trials.update(Queue::take).unwrap().0;
        trials.judging(42);
        assert_eq!(trials.active.load(Ordering::Acquire), 40);
        trials.submit(Vec::new());
        assert_eq!(trials.active.load(Ordering::Acquire), 40);
        trials.update(|queue| queue.finish(j, Outcome::Profitable, 1000));
        assert_eq!(trials.active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn dropped_jobs_are_recorded_for_their_original_state_block() {
        let store = Store::open(":memory:").unwrap();
        let mut queue = Queue::default();
        let first = job(1, 41, 800.0);
        assert!(queue.offer(first, 1000));
        assert!(queue.offer(
            Job {
                block: 42,
                received: 1200,
                ..first
            },
            1200
        ));
        queue.expire(3200);
        assert!(queue.take().is_none());
        record_drop(&store, queue.dropped).unwrap();
        for block in [42, 43] {
            let actual = crate::store::ActualLiquidation {
                protocol: first.key.0,
                borrower: first.key.1,
                block,
                tx_hash: Default::default(),
                log_index: 0,
                tx_index: 0,
                block_time_ms: 0,
                received_ms: 0,
                liquidator: Address::ZERO,
                debt: Address::ZERO,
                collateral: Address::ZERO,
                repay: U256::ZERO,
                gas_price: 0,
            };
            assert_eq!(
                store.miss_reason(&actual).unwrap().as_deref(),
                Some("dropped_trial_job")
            );
        }
    }

    #[test]
    fn retries_leave_a_worker_slot_free_for_a_new_account() {
        let mut queue = Queue::default();
        let first = job(1, 40, 900.0);
        let second = job(2, 40, 1000.0);
        for j in [first, second] {
            queue.finish(j, Outcome::Unprofitable, 1000);
            assert!(queue.offer(j, 4000));
        }
        assert_eq!(queue.take().unwrap().0.key, second.key);
        assert!(queue.take().is_none());
        let new = job(3, 40, 500.0);
        assert!(queue.offer(new, 4000));
        assert_eq!(queue.take().unwrap().0.key, new.key);
    }

    #[test]
    fn learns_only_the_failed_debt_from_mixed_trials_and_invalidates_on_position_change() {
        let a = job(1, 42, 1000.0);
        let b = job(2, 42, 1000.0);
        let unsupported = Address::with_last_byte(5);
        let supported = Address::with_last_byte(6);
        let mut position = Position {
            debts: vec![
                (unsupported, U256::from(1000), 1000.0),
                (supported, U256::ONE, 900.0),
            ],
            collaterals: vec![(Address::with_last_byte(7), U256::ONE, 900.0)],
        };
        let mut excludes = DebtExclusions::for_position(None, fingerprint(&position), 0);
        let mut error = failed(a, 1000, "DebtNotOnAave (underlying)".into());
        error.debt = unsupported;
        let mut success = failed(a, 1000, String::new());
        success.debt = supported;
        success.error = None;
        success.net_usd = Some(1.0);
        excludes.learn(&[error, success]);
        assert_eq!(excludes.debts, HashSet::from([unsupported]));
        assert!(!excludes.excludes_all(&position));
        let mut queue = Queue::default();
        queue.finish(a, Outcome::Profitable, 1000);
        queue.policies.get_mut(&a.key).unwrap().debt_exclusions = Some(excludes.clone());
        assert!(queue.offer(a, 1000));
        assert!(queue.take().unwrap().2.is_some());
        assert!(queue.offer(b, 1000));
        assert!(queue.take().unwrap().2.is_none());
        assert!(
            DebtExclusions::for_position(Some(excludes.clone()), fingerprint(&position), 1)
                .debts
                .is_empty()
        );
        position.debts[0].1 += U256::from(100);
        assert!(
            DebtExclusions::for_position(Some(excludes), fingerprint(&position), 0)
                .debts
                .is_empty()
        );
    }
}

#[tokio::test]
async fn only_shadow_records_best_profitable_trial() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("trial-send-{}", crate::stats::now_ms()));
    let db = dir.join("bot.sqlite");
    let store = Store::open(&db)?;
    let mut rec = failed(
        Job {
            key: (crate::store::Protocol::Venus, Address::ZERO),
            block: 5,
            received: 0,
            debt: 1.,
            price: 1,
            position: 1,
        },
        0,
        String::new(),
    );
    rec.error = None;
    rec.repay = U256::ONE;
    rec.profit = Some(U256::ONE);
    rec.profit_usd = Some(30.);
    rec.net_usd = Some(29.);
    rec.gas_price = 1;
    rec.gas_used = 100;
    rec.gas_estimated = true;
    let mut worse = rec.clone();
    worse.net_usd = Some(1.);
    let records = [worse, rec];
    submit_best(None, &records, || 5).await?;
    let count = || {
        store
            .connection()
            .query_row("SELECT count(*) FROM sends", [], |r| r.get::<_, i64>(0))
    };
    assert_eq!(count()?, 0);
    let sender = Sender::shadow(&db, &dir.join("STOP"), Default::default())?;
    submit_best(Some(&sender), &records, || 5).await?;
    assert_eq!(count()?, 1);
    assert_eq!(
        store
            .connection()
            .query_row("SELECT status FROM sends", [], |r| r.get::<_, String>(0))?,
        "Shadow"
    );
    Ok(())
}
