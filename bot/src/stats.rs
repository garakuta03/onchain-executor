//! Read-only summaries over the watcher and matcher records.

use crate::{log::utc_day, store::Store};
use anyhow::{Result, ensure};
use rusqlite::{Params, Row, params};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

const DAY_MS: u64 = 86_400_000;
const JST_MS: u64 = 9 * 3_600_000;
const HOUR_MS: u64 = 3_600_000;

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn jst_day(ms: u64) -> String {
    utc_day((ms + JST_MS) / DAY_MS)
}

fn bounds(store: &Store, from: &str, to: &str) -> Result<(i64, i64)> {
    ensure!(
        from.len() == 10 && to.len() == 10 && from <= to,
        "expected an ordered JST date range (YYYY-MM-DD)"
    );
    let (start, end) = store
        .connection()
        .query_row(
            "SELECT unixepoch(?1, '-9 hours') * 1000,
                unixepoch(?2, '+1 day', '-9 hours') * 1000
         WHERE date(?1) = ?1 AND date(?2) = ?2",
            [from, to],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|_| anyhow::anyhow!("invalid JST date range (YYYY-MM-DD)"))?;
    Ok((start, end))
}

fn query<T>(
    store: &Store,
    sql: &str,
    parameters: impl Params,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    Ok(store
        .connection()
        .prepare(sql)?
        .query_map(parameters, map)?
        .collect::<rusqlite::Result<_>>()?)
}

#[derive(Serialize)]
pub struct Gap {
    pub from_ms: i64,
    pub to_ms: i64,
    pub from_block: Option<i64>,
    pub to_block: Option<i64>,
    pub reason: String,
}

#[derive(Serialize)]
pub struct Health {
    pub running: bool,
    pub last_block: Option<u64>,
    pub last_recorded_ms: Option<u64>,
    pub gaps: Vec<Gap>,
    pub gap_window_from_ms: u64,
    pub gap_window_to_ms: u64,
    pub gap_ratio_by_reason: BTreeMap<String, f64>,
    pub rpc_usage_utc_day: String,
    pub rpc_calls_by_method: BTreeMap<String, i64>,
    pub public_rpc_calls: i64,
    pub archive_rpc_calls: i64,
    pub matcher_archive_budget_calls: i64,
}

pub fn health(store: &Store, now_ms: u64) -> Result<Health> {
    let from = now_ms.saturating_sub(HOUR_MS);
    let window_start = i64::try_from(from)?;
    let window_end = i64::try_from(now_ms)?;
    let last = store.last_block_timing()?;
    let running = store.connection().query_row(
        "SELECT EXISTS(SELECT 1 FROM block_timings WHERE recorded_ms BETWEEN ?1 AND ?2 AND recorded_ms > 0)",
        params![(window_end - 30_000).max(0), window_end], |row| row.get(0),
    )?;
    let gaps = query(
        store,
        "SELECT from_ms, to_ms, from_block, to_block, reason FROM gaps
        WHERE from_ms <= ?2 AND to_ms >= ?1 ORDER BY reason, from_ms, to_ms",
        params![window_start, window_end],
        |r| {
            Ok(Gap {
                from_ms: r.get(0)?,
                to_ms: r.get(1)?,
                from_block: r.get(2)?,
                to_block: r.get(3)?,
                reason: r.get(4)?,
            })
        },
    )?;
    let mut coverage = BTreeMap::new();
    for gap in &gaps {
        let (covered_until, duration) = coverage
            .entry(gap.reason.clone())
            .or_insert((window_start, 0i64));
        let end = gap.to_ms.min(window_end);
        *duration += (end - gap.from_ms.max(*covered_until)).max(0);
        *covered_until = (*covered_until).max(end);
    }
    let gap_ratio_by_reason = coverage
        .into_iter()
        .map(|(reason, (_, duration))| {
            (
                reason,
                duration as f64 / now_ms.saturating_sub(from).max(1) as f64,
            )
        })
        .collect();
    let rpc_usage_utc_day = utc_day(now_ms / DAY_MS);
    let rpc_calls_by_method: BTreeMap<String, i64> = query(
        store,
        "SELECT method, count FROM rpc_usage WHERE day = ?1",
        [&rpc_usage_utc_day],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?
    .into_iter()
    .collect();
    let mut public_rpc_calls = 0;
    let matcher_archive_budget_calls = rpc_calls_by_method
        .get("matcher_archive")
        .copied()
        .unwrap_or(0);
    let mut archive_rpc_calls = matcher_archive_budget_calls;
    for (method, count) in &rpc_calls_by_method {
        if method.starts_with("archive:") {
            archive_rpc_calls += count;
        } else if method != "matcher_archive" {
            public_rpc_calls += count;
        }
    }
    Ok(Health {
        running,
        last_block: last.map(|(block, _)| block),
        last_recorded_ms: last.map(|(_, time)| time),
        gaps,
        gap_window_from_ms: from,
        gap_window_to_ms: now_ms,
        gap_ratio_by_reason,
        rpc_usage_utc_day,
        rpc_calls_by_method,
        public_rpc_calls,
        archive_rpc_calls,
        matcher_archive_budget_calls,
    })
}

#[derive(Default, Serialize)]
pub struct DailyRow {
    pub day: String,
    pub protocol: String,
    pub opportunities: i64,
    pub closed_without_liquidation: i64,
    pub classes: BTreeMap<String, i64>,
    pub received_classes: BTreeMap<String, i64>,
    pub expected_profit_usd: f64,
    pub live_matched_profit_usd: f64,
    pub live_winner_gas_profit_usd: f64,
    pub after_the_fact_profit_usd: f64,
    pub events: i64,
    pub borrowers: i64,
    pub transactions: i64,
}

// A watch episode's last observed state can be liquidated in the next block.
const MATCHED_ACTUAL: &str = "a.protocol = o.protocol AND a.borrower = o.borrower
    AND a.block BETWEEN o.first_block AND min(o.last_block + 1, coalesce(o.closed_block, o.last_block + 1))";

pub fn daily(store: &Store, from: &str, to: &str) -> Result<Vec<DailyRow>> {
    let range = bounds(store, from, to)?;
    let mut days = BTreeMap::new();
    let opportunity_sql = format!(
        "WITH episodes AS (
            SELECT date(o.opened_ms / 1000.0, 'unixepoch', '+9 hours') AS day, o.protocol,
                o.closed_block IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM actual_liquidations a WHERE {MATCHED_ACTUAL}
                ) AS closed_without_liquidation,
                (SELECT max(t.net_usd) FROM trials t WHERE t.protocol = o.protocol
                 AND t.borrower = o.borrower AND t.state_block BETWEEN o.first_block AND o.last_block
                 AND t.error IS NULL AND t.net_usd > 0) AS best
            FROM opportunities o WHERE o.opened_ms >= ?1 AND o.opened_ms < ?2
         ) SELECT day, protocol, count(*), sum(closed_without_liquidation), coalesce(sum(best), 0.0)
           FROM episodes GROUP BY day, protocol");
    for row in query(store, &opportunity_sql, params![range.0, range.1], |r| {
        Ok(DailyRow {
            day: r.get(0)?,
            protocol: r.get(1)?,
            opportunities: r.get(2)?,
            closed_without_liquidation: r.get(3)?,
            expected_profit_usd: r.get(4)?,
            ..DailyRow::default()
        })
    })? {
        days.insert((row.day.clone(), row.protocol.clone()), row);
    }
    let actual_sql = "WITH events AS (
        SELECT *, date(block_time_ms / 1000.0, 'unixepoch', '+9 hours') AS day
        FROM actual_liquidations WHERE block_time_ms >= ?1 AND block_time_ms < ?2
    ) SELECT day, protocol, count(*), count(DISTINCT borrower), count(DISTINCT tx_hash),
        sum(max(coalesce(live_net_usd, 0), 0)), sum(max(coalesce(winner_net_usd, 0), 0)),
        sum(max(coalesce(estimate_net_usd, 0), 0)),
        (SELECT json_group_object(class, n) FROM (
            SELECT class, count(*) AS n FROM events e WHERE e.day = a.day AND e.protocol = a.protocol GROUP BY class
        )),
        (SELECT json_group_object(received_class, n) FROM (
            SELECT received_class, count(*) AS n FROM events e
            WHERE e.day = a.day AND e.protocol = a.protocol AND received_class IS NOT NULL GROUP BY received_class
        ))
        FROM events a GROUP BY day, protocol";
    for (day, protocol, events, borrowers, transactions, live, winner, replay, classes, received) in
        query(store, actual_sql, params![range.0, range.1], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
            ))
        })?
    {
        let row = days
            .entry((day.clone(), protocol.clone()))
            .or_insert_with(|| DailyRow {
                day,
                protocol,
                ..DailyRow::default()
            });
        row.events = events;
        row.borrowers = borrowers;
        row.transactions = transactions;
        row.live_matched_profit_usd = live;
        row.live_winner_gas_profit_usd = winner;
        row.after_the_fact_profit_usd = replay;
        row.classes = serde_json::from_str(&classes)?;
        row.received_classes = serde_json::from_str(&received)?;
    }
    Ok(days.into_values().collect())
}

#[derive(Serialize)]
pub struct OpportunityRow {
    pub protocol: String,
    pub borrower: String,
    pub first_block: i64,
    pub last_block: i64,
    pub opened_ms: i64,
    pub closed_block: Option<i64>,
    pub trial_count: i64,
    pub best_net_usd: Option<f64>,
    pub latest_trial_error: Option<String>,
    pub liquidation_block: Option<i64>,
    pub liquidation_class: Option<String>,
    pub blocks_to_liquidation: Option<i64>,
}

pub fn recent(store: &Store, limit: u32) -> Result<Vec<OpportunityRow>> {
    let trials = "t.protocol = o.protocol AND t.borrower = o.borrower
        AND t.state_block BETWEEN o.first_block AND o.last_block";
    let sql = format!(
        "SELECT o.protocol, '0x' || lower(hex(o.borrower)), o.first_block, o.last_block, o.opened_ms,
                o.closed_block, (SELECT count(*) FROM trials t WHERE {trials}),
                (SELECT max(net_usd) FROM trials t WHERE {trials} AND t.error IS NULL),
                (SELECT error FROM trials t WHERE {trials} ORDER BY t.state_block DESC, t.finished_ms DESC, t.rowid DESC LIMIT 1),
                a.block, a.class, a.block - o.first_block
         FROM (SELECT * FROM opportunities ORDER BY opened_ms DESC, rowid DESC LIMIT ?1) o
         LEFT JOIN actual_liquidations a ON a.rowid = (
             SELECT a.rowid FROM actual_liquidations a WHERE {MATCHED_ACTUAL}
             ORDER BY a.block, a.tx_index, a.log_index LIMIT 1
         ) ORDER BY o.opened_ms DESC");
    query(store, &sql, [limit], |r| {
        Ok(OpportunityRow {
            protocol: r.get(0)?,
            borrower: r.get(1)?,
            first_block: r.get(2)?,
            last_block: r.get(3)?,
            opened_ms: r.get(4)?,
            closed_block: r.get(5)?,
            trial_count: r.get(6)?,
            best_net_usd: r.get(7)?,
            latest_trial_error: r.get(8)?,
            liquidation_block: r.get(9)?,
            liquidation_class: r.get(10)?,
            blocks_to_liquidation: r.get(11)?,
        })
    })
}

#[derive(Serialize)]
pub struct Latency {
    pub samples: usize,
    pub median: Option<f64>,
    pub p95: Option<f64>,
}

fn latency(mut values: Vec<f64>) -> Latency {
    values.sort_unstable_by(f64::total_cmp);
    let samples = values.len();
    let median = values
        .get(samples / 2)
        .map(|middle| (*middle + values[(samples - 1) / 2]) / 2.0);
    let p95 = values
        .get((samples * 95).div_ceil(100).saturating_sub(1))
        .copied();
    Latency {
        samples,
        median,
        p95,
    }
}

#[derive(Serialize)]
pub struct MissSummary {
    pub reasons: BTreeMap<String, i64>,
    pub after_the_fact_profit_usd: f64,
    pub receive_delay_ms: Latency,
    pub judge_ms: Latency,
    pub trial_ms: Latency,
}

pub fn report(store: &Store, from: &str, to: &str) -> Result<(Vec<DailyRow>, MissSummary)> {
    let snapshot = store.connection().unchecked_transaction()?;
    let result = (daily(store, from, to)?, misses(store, from, to)?);
    snapshot.commit()?;
    Ok(result)
}

pub fn misses(store: &Store, from: &str, to: &str) -> Result<MissSummary> {
    let (start, end) = bounds(store, from, to)?;
    let buckets = query(store,
        "SELECT coalesce(reason, class) AS label, count(*), sum(max(coalesce(estimate_net_usd, 0), 0))
         FROM actual_liquidations WHERE block_time_ms >= ?1 AND block_time_ms < ?2
         AND class IN ('MidBlock', 'Missed', 'Late', 'Unprofitable') GROUP BY label",
        params![start, end], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, f64>(2)?)))?;
    let mut reasons = BTreeMap::new();
    let mut after_the_fact_profit_usd = 0.0;
    for (reason, count, profit) in buckets {
        reasons.insert(reason, count);
        after_the_fact_profit_usd += profit;
    }
    let mut receive = Vec::new();
    let mut judge = Vec::new();
    let mut trial = Vec::new();
    let mut stmt = store.connection().prepare(
        "SELECT recv_delay_ms, judge_ms, trial_ms
        FROM block_timings WHERE recorded_ms >= ?1 AND recorded_ms < ?2 AND recorded_ms > 0",
    )?;
    let mut timings = stmt.query(params![start, end])?;
    while let Some(row) = timings.next()? {
        receive.push(row.get(0)?);
        judge.push(row.get(1)?);
        trial.push(row.get(2)?);
    }
    Ok(MissSummary {
        reasons,
        after_the_fact_profit_usd,
        receive_delay_ms: latency(receive),
        judge_ms: latency(judge),
        trial_ms: latency(trial),
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gap_ratio_counts_downtime() {
        let store = Store::open(":memory:").unwrap();
        store
            .record_gap(60_000, 420_000, 1, 10, "downtime")
            .unwrap();
        store
            .record_gap(120_000, 240_000, 3, 6, "downtime")
            .unwrap();
        store.record_gap(0, 180_000, 1, 3, "warmup").unwrap();
        store
            .connection()
            .execute(
                "INSERT INTO block_timings VALUES (10, 0, 0, 0, 3599999)",
                [],
            )
            .unwrap();
        store.add_rpc_usage("1970-01-01", "eth_call", 8).unwrap();
        store
            .add_rpc_usage("1970-01-01", "archive:eth_call", 3)
            .unwrap();
        store
            .add_rpc_usage("1970-01-01", "matcher_archive", 5)
            .unwrap();
        let health = health(&store, 3_600_000).unwrap();
        assert_eq!(health.public_rpc_calls, 8);
        assert_eq!(health.archive_rpc_calls, 8);
        assert_eq!(health.matcher_archive_budget_calls, 5);
        assert_eq!(health.gap_ratio_by_reason["downtime"], 0.1);
        assert_eq!(health.gap_ratio_by_reason["warmup"], 0.05);
        assert!(health.running);
        assert_eq!(health.last_block, Some(10));
    }

    #[test]
    fn live_and_after_the_fact_profit_are_separate() {
        let store = Store::open(":memory:").unwrap();
        store
            .connection()
            .execute_batch(
                "INSERT INTO opportunities VALUES ('Venus', X'01', 1, 3, 54000000, 4),
                 ('Venus', X'02', 1, 1, 54000001, 2);
             INSERT INTO trials
             (protocol, borrower, state_block, head_received_ms, started_ms, finished_ms,
              debt, collateral, repay, gas_used, gas_estimated, gas_price, net_usd)
             VALUES ('Venus', X'01', 1, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 9),
                    ('Venus', X'01', 2, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 12),
                    ('Venus', X'02', 1, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', -20);
             INSERT INTO actual_liquidations
             (protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms,
              borrower, liquidator, debt, collateral, repay, gas_price, class, reason,
              live_net_usd, estimate_net_usd)
             VALUES ('Venus', X'01', 0, 4, 0, 54000100, 0, X'01', X'02', X'01', X'02', '1', '1',
                     'InTime', 'profitable trial', 6, NULL),
                    ('Venus', X'01', 1, 4, 0, 54000100, 0, X'01', X'02', X'01', X'02', '1', '1',
                     'Late', 'deadline', NULL, 25),
                    ('Venus', X'02', 0, 5, 0, 54000200, 0, X'01', X'02', X'01', X'02', '1', '1',
                     'Missed', 'downtime', NULL, -5);
             INSERT INTO block_timings VALUES (1, -1, 2, 10, 54000000), (2, 7, 6, 20, 54000100);",
            )
            .unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.expected_profit_usd, 12.0);
        assert_eq!(row.live_matched_profit_usd, 6.0);
        assert_eq!(row.after_the_fact_profit_usd, 25.0);
        assert_eq!((row.opportunities, row.closed_without_liquidation), (2, 1));
        assert_eq!((row.events, row.borrowers, row.transactions), (3, 1, 2));
        assert_eq!(row.classes["Late"], 1);
        let misses = misses(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(misses.reasons["deadline"], 1);
        assert_eq!(misses.reasons["downtime"], 1);
        assert_eq!(misses.after_the_fact_profit_usd, 25.0);
        assert_eq!(misses.receive_delay_ms.median, Some(3.0));
        assert_eq!(misses.receive_delay_ms.p95, Some(7.0));
        let latest = recent(&store, 2).unwrap();
        assert_eq!(latest[0].borrower, "0x02");
        assert_eq!(latest[0].liquidation_block, None);
        assert_eq!(latest[1].liquidation_block, Some(4));
        assert_eq!(latest[1].blocks_to_liquidation, Some(3));
        assert_eq!(latest[1].trial_count, 2);
    }

    #[test]
    fn empty_db_returns_zeros_not_errors() {
        let store = Store::open(":memory:").unwrap();
        let health = health(&store, 3_600_000).unwrap();
        assert!(!health.running);
        assert_eq!(health.last_block, None);
        assert_eq!(health.archive_rpc_calls, 0);
        assert_eq!(health.public_rpc_calls, 0);
        assert!(health.gaps.is_empty());
        assert!(
            daily(&store, "1970-01-01", "1970-01-01")
                .unwrap()
                .is_empty()
        );
        assert!(recent(&store, 10).unwrap().is_empty());
        let summary = misses(&store, "1970-01-01", "1970-01-01").unwrap();
        assert_eq!(summary.after_the_fact_profit_usd, 0.0);
        assert_eq!(summary.receive_delay_ms.samples, 0);
    }
}
