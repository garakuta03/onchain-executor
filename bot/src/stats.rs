//! Read-only summaries over the watcher and matcher records.

pub mod export;
mod near;
mod overview;
pub use near::{NearList, Outlook, near, outlook};
pub use overview::{Overview, Window, hourly_latency, overview};

use crate::{log::utc_day, store::Store};
use anyhow::{Result, ensure};
use rusqlite::{Params, Row, params};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

const DAY_MS: u64 = 86_400_000;
const HOUR_MS: u64 = 3_600_000;
const JST_MS: u64 = 9 * HOUR_MS;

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
    pub ongoing: bool,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct GapCoverage {
    pub from_ms: i64,
    pub to_ms: i64,
    pub count_by_reason: BTreeMap<String, usize>,
    pub ratio_by_reason: BTreeMap<String, f64>,
    pub union_ratio: f64,
}

fn observed_timing(store: &Store, now: i64) -> Result<Option<(u64, i64)>> {
    use rusqlite::OptionalExtension;
    Ok(store.connection().query_row(
        "SELECT block, recorded_ms FROM block_timings WHERE recorded_ms > 0 AND recorded_ms <= ?1
         ORDER BY recorded_ms DESC, rowid DESC LIMIT 1",
        [now], |r| Ok((r.get::<_, i64>(0)? as u64, r.get(1)?)),
    ).optional()?)
}

fn ongoing_gap(now: i64, last_recorded: Option<i64>) -> Option<Gap> {
    last_recorded
        .filter(|last| now - last > 30_000)
        .map(|last| Gap {
            from_ms: last,
            to_ms: now,
            from_block: None,
            to_block: None,
            reason: "downtime".into(),
            ongoing: true,
        })
}

fn read_gap(r: &Row<'_>) -> rusqlite::Result<Gap> {
    Ok(Gap {
        from_ms: r.get(0)?,
        to_ms: r.get(1)?,
        from_block: r.get(2)?,
        to_block: r.get(3)?,
        reason: r.get(4)?,
        ongoing: false,
    })
}

fn gap_coverage(
    store: &Store,
    start: i64,
    end: i64,
    now: i64,
    ongoing: Option<Gap>,
) -> Result<GapCoverage> {
    let end = end.min(now).max(start);
    let mut gaps = if end > start {
        query(
            store,
            "SELECT from_ms, to_ms, from_block, to_block, reason FROM gaps
             WHERE to_ms >= ?1 AND (to_ms > ?1 OR from_ms = ?1) AND from_ms < ?2",
            params![start, end],
            read_gap,
        )?
    } else {
        Vec::new()
    };
    if let Some(gap) = ongoing
        && gap.from_ms < end
        && start < end
    {
        gaps.push(gap);
    }
    gaps.sort_by_key(|gap| (gap.from_ms, gap.to_ms));
    let mut reasons = BTreeMap::new();
    let mut union = (start, 0);
    fn accumulate((until, total): &mut (i64, i64), from: i64, to: i64) {
        *total += (to - from.max(*until)).max(0);
        *until = (*until).max(to);
    }
    for gap in &gaps {
        let (count, coverage) = reasons.entry(gap.reason.clone()).or_insert((0, (start, 0)));
        *count += 1;
        let to = gap.to_ms.min(end);
        accumulate(coverage, gap.from_ms, to);
        accumulate(&mut union, gap.from_ms, to);
    }
    let span = (end - start).max(1) as f64;
    let count_by_reason = reasons
        .iter()
        .map(|(reason, (count, _))| (reason.clone(), *count))
        .collect();
    let ratio_by_reason = reasons
        .into_iter()
        .map(|(reason, (_, (_, duration)))| (reason, duration as f64 / span))
        .collect();
    Ok(GapCoverage {
        from_ms: start,
        to_ms: end,
        count_by_reason,
        ratio_by_reason,
        union_ratio: union.1 as f64 / span,
    })
}

#[derive(Serialize)]
pub struct SendHealth {
    pub armed: bool,
    pub armed_until_ms: Option<u64>,
    pub balance_warning: bool,
    pub disabled: bool,
    pub mode: String,
    pub stop_file: bool,
    pub consecutive_failures: u32,
    pub failed_gas_usd: f64,
    pub in_flight: bool,
}
fn send_health(store: &Store, now: u64) -> Result<SendHealth> {
    let db = store.connection();
    // A phase 2 watcher has no send tables. Read-only clients cannot migrate it.
    let has_sends = db.table_exists(None, "sends")?;
    let ctx = if has_sends {
        {
            let none = alloy::primitives::Address::ZERO;
            crate::send::context(db, now, none, none)?
        }
    } else {
        crate::send::Context::default()
    };
    let mode: String = if has_sends {
        db.query_row(
            "SELECT coalesce((SELECT mode FROM send_runtime),'off')",
            [],
            |r| r.get(0),
        )?
    } else {
        "unavailable_mode".into()
    };
    let stop_file = db
        .path()
        .filter(|s| !s.is_empty())
        .map(|s| std::path::Path::new(s).with_file_name("STOP").try_exists())
        .transpose()?
        .unwrap_or(false);
    let live = mode == "live";
    let armed_until_ms = db
        .path()
        .filter(|s| live && !s.is_empty())
        .and_then(|s| crate::send::expiry(&std::path::Path::new(s).with_file_name("ARMED")));
    let (balance_warning, disabled) = if live && db.table_exists(None, "send_live")? {
        db.query_row(
            "SELECT balance_warning,disabled FROM send_live WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?
    } else {
        (false, false)
    };
    Ok(SendHealth {
        armed: crate::send::active(armed_until_ms, now),
        armed_until_ms,
        balance_warning,
        disabled,
        mode,
        stop_file,
        consecutive_failures: ctx.consecutive_failures,
        failed_gas_usd: ctx.failed_gas_usd,
        in_flight: ctx.in_flight,
    })
}

pub fn recent_sends(store: &Store, limit: u32) -> Result<serde_json::Value> {
    use serde_json::json;
    let mut stmt = store.connection().prepare(
        "SELECT id,mode,created_ms,block,protocol,borrower,debt,collateral,repay,
            gross_usd,gas_usd,nonce,gas_price,tx_hash,status,reason,gas_used,
            failed_gas_usd,profit,latency_ms FROM sends ORDER BY id DESC LIMIT ?",
    )?;
    let mut skips = BTreeMap::<String, usize>::new();
    let mut rows = stmt.query([limit])?;
    let mut sends = Vec::new();
    while let Some(r) = rows.next()? {
        if let Some(reason) = r.get::<_, Option<String>>("reason")? {
            *skips.entry(reason).or_default() += 1
        }
        let mut obj = serde_json::Map::new();
        for (i, name) in r.as_ref().column_names().enumerate() {
            use rusqlite::types::ValueRef;
            let v = match r.get_ref(i)? {
                ValueRef::Null => serde_json::Value::Null,
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(n) => json!(n),
                ValueRef::Text(s) => json!(std::str::from_utf8(s)?),
                ValueRef::Blob(b) => json!(alloy::primitives::hex::encode_prefixed(b)),
            };
            obj.insert(name.to_string(), v);
        }
        sends.push(obj);
    }
    Ok(json!({"sends":sends,"skip_counts":skips}))
}

#[derive(Serialize)]
pub struct Health {
    pub send: SendHealth,
    pub running: bool,
    pub last_block: Option<u64>,
    pub last_recorded_ms: Option<u64>,
    pub gaps: Vec<Gap>,
    pub gap_window_from_ms: u64,
    pub gap_window_to_ms: u64,
    pub gap_count_by_reason: BTreeMap<String, usize>,
    pub gap_ratio_by_reason: BTreeMap<String, f64>,
    pub rpc_usage_utc_day: String,
    pub rpc_calls_by_method: BTreeMap<String, i64>,
    pub public_rpc_calls: i64,
    pub archive_rpc_calls: i64,
    pub matcher_archive_budget_calls: i64,
    pub liquidation_cursor_lag_blocks: Option<u64>,
    pub pending_liquidation_events: i64,
    pub oldest_pending_liquidation_age_ms: Option<u64>,
    pub month_to_date_archive_calls: i64,
    pub nodereal_usage: Option<crate::nodereal::Usage>,
}

pub fn health(store: &Store, now_ms: u64) -> Result<Health> {
    let from = now_ms.saturating_sub(HOUR_MS);
    let window_start = i64::try_from(from)?;
    let window_end = i64::try_from(now_ms)?;
    let observed = observed_timing(store, window_end)?;
    let last = match observed {
        Some((block, time)) => Some((block, time as u64)),
        None => store.last_block_timing()?,
    };
    let running = observed.is_some_and(|(_, time)| window_end - time <= 30_000);
    let last_recorded = observed.map(|(_, time)| time);
    let coverage = gap_coverage(
        store,
        window_start,
        window_end,
        window_end,
        ongoing_gap(window_end, last_recorded),
    )?;
    let ongoing = ongoing_gap(window_end, last_recorded);
    let mut gaps = query(
        store,
        "SELECT from_ms, to_ms, from_block, to_block, reason FROM gaps
         WHERE from_ms <= ?1 ORDER BY from_ms DESC, rowid DESC LIMIT ?2",
        params![window_end, 20 - i64::from(ongoing.is_some())],
        read_gap,
    )?;
    if let Some(gap) = ongoing {
        gaps.insert(0, gap);
    }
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
    let liquidation_cursor_lag_blocks = store
        .cursor(crate::matcher::OBSERVED)?
        .zip(store.cursor(crate::matcher::CURSOR)?)
        .map(|(head, cursor)| head.saturating_sub(cursor));
    let (pending_liquidation_events, oldest_pending): (i64, Option<i64>) =
        store.connection().query_row(
            "SELECT count(*), min(block_time_ms) FROM actual_liquidations WHERE class = 'Pending'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
    let month_to_date_archive_calls = store.month_archive_calls(&rpc_usage_utc_day)?;
    Ok(Health {
        send: send_health(store, now_ms)?,
        running,
        last_block: last.map(|(block, _)| block),
        last_recorded_ms: last.map(|(_, time)| time),
        gaps,
        gap_window_from_ms: from,
        gap_window_to_ms: now_ms,
        gap_count_by_reason: coverage.count_by_reason,
        gap_ratio_by_reason: coverage.ratio_by_reason,
        nodereal_usage: store.nodereal_usage(&rpc_usage_utc_day[..7])?,
        rpc_usage_utc_day,
        rpc_calls_by_method,
        public_rpc_calls,
        archive_rpc_calls,
        matcher_archive_budget_calls,
        liquidation_cursor_lag_blocks,
        pending_liquidation_events,
        oldest_pending_liquidation_age_ms: oldest_pending
            .map(|time| now_ms.saturating_sub(time as u64)),
        month_to_date_archive_calls,
    })
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct ReplayCounts {
    pub estimated: i64,
    pub pending: i64,
    pub completed_without_estimate: i64,
}

const REPLAY_CLASSES: &str = "class IN ('MidBlock', 'Missed', 'Late')";

#[derive(Default)]
struct Profits {
    live: f64,
    winner_gas: f64,
    replay: f64,
}

fn matched_profits(
    store: &Store,
    (start, end): (i64, i64),
    by_day: bool,
) -> Result<Vec<(String, String, Profits)>> {
    query(store,
        "WITH events AS (
            SELECT *, CASE WHEN ?3 THEN date(block_time_ms / 1000.0, 'unixepoch', '+9 hours') ELSE '' END AS day
            FROM actual_liquidations WHERE block_time_ms >= ?1 AND block_time_ms < ?2
              AND class <> 'Unresolved'
         ), best AS (
            SELECT day, protocol, max(live_net_usd) AS live, max(winner_net_usd) AS winner, 0 AS replay
            FROM events WHERE live_net_usd > 0 OR winner_net_usd > 0
            GROUP BY day, protocol, borrower, coalesce(json_extract(facts, '$.selected_state_block'), block - 1)
            UNION ALL
            SELECT day, protocol, 0, 0, max(estimate_net_usd)
            FROM events WHERE estimate_net_usd > 0
            GROUP BY day, protocol, borrower, coalesce(json_extract(estimate_detail, '$.state_block'),
                CASE WHEN class = 'MidBlock' THEN block ELSE block - 1 END)
         ) SELECT day, protocol, sum(max(coalesce(live, 0), 0)), sum(max(coalesce(winner, 0), 0)), sum(replay)
           FROM best GROUP BY day, protocol",
        params![start,end,by_day], |r| Ok((r.get(0)?, r.get(1)?, Profits {
            live: r.get(2)?, winner_gas: r.get(3)?, replay: r.get(4)?,
        })))
}

#[derive(Default, Serialize)]
pub struct DailyRow {
    pub day: String,
    pub protocol: String,
    pub opportunities: i64,
    pub opportunity_borrowers: i64,
    pub closed_without_liquidation: i64,
    pub unknown_outcome: i64,
    pub classes: BTreeMap<String, i64>,
    pub received_classes: BTreeMap<String, i64>,
    pub simulated_profit_on_liquidated_opportunities_usd: f64,
    pub profitable_never_liquidated_borrowers: i64,
    pub profitable_never_liquidated_usd: f64,
    pub live_matched_profit_usd: f64,
    pub live_winner_gas_profit_usd: f64,
    pub after_the_fact_profit_usd: f64,
    pub replays: ReplayCounts,
    pub events: i64,
    pub borrowers: i64,
    pub transactions: i64,
}

// A watch episode's last observed state can be liquidated in the next block.
const MATCHED_ACTUAL: &str = "a.protocol = o.protocol AND a.borrower = o.borrower
    AND a.block BETWEEN o.first_block AND coalesce(o.closed_block, o.last_block + 1)";

pub fn daily(store: &Store, from: &str, to: &str) -> Result<Vec<DailyRow>> {
    let range = bounds(store, from, to)?;
    let mut days = BTreeMap::new();
    let has_restart_markers: bool = store.connection().query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'restart_closed_opportunities')",
        [],
        |r| r.get(0),
    )?;
    let restart_marker = if has_restart_markers {
        "OR EXISTS (SELECT 1 FROM restart_closed_opportunities r
            WHERE r.protocol = o.protocol AND r.borrower = o.borrower AND r.first_block = o.first_block)"
    } else {
        ""
    };
    let opportunity_sql = format!(
        "WITH episodes AS (
            SELECT date(o.opened_ms / 1000.0, 'unixepoch', '+9 hours') AS day, o.protocol, o.borrower,
                o.closed_block,
                EXISTS (SELECT 1 FROM actual_liquidations a WHERE {MATCHED_ACTUAL}) AS liquidated,
                (?3 IS NULL OR o.closed_block > ?3 OR EXISTS (
                    SELECT 1 FROM gaps g
                    WHERE g.reason IN ('downtime', 'restart')
                      AND g.to_block > o.first_block AND g.from_block < o.closed_block
                ) OR EXISTS (
                    SELECT 1 FROM gaps g
                    WHERE g.reason IN ('downtime', 'restart')
                      AND g.from_block IS NULL AND g.to_ms >= o.opened_ms
                      AND g.from_ms <= (SELECT recorded_ms FROM block_timings b
                        WHERE b.block >= o.closed_block AND b.recorded_ms > 0
                        ORDER BY b.block, b.recorded_ms LIMIT 1)
                ) {restart_marker}) AS interrupted,
                (SELECT max(t.net_usd) FROM trials t WHERE t.protocol = o.protocol
                 AND t.borrower = o.borrower AND t.state_block BETWEEN o.first_block AND o.last_block
                 AND t.error IS NULL AND t.net_usd > 0) AS best,
                (SELECT max(t.net_usd) FROM trials t WHERE t.protocol = o.protocol
                 AND t.borrower = o.borrower AND t.state_block BETWEEN o.first_block AND o.last_block
                 AND t.error IS NULL AND t.net_usd > 0 AND t.state_block < (
                    SELECT max(a.block) FROM actual_liquidations a
                    WHERE {MATCHED_ACTUAL} AND a.class <> 'Unresolved'
                 )) AS matched_best
            FROM opportunities o WHERE o.opened_ms >= ?1 AND o.opened_ms < ?2
         ), borrowers AS (
             SELECT day, protocol, borrower, count(*) AS episodes,
                 sum(closed_block IS NOT NULL AND NOT liquidated AND NOT interrupted) AS closed,
                 sum(closed_block IS NOT NULL AND NOT liquidated AND interrupted) AS unknown,
                 max(liquidated) AS liquidated, max(best) AS best, max(matched_best) AS matched_best
             FROM episodes GROUP BY day, protocol, borrower
         ) SELECT day, protocol, sum(episodes), count(*), sum(closed), sum(unknown),
                  coalesce(sum(matched_best), 0.0),
                  count(best) FILTER (WHERE NOT liquidated),
                  coalesce(sum(best) FILTER (WHERE NOT liquidated), 0.0)
           FROM borrowers GROUP BY day, protocol");
    let cursor = store
        .cursor(crate::matcher::CURSOR)?
        .map(i64::try_from)
        .transpose()?;
    for row in query(
        store,
        &opportunity_sql,
        params![range.0, range.1, cursor],
        |r| {
            Ok(DailyRow {
                day: r.get(0)?,
                protocol: r.get(1)?,
                opportunities: r.get(2)?,
                opportunity_borrowers: r.get(3)?,
                closed_without_liquidation: r.get(4)?,
                unknown_outcome: r.get(5)?,
                simulated_profit_on_liquidated_opportunities_usd: r.get(6)?,
                profitable_never_liquidated_borrowers: r.get(7)?,
                profitable_never_liquidated_usd: r.get(8)?,
                ..DailyRow::default()
            })
        },
    )? {
        days.insert((row.day.clone(), row.protocol.clone()), row);
    }
    let actual_sql = format!("WITH events AS (
        SELECT *, date(block_time_ms / 1000.0, 'unixepoch', '+9 hours') AS day
        FROM actual_liquidations WHERE block_time_ms >= ?1 AND block_time_ms < ?2
    ) SELECT day, protocol, count(*), count(DISTINCT borrower), count(DISTINCT tx_hash),
        count(*) FILTER (WHERE estimate_net_usd IS NOT NULL),
        count(*) FILTER (WHERE {REPLAY_CLASSES} AND estimate_net_usd IS NULL AND estimate_detail IS NULL),
        count(*) FILTER (WHERE {REPLAY_CLASSES} AND estimate_net_usd IS NULL AND estimate_detail IS NOT NULL),
        (SELECT json_group_object(class, n) FROM (
            SELECT class, count(*) AS n FROM events e WHERE e.day = a.day AND e.protocol = a.protocol GROUP BY class
        )),
        (SELECT json_group_object(received_class, n) FROM (
            SELECT received_class, count(*) AS n FROM events e
            WHERE e.day = a.day AND e.protocol = a.protocol AND received_class IS NOT NULL GROUP BY received_class
        ))
        FROM events a GROUP BY day, protocol");
    for (day, protocol, events, borrowers, transactions, replays, classes, received) in
        query(store, &actual_sql, params![range.0, range.1], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                ReplayCounts {
                    estimated: r.get(5)?,
                    pending: r.get(6)?,
                    completed_without_estimate: r.get(7)?,
                },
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
        row.replays = replays;
        row.classes = serde_json::from_str(&classes)?;
        row.received_classes = serde_json::from_str(&received)?;
    }
    for (day, protocol, profit) in matched_profits(store, range, true)? {
        if let Some(row) = days.get_mut(&(day, protocol)) {
            row.live_matched_profit_usd = profit.live;
            row.live_winner_gas_profit_usd = profit.winner_gas;
            row.after_the_fact_profit_usd = profit.replay;
        }
    }
    Ok(days.into_values().collect())
}

#[derive(Serialize)]
pub struct DailySummary {
    pub rows: Vec<DailyRow>,
    pub coverage: GapCoverage,
}

pub fn daily_summary(store: &Store, from: &str, to: &str) -> Result<DailySummary> {
    daily_summary_at(store, from, to, now_ms())
}

fn daily_summary_at(store: &Store, from: &str, to: &str, now: u64) -> Result<DailySummary> {
    let (start, end) = bounds(store, from, to)?;
    let rows = daily(store, from, to)?;
    Ok(DailySummary {
        rows,
        coverage: coverage_at(store, start, end, now)?,
    })
}

fn coverage_at(store: &Store, start: i64, end: i64, now: u64) -> Result<GapCoverage> {
    let now = i64::try_from(now)?;
    let last = observed_timing(store, now)?.map(|(_, time)| time);
    gap_coverage(store, start, end, now, ongoing_gap(now, last))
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
    pub replays: ReplayCounts,
    pub coverage: GapCoverage,
    pub receive_delay_ms: Latency,
    pub judge_ms: Latency,
    pub trial_ms: Latency,
}

pub fn report(store: &Store, from: &str, to: &str) -> Result<(DailySummary, MissSummary)> {
    let snapshot = store.connection().unchecked_transaction()?;
    let now = now_ms();
    let result = (
        daily_summary_at(store, from, to, now)?,
        misses_at(store, from, to, now)?,
    );
    snapshot.commit()?;
    Ok(result)
}

pub fn misses(store: &Store, from: &str, to: &str) -> Result<MissSummary> {
    misses_at(store, from, to, now_ms())
}

struct ClassBucket {
    class: String,
    reason: String,
    count: i64,
    replays: ReplayCounts,
    profit_usd: Option<f64>,
}

// Share the liquidation aggregation without sorting a full day of latency
// samples on every dashboard refresh.
fn class_buckets(store: &Store, start: i64, end: i64) -> Result<Vec<ClassBucket>> {
    let sql = format!(
        "SELECT class, coalesce(reason, class), count(*),
                count(*) FILTER (WHERE estimate_net_usd IS NOT NULL),
                count(*) FILTER (WHERE {REPLAY_CLASSES} AND estimate_net_usd IS NULL AND estimate_detail IS NULL),
                count(*) FILTER (WHERE {REPLAY_CLASSES} AND estimate_net_usd IS NULL AND estimate_detail IS NOT NULL),
                sum(coalesce(live_net_usd, estimate_net_usd))
         FROM actual_liquidations WHERE block_time_ms >= ?1 AND block_time_ms < ?2
         GROUP BY class, reason");
    query(store, &sql, params![start, end], |r| {
        Ok(ClassBucket {
            class: r.get(0)?,
            reason: r.get(1)?,
            count: r.get(2)?,
            replays: ReplayCounts {
                estimated: r.get(3)?,
                pending: r.get(4)?,
                completed_without_estimate: r.get(5)?,
            },
            profit_usd: r.get(6)?,
        })
    })
}

fn misses_at(store: &Store, from: &str, to: &str, now: u64) -> Result<MissSummary> {
    let (start, end) = bounds(store, from, to)?;
    let mut reasons = BTreeMap::new();
    let mut replays = ReplayCounts::default();
    for bucket in class_buckets(store, start, end)? {
        let ClassBucket {
            class,
            reason,
            count,
            replays: counts,
            ..
        } = bucket;
        if !matches!(
            class.as_str(),
            "MidBlock" | "Missed" | "Late" | "Unprofitable" | "Unresolved"
        ) {
            continue;
        }
        let label = if class == "Unprofitable" {
            reason
                .split(['(', ':'])
                .next()
                .unwrap_or(&reason)
                .trim()
                .to_owned()
        } else {
            reason
        };
        *reasons.entry(label).or_insert(0) += count;
        replays.estimated += counts.estimated;
        replays.pending += counts.pending;
        replays.completed_without_estimate += counts.completed_without_estimate;
    }
    let after_the_fact_profit_usd = matched_profits(store, (start, end), false)?
        .into_iter()
        .map(|(_, _, profit)| profit.replay)
        .sum();
    let mut receive = Vec::new();
    let mut judge = Vec::new();
    let mut stmt = store.connection().prepare(
        "SELECT recv_delay_ms, judge_ms
        FROM block_timings WHERE recorded_ms >= ?1 AND recorded_ms < ?2 AND recorded_ms > 0",
    )?;
    let mut timings = stmt.query(params![start, end])?;
    while let Some(row) = timings.next()? {
        receive.push(row.get(0)?);
        judge.push(row.get(1)?);
    }
    let trial = query(store,
        "SELECT max(finished_ms - started_ms) FROM trials
         WHERE finished_ms >= ?1 AND finished_ms < ?2 AND started_ms > 0 AND finished_ms >= started_ms
         GROUP BY protocol, borrower, state_block",
        params![start,end], |r| r.get(0))?;
    Ok(MissSummary {
        reasons,
        after_the_fact_profit_usd,
        replays,
        coverage: coverage_at(store, start, end, now)?,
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
                 ('Venus', X'02', 1, 1, 54000001, 2),
                 ('Venus', X'01', 6, 6, 54000300, 7),
                 ('Venus', X'02', 3, 3, 54000200, 4);
             INSERT INTO trials
             (protocol, borrower, state_block, head_received_ms, started_ms, finished_ms,
              debt, collateral, repay, gas_used, gas_estimated, gas_price, net_usd)
             VALUES ('Venus', X'01', 1, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 9),
                    ('Venus', X'01', 2, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 12),
                    ('Venus', X'02', 1, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 20),
                    ('Venus', X'01', 6, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 30),
                    ('Venus', X'02', 3, 0, 0, 0, X'01', X'02', '1', 1, 1, '1', 40);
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
        store.set_cursor(crate::matcher::CURSOR, 7).unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(
            (
                row.day.as_str(),
                row.simulated_profit_on_liquidated_opportunities_usd
            ),
            ("1970-01-02", 12.0)
        );
        let data = serde_json::to_value(row).unwrap();
        assert_eq!(data["profitable_never_liquidated_borrowers"], 1);
        assert_eq!(data["profitable_never_liquidated_usd"], 40.0);
        assert_eq!(row.live_matched_profit_usd, 6.0);
        assert_eq!(row.after_the_fact_profit_usd, 25.0);
        assert_eq!((row.opportunities, row.closed_without_liquidation), (4, 3));
        assert_eq!((row.events, row.borrowers, row.transactions), (3, 1, 2));
        assert_eq!(row.classes["Late"], 1);
        let misses = misses(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(misses.reasons["deadline"], 1);
        assert_eq!(misses.reasons["downtime"], 1);
        assert_eq!(misses.after_the_fact_profit_usd, 25.0);
        assert_eq!(misses.receive_delay_ms.median, Some(3.0));
        assert_eq!(misses.receive_delay_ms.p95, Some(7.0));
        let latest = recent(&store, 4).unwrap();
        assert_eq!(latest[0].borrower, "0x01");
        assert_eq!(latest[0].liquidation_block, None);
        assert_eq!(latest[3].liquidation_block, Some(4));
        assert_eq!(latest[3].blocks_to_liquidation, Some(3));
        assert_eq!(latest[3].trial_count, 2);
        store
            .connection()
            .execute_batch(
                "UPDATE trials SET net_usd = 10 WHERE borrower = X'01' AND state_block = 6;
             UPDATE actual_liquidations SET block = 7 WHERE tx_hash = X'02';",
            )
            .unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(
            rows[0].simulated_profit_on_liquidated_opportunities_usd,
            12.0
        );
        store
            .connection()
            .execute(
                "UPDATE actual_liquidations SET class = 'Unresolved' WHERE block = 7",
                [],
            )
            .unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(rows[0].classes["Unresolved"], 1);
        assert_eq!(
            rows[0].simulated_profit_on_liquidated_opportunities_usd,
            12.0
        );

        assert_eq!(jst_day(53_999_999), "1970-01-01");
        assert_eq!(jst_day(54_000_000), "1970-01-02");
        assert_eq!(
            health(&store, 54_000_000).unwrap().rpc_usage_utc_day,
            "1970-01-01"
        );

        // The same borrower had a separate episode one millisecond before JST midnight.
        store.connection().execute_batch(
            "INSERT INTO opportunities VALUES ('Venus', X'02', 0, 0, 53999999, 1);
             INSERT INTO trials
             (protocol, borrower, state_block, head_received_ms, started_ms, finished_ms,
              debt, collateral, repay, gas_used, gas_estimated, gas_price, net_usd)
             VALUES ('Venus', X'02', 0, 53999999, 53999999, 53999999, X'01', X'02', '1', 1, 1, '1', 50);",
        ).unwrap();
        let rows = daily(&store, "1970-01-01", "1970-01-02").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].day, "1970-01-01");
        assert_eq!(rows[0].profitable_never_liquidated_usd, 50.0);
        assert_eq!(rows[1].day, "1970-01-02");
        assert_eq!(rows[1].profitable_never_liquidated_usd, 40.0);
    }

    #[test]
    fn matched_profit_takes_max_per_borrower_and_state_block() {
        let store = Store::open(":memory:").unwrap();
        let conn = store.connection();
        conn.execute_batch(
            "INSERT INTO actual_liquidations
              (protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms, borrower,
               liquidator, debt, collateral, repay, gas_price, class, facts, live_net_usd,
               winner_net_usd, estimate_net_usd, estimate_detail)
             VALUES
               ('Venus', X'01', 0, 10, 0, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1', 'InTime',
                 json_object('selected_state_block', 8), 5, 7, NULL, NULL),
               ('Venus', X'01', 1, 10, 0, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1', 'InTime',
                 json_object('selected_state_block', 8), 9, 6, NULL, NULL),
               ('Venus', X'01', 2, 10, 0, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1', 'InTime',
                 json_object('selected_state_block', 9), 2, 1, NULL, NULL),
               ('Venus', X'01', 3, 10, 0, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1', 'Late',
                 NULL, NULL, NULL, 15, json_object('state_block', 9)),
               ('Venus', X'02', 0, 10, 1, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1', 'Missed',
                 NULL, NULL, NULL, 25, json_object('state_block', 9)),
               ('Venus', X'02', 1, 10, 1, 55000000, 0, X'02', X'00', X'00', X'00', '1', '1', 'Missed',
                 NULL, NULL, NULL, 3, json_object('state_block', 9)),
               ('Venus', X'02', 2, 10, 1, 55000000, 0, X'02', X'00', X'00', X'00', '1', '1', 'Late',
                 NULL, NULL, NULL, NULL, NULL),
               ('Venus', X'02', 3, 10, 1, 55000000, 0, X'03', X'00', X'00', X'00', '1', '1', 'Late',
                 NULL, NULL, NULL, NULL, json_object('state_block', 9));",
        ).unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        let row = &rows[0];
        assert_eq!(row.events, 8);
        assert_eq!(row.live_matched_profit_usd, 11.0);
        assert_eq!(row.live_winner_gas_profit_usd, 8.0);
        assert_eq!(row.after_the_fact_profit_usd, 28.0);
        assert_eq!(row.replays.estimated, 3);
        assert_eq!(row.replays.pending, 1);
        assert_eq!(row.replays.completed_without_estimate, 1);
        let misses = misses(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(misses.after_the_fact_profit_usd, 28.0);
        assert_eq!(misses.replays, row.replays);
    }

    #[test]
    fn health_shows_latest_twenty_gaps_and_counts_all_coverage() {
        let store = Store::open(":memory:").unwrap();
        let now = 54_600_000;
        store
            .connection()
            .execute(
                "INSERT INTO block_timings VALUES (10, 0, 0, 0, ?1)",
                [(now - 120_000) as i64],
            )
            .unwrap();
        for start in 0..25 {
            let from = 54_000_000 + start * 1_000;
            store
                .record_gap(from, from + 1_000, None, None, "warmup")
                .unwrap();
        }
        store
            .record_gap(now - 180_000, now - 60_000, None, None, "judge_degraded")
            .unwrap();
        let health = health(&store, now).unwrap();
        assert!(!health.running);
        assert_eq!(health.gaps.len(), 20);
        assert_eq!(health.gap_count_by_reason["warmup"], 25);
        assert_eq!(health.gap_count_by_reason["downtime"], 1);
        assert_eq!(health.gaps[0].reason, "downtime");
        assert!(health.gaps[0].ongoing);
        assert_eq!(health.gaps[0].from_ms, 54_480_000);
        assert_eq!(health.gaps[1].reason, "judge_degraded");
        let later = super::health(&store, now + HOUR_MS).unwrap();
        assert!(!later.gap_count_by_reason.contains_key("warmup"));
        assert_eq!(later.gaps.len(), 20);
        let daily = daily_summary_at(&store, "1970-01-02", "1970-01-02", now).unwrap();
        let misses = misses_at(&store, "1970-01-02", "1970-01-02", now).unwrap();
        assert_eq!(daily.coverage, misses.coverage);
        assert_eq!(daily.coverage.ratio_by_reason["downtime"], 0.2);
        assert_eq!(daily.coverage.ratio_by_reason["judge_degraded"], 0.2);
        assert_eq!(daily.coverage.union_ratio, 205_000.0 / 600_000.0);
    }

    #[test]
    fn trial_latency_is_per_job_and_groups_revert_details_by_name() {
        let store = Store::open(":memory:").unwrap();
        store
            .connection()
            .execute_batch(
                "INSERT INTO block_timings VALUES (1, 1, 2, 0, 55000000), (2, 1, 2, 999, 55000100);
             INSERT INTO trials
             (protocol, borrower, state_block, head_received_ms, started_ms, finished_ms,
              debt, collateral, repay, gas_used, gas_estimated, gas_price)
             VALUES ('Venus', X'01', 1, 55000000, 55000010, 55000020, X'00', X'00', '1', 1, 0, '1'),
                    ('Venus', X'01', 1, 55000000, 55000010, 55000050, X'00', X'00', '1', 1, 0, '1'),
                    ('Venus', X'02', 1, 55000000, 55000010, 55000030, X'00', X'00', '1', 1, 0, '1');
             INSERT INTO actual_liquidations
             (protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms,
              borrower, liquidator, debt, collateral, repay, gas_price, class, reason)
             VALUES ('Venus', X'01', 0, 2, 0, 55000000, 0, X'01', X'00', X'00', X'00', '1', '1',
                     'Unprofitable', 'VenusError (0x01)'),
                    ('Venus', X'02', 0, 2, 0, 55000000, 0, X'02', X'00', X'00', X'00', '1', '1',
                     'Unprofitable', 'VenusError (0x02)');",
            )
            .unwrap();
        let summary = misses(&store, "1970-01-02", "1970-01-02").unwrap();
        assert_eq!(summary.trial_ms.samples, 2);
        assert_eq!(summary.trial_ms.median, Some(30.0));
        assert_eq!(summary.trial_ms.p95, Some(40.0));
        assert_eq!(summary.reasons, BTreeMap::from([("VenusError".into(), 2)]));
    }

    #[test]
    fn closed_episodes_use_close_block_and_uncertain_episodes_stay_unknown() {
        use crate::store::Protocol;
        use alloy::primitives::Address;
        let store = Store::open(":memory:").unwrap();
        let protocol = Protocol::Venus;
        let [matched, interrupted, restart, reliable] = [1, 2, 3, 4].map(Address::with_last_byte);
        for borrower in [matched, interrupted, reliable] {
            store
                .record_eligible(protocol, borrower, 10, 55000000)
                .unwrap();
        }
        store.close_opportunity(protocol, matched, 15).unwrap();
        store.close_opportunity(protocol, interrupted, 13).unwrap();
        store.close_opportunity(protocol, reliable, 10).unwrap();
        store
            .record_eligible(protocol, reliable, 22, 55000020)
            .unwrap();
        store.close_opportunity(protocol, reliable, 25).unwrap();
        store
            .record_eligible(protocol, restart, 27, 55000030)
            .unwrap();
        store.close_all_opportunities(30).unwrap();
        store
            .record_gap(55000001, 55000002, 12, 12, "skipped_heads")
            .unwrap();
        store.connection().execute_batch(
            "INSERT INTO actual_liquidations
             (protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms, borrower,
              liquidator, debt, collateral, repay, gas_price)
             SELECT protocol, X'01', 0, 14, 0, 55000002, 0, borrower, X'00', X'00', X'00', '1', '1'
             FROM opportunities WHERE protocol = 'Venus' AND first_block = 10 AND closed_block = 15;",
        ).unwrap();
        let counts = || {
            let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
            (rows[0].closed_without_liquidation, rows[0].unknown_outcome)
        };
        assert_eq!(counts(), (0, 4));
        store.set_cursor(crate::matcher::CURSOR, 13).unwrap();
        assert_eq!(counts(), (2, 2));
        store.set_cursor(crate::matcher::CURSOR, 30).unwrap();
        for reason in ["warmup", "judge_degraded"] {
            store
                .record_gap(55000001, 55000002, 12, 12, reason)
                .unwrap();
        }
        assert_eq!(counts(), (3, 1));
        store
            .record_gap(55000001, 55000002, 12, 12, "downtime")
            .unwrap();
        let rows = daily(&store, "1970-01-02", "1970-01-02").unwrap();
        let row = &rows[0];
        assert_eq!(row.opportunities, 5);
        assert_eq!(row.opportunity_borrowers, 4);
        assert_eq!(row.closed_without_liquidation, 2);
        assert_eq!(row.unknown_outcome, 2);
        // An episode reopened right after a restart was tracked from its start.
        store
            .record_gap(55000018, 55000019, 20, 22, "restart")
            .unwrap();
        assert_eq!(counts(), (2, 2));
        store
            .record_gap(55000020, 55000021, 24, 24, "restart")
            .unwrap();
        store
            .record_eligible(protocol, reliable, 31, 55000040)
            .unwrap();
        assert_eq!(counts(), (1, 3));
        assert!(
            recent(&store, 6)
                .unwrap()
                .iter()
                .any(|row| row.liquidation_block == Some(14))
        );
    }

    #[test]
    fn store_indexes_reporting_ranges() {
        let store = Store::open(":memory:").unwrap();
        for (table, index) in [
            ("block_timings", "block_timings_by_recorded_ms"),
            ("trials", "trials_by_finished_ms"),
            ("opportunities", "opportunities_by_opened_ms"),
            ("actual_liquidations", "actual_by_block_time_ms"),
            ("actual_liquidations", "actual_by_borrower_block"),
            ("gaps", "gaps_by_to_ms"),
            ("gaps", "gaps_by_from_ms"),
        ] {
            let present: bool = store
                .connection()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_index_list(?1) WHERE name = ?2)",
                    [table, index],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(present, "missing {index}");
        }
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
