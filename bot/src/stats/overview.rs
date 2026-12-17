//! Only expose known labels, numbers and abbreviated addresses to the browser.
use super::*;
use crate::{send::Limits, store::Protocol};
use rusqlite::OptionalExtension as _;

#[cfg(test)]
#[path = "overview_tests.rs"]
mod tests;

#[derive(Serialize)]
pub struct Window {
    pub start_ms: u64,
    pub blocks: i64,
    pub ratio: Option<f64>,
}

pub fn hourly_latency(store: &Store, hours: u32) -> Result<Vec<Window>> {
    hourly_at(store, hours, now_ms())
}

fn hourly_at(store: &Store, hours: u32, now: u64) -> Result<Vec<Window>> {
    // JST differs from UTC by a whole number of hours.
    let current = now / HOUR_MS * HOUR_MS;
    (0..hours)
        .rev()
        .filter_map(|offset| current.checked_sub(u64::from(offset) * HOUR_MS))
        .map(|start| window(store, start, now.min(start + HOUR_MS - 1)))
        .collect()
}

fn window(store: &Store, start_ms: u64, end_ms: u64) -> Result<Window> {
    // Count a repeated height only once. Missing heights stay in the denominator.
    let mut stmt = store.connection().prepare_cached(
        "SELECT block, recv_delay_ms + judge_ms <= 450
         FROM block_timings WHERE recorded_ms BETWEEN ?1 AND ?2 AND recorded_ms > 0",
    )?;
    let mut rows = stmt.query(params![i64::try_from(start_ms)?, i64::try_from(end_ms)?])?;
    let mut min = i64::MAX;
    let mut max = i64::MIN;
    let mut fast_blocks = Vec::new();
    while let Some(row) = rows.next()? {
        let block: i64 = row.get(0)?;
        min = min.min(block);
        max = max.max(block);
        if row.get::<_, bool>(1)? {
            fast_blocks.push(block);
        }
    }
    fast_blocks.sort_unstable();
    fast_blocks.dedup();
    let fast = fast_blocks.len();
    let blocks = if min <= max {
        i64::try_from(i128::from(max) - i128::from(min) + 1)?
    } else {
        0
    };
    Ok(Window {
        start_ms,
        blocks,
        ratio: (blocks > 0).then(|| fast as f64 / blocks as f64),
    })
}

#[derive(Serialize)]
struct Status {
    level: &'static str,
    reasons: Vec<String>,
}

/// The send limits of the newest run, as (failures, daily failed gas in USD).
fn limits(store: &Store) -> Result<(u32, f64)> {
    let default = Limits::default();
    let db = store.connection();
    let raw = if db.table_exists(None, "runs")? {
        db.query_row(
            "SELECT config_json FROM runs ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    } else {
        None
    };
    let config: serde_json::Value = raw
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    Ok((
        config["limits"]["max_failures"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(default.max_failures),
        config["limits"]["daily_loss_usd"]
            .as_f64()
            .unwrap_or(default.daily_loss_usd),
    ))
}

fn status(h: &Health, ratio: Option<f64>, blocks: i64, max_failures: u32) -> Status {
    let mut reasons = Vec::new();
    let age = h
        .last_recorded_ms
        .filter(|&ms| ms > 0 && ms <= h.gap_window_to_ms)
        .map(|ms| h.gap_window_to_ms - ms);
    if let Some(ms) = age.filter(|&ms| ms > 30000) {
        reasons.push(format!(
            "最後のブロックから {} 秒受信なし",
            ms.div_ceil(1000)
        ));
    }
    if h.send.consecutive_failures >= max_failures {
        reasons.push("連続失敗で送信の安全装置が停止中".into());
    }
    if h.send.stop_file {
        reasons.push("停止ファイルがあります".into());
    }
    if h.send.disabled {
        reasons.push("送信履歴の照合で本番送信を停止しました".into());
    }
    let critical = !reasons.is_empty();
    if h.send.mode == "live" && !h.send.armed && !critical {
        reasons.push("本番送信を再開するには武装してください".into());
    }
    if h.send.balance_warning {
        reasons.push("起動時の署名用BNB残高が200ドルを超えています".into());
    }
    if age.is_none() {
        reasons.push("ブロックの受信記録がまだありません".into());
    }
    if ratio.is_some_and(|r| r < 0.9) {
        reasons.push("直近1時間の450ミリ秒以内の判定が90%未満です".into());
    }
    if h.send.in_flight {
        reasons.push("結果待ちの送信があります".into());
    }
    // The judge records one gap per degraded height. Use the full hour,
    // including missing heights, rather than the recent gaps shown in health.
    if h.gap_count_by_reason
        .iter()
        .any(|(reason, &count)| reason != "judge_degraded" || count > blocks as usize / 20)
    {
        reasons.push("直近1時間に記録の欠落があります".into());
    }
    let level = if critical {
        "異常"
    } else if reasons.is_empty() {
        reasons.push("ブロックを受信しています".into());
        "正常"
    } else {
        "注意"
    };
    Status { level, reasons }
}

const UNKNOWN: &str = "取得できません";
const CLASSES: [&str; 8] = [
    "InTime",
    "Late",
    "Missed",
    "MidBlock",
    "Unprofitable",
    "OutOfScope",
    "Unresolved",
    "Pending",
];

fn label(code: &str) -> &'static str {
    match code {
        "InTime" => "間に合った",
        "Late" => "遅れた",
        "Missed" => "見逃し",
        "MidBlock" => "同じブロックで決着",
        "Unprofitable" => "赤字",
        "OutOfScope" => "対象外",
        "Unresolved" => "結果不明",
        "Pending" => "判定待ち",
        "Shadow" => "記録のみ",
        "Skipped" => "見送り",
        "Success" => "成功",
        "Reverted" => "失敗",
        "Unknown" => "結果不明",
        "Released" => "解除済み",
        "off" => "無効",
        "shadow" => "記録のみ",
        "live" => "本番",
        "not armed" => "武装なし・期限切れ",
        "reconciliation" => "送信履歴の照合で停止中",
        "simulation_failed" => "再シミュレーション失敗",
        "gas_cap" => "ガス価格が上限超過",
        "repay_cap" => "返済額が上限超過",
        "fork" => "試験用",
        "min_gross" => "粗利益が少ない",
        "gas_ratio" => "利益に対してガス代が高い",
        "daily_loss" => "失敗時のガス代が上限を超える",
        "consecutive_failures" => "連続失敗で停止中",
        "in_flight" => "前の送信の結果待ち",
        "block_lag" => "判定後にブロックが進んだ",
        "cooldown" => "同じ借り手に送信した直後",
        "stop_file" => "停止ファイルあり",
        "unavailable" => "判断に必要な情報が不足",
        "Venus" => "Venus",
        "Aave" => "Aave",
        _ => UNKNOWN,
    }
}

#[derive(Serialize)]
struct Liquidation {
    explanation: &'static str,
    name: &'static str,
    count: i64,
    profit_usd: Option<f64>,
}

#[derive(Serialize)]
struct Opportunity {
    opened_ms: i64,
    protocol: &'static str,
    borrower: String,
    best_net_usd: Option<f64>,
    result: &'static str,
}

fn short(address: &str) -> String {
    if address.len() == 42 {
        format!("{}…{}", &address[..6], &address[38..])
    } else {
        UNKNOWN.into()
    }
}

impl From<OpportunityRow> for Opportunity {
    fn from(row: OpportunityRow) -> Self {
        let borrower = short(&row.borrower);
        let result = match row.liquidation_class {
            Some(class) => label(&class),
            None if row.closed_block.is_some() => "終了（清算の記録なし）",
            None => "監視中",
        };
        Self {
            opened_ms: row.opened_ms,
            protocol: label(&row.protocol),
            borrower,
            best_net_usd: row.best_net_usd,
            result,
        }
    }
}

#[derive(Serialize)]
struct SendRow {
    created_ms: i64,
    protocol: &'static str,
    status: &'static str,
    reason: Option<&'static str>,
    gross_usd: Option<f64>,
    gas_usd: Option<f64>,
    tx_hash: Option<String>,
}

#[derive(Serialize)]
struct Sending {
    today_sent: i64,
    today_success: i64,
    today_reverted: i64,
    recent: Vec<SendRow>,
    month: Option<export::Month>,
    live: bool,
    armed: bool,
    armed_until_ms: Option<u64>,
    balance_warning: bool,
    disabled: bool,
    available: bool,
    mode: &'static str,
    would_send: usize,
    skips: BTreeMap<&'static str, usize>,
    failures: u32,
    failure_limit: u32,
    failed_gas_usd: f64,
    gas_limit_usd: f64,
    stop_file: bool,
    in_flight: bool,
}

fn sending(store: &Store, send: SendHealth, day: &str) -> Result<Sending> {
    let (failure_limit, gas_limit_usd) = limits(store)?;
    let mut would_send = 0;
    let mut skips = BTreeMap::new();
    let available = store.connection().table_exists(None, "sends")?;
    let mut recent = Vec::new();
    if available {
        let mut stmt = store.connection().prepare(
            "SELECT created_ms,protocol,status,reason,gross_usd,gas_usd,tx_hash
             FROM sends WHERE mode IN ('live','shadow') ORDER BY id DESC LIMIT 100",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let status = row.get::<_, String>(2)?;
            let reason = row.get::<_, Option<String>>(3)?.as_deref().map(label);
            if status == "Shadow" {
                would_send += 1;
            }
            if let Some(reason) = reason {
                *skips.entry(reason).or_default() += 1;
            }
            if recent.len() < 10 {
                let tx_hash = row
                    .get::<_, Option<Vec<u8>>>(6)?
                    .filter(|b| b.len() == 32)
                    .map(|b| {
                        let hash = alloy::primitives::hex::encode_prefixed(b);
                        format!("{}…{}", &hash[..8], &hash[62..])
                    });
                recent.push(SendRow {
                    created_ms: row.get(0)?,
                    protocol: label(&row.get::<_, String>(1)?),
                    status: label(&status),
                    reason,
                    gross_usd: row.get(4)?,
                    gas_usd: row.get(5)?,
                    tx_hash,
                });
            }
        }
    }
    let (today_sent, today_success, today_reverted) = if available {
        let (start, end) = bounds(store, day, day)?;
        store.connection().query_row(
            "SELECT count(*), count(*) FILTER (WHERE status='Success'), count(*) FILTER (WHERE status='Reverted')
             FROM sends WHERE mode='live' AND created_ms>=? AND created_ms<?
             AND status IN ('Pending','Success','Reverted','Unknown','Released')",
            params![start, end], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?
    } else {
        (0, 0, 0)
    };
    Ok(Sending {
        today_sent,
        today_success,
        today_reverted,
        recent,
        month: available
            .then(|| export::current_month(store, day))
            .transpose()?,
        live: send.mode == "live",
        armed: send.armed,
        armed_until_ms: send.armed_until_ms,
        balance_warning: send.balance_warning,
        disabled: send.disabled,
        available,
        mode: label(&send.mode),
        would_send,
        skips,
        failures: send.consecutive_failures,
        failure_limit,
        failed_gas_usd: send.failed_gas_usd,
        gas_limit_usd,
        stop_file: send.stop_file,
        in_flight: send.in_flight,
    })
}

#[derive(Serialize)]
pub struct Overview {
    now_ms: u64,
    status: Status,
    hour: Window,
    hours: Vec<Window>,
    borrowers: usize,
    opportunities: i64,
    liquidations: Vec<Liquidation>,
    nodereal: Option<crate::nodereal::Usage>,
    send: Sending,
    recent: Vec<Opportunity>,
    near: NearList,
    outlook: Outlook,
}

pub fn overview(store: &Store, now_ms: u64) -> Result<Overview> {
    let snapshot = store.connection().unchecked_transaction()?;
    let h = health(store, now_ms)?;
    let hour = window(store, now_ms.saturating_sub(HOUR_MS), now_ms)?;
    let day = jst_day(now_ms);
    let (start, end) = bounds(store, &day, &day)?;
    let opportunities = store.connection().query_row(
        "SELECT count(*) FROM opportunities WHERE opened_ms >= ?1 AND opened_ms < ?2",
        params![start, end],
        |r| r.get(0),
    )?;
    // Per-event estimates include losses. The daily report's profit totals
    // instead deduplicate profitable trials by borrower and state.
    let mut counts = BTreeMap::new();
    let mut profits = BTreeMap::new();
    for bucket in class_buckets(store, start, end)? {
        *counts.entry(bucket.class.clone()).or_insert(0) += bucket.count;
        if !matches!(bucket.class.as_str(), "Pending" | "Unresolved")
            && let Some(profit) = bucket.profit_usd
        {
            *profits.entry(bucket.class).or_insert(0.0) += profit;
        }
    }
    let liquidations = CLASSES
        .into_iter()
        .map(|code| Liquidation {
            name: label(code),
            explanation: match code {
                "InTime" => "期限内の試算で黒字",
                "Late" => "試算が期限に間に合わず",
                "Missed" => "清算前に試算できず",
                "MidBlock" => "直前のブロックでは清算不可",
                "Unprofitable" => "期限内の試算で利益なし、または失敗",
                "OutOfScope" => "銘柄や金額などが条件外",
                "Unresolved" => "情報不足で判定できず",
                "Pending" => "清算時の状況を確認中",
                _ => UNKNOWN,
            },
            count: counts.get(code).copied().unwrap_or_default(),
            profit_usd: profits.get(code).copied(),
        })
        .filter(|row| row.name != label("Pending") || row.count > 0)
        .collect();
    let mut near = near(store, now_ms, 20)?;
    for account in &mut near.accounts {
        account.borrower = short(&account.borrower);
    }
    let data = Overview {
        now_ms,
        status: status(&h, hour.ratio, hour.blocks, limits(store)?.0),
        hour,
        hours: hourly_at(store, 24, now_ms)?,
        borrowers: store.borrower_count(Protocol::Venus)? + store.borrower_count(Protocol::Aave)?,
        opportunities,
        liquidations,
        nodereal: h.nodereal_usage,
        send: sending(store, h.send, &day)?,
        recent: recent(store, 20)?
            .into_iter()
            .map(Opportunity::from)
            .collect(),
        near,
        outlook: outlook(store, now_ms)?,
    };
    snapshot.commit()?;
    Ok(data)
}
