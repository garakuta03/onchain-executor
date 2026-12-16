//! Accounts close to liquidation and how often chances have appeared.
use super::*;
use rusqlite::OptionalExtension;
use std::collections::{HashMap, hash_map::Entry};

#[cfg(test)]
#[path = "near_tests.rs"]
mod tests;

#[derive(Serialize)]
pub struct NearAccount {
    pub protocol: String,
    pub borrower: String,
    pub health: f64,
    pub debt_usd: f64,
    pub drop_percent: f64,
    pub assets: Vec<String>,
    pub debt_assets: Vec<String>,
    pub collateral: Vec<String>,
    pub closeness: &'static str,
    pub scope: &'static str,
    pub checked_ms: u64,
}

#[derive(Default, Serialize)]
pub struct NearList {
    pub available: bool,
    pub stale: bool,
    pub warming: bool,
    pub updated_ms: u64,
    pub in_scope: u64,
    pub total: u64,
    pub accounts: Vec<NearAccount>,
}

#[derive(Serialize)]
pub struct Rate {
    pub count: i64,
    pub per_day: Option<f64>,
}

#[derive(Serialize)]
pub struct ProtocolOutlook {
    pub protocol: &'static str,
    pub eligible: Rate,
    pub liquidated: Rate,
    pub profitable: Rate,
}

#[derive(Serialize)]
pub struct Outlook {
    pub observed_days: f64,
    pub protocols: Vec<ProtocolOutlook>,
}

const PROFITABLE: &str = "SELECT count(DISTINCT borrower) FROM trials
     WHERE protocol = ?1 AND finished_ms BETWEEN ?2 AND ?3 AND net_usd > 0";
const STALE_MS: u64 = 30_000;
const WINDOW_MS: u64 = 7 * DAY_MS;

const IN_SCOPE: &str = "対象";

fn scope(protocol: &str, debt_usd: f64, support: &[Option<bool>]) -> &'static str {
    // Venus pays half of its 10% incentive to the treasury.
    let bonus = match protocol {
        "Venus" | "Aave" => 0.05,
        _ => return "確認中",
    };
    let floors = crate::config::floors();
    if !support.is_empty() && support.iter().all(|s| *s == Some(false)) {
        "対象外: 非対応の銘柄"
    } else if debt_usd < floors.debt || debt_usd * 0.5 * bonus < floors.gross {
        "対象外: 利益が少ない"
    } else if !support.contains(&Some(true)) {
        "確認中"
    } else {
        IN_SCOPE
    }
}

fn closeness(health: f64, drop: f64, range: Option<f64>) -> &'static str {
    if health < 1.0 {
        "清算可能"
    } else {
        match range {
            None => "判断できません",
            Some(width) if drop <= width + 1e-12 => "今日あり得る",
            Some(_) => "まだ遠い",
        }
    }
}

fn price_range(store: &Store, protocol: &str, asset: &[u8; 20], now: u64) -> Result<Option<f64>> {
    Ok(store
        .connection()
        .prepare_cached(
            "SELECT (hi-lo)/hi*100 FROM (
                SELECT min(CAST(price AS REAL)) lo, max(CAST(price AS REAL)) hi,
                       max(observed_ms)-min(observed_ms) span
                FROM price_history WHERE protocol=? AND asset=? AND observed_ms BETWEEN ? AND ?
                  AND CAST(price AS REAL)>0
             ) WHERE span>=?",
        )?
        .query_row(
            params![
                protocol,
                asset,
                i64::try_from(now.saturating_sub(DAY_MS))?,
                i64::try_from(now)?,
                (6 * HOUR_MS) as i64
            ],
            |row| row.get(0),
        )
        .optional()?)
}

pub fn near(store: &Store, now_ms: u64, limit: u32) -> Result<NearList> {
    let db = store.connection();
    if !db.table_exists(None, "near_snapshot")? {
        return Ok(NearList::default());
    }
    let Some((updated_ms, warming)) = db
        .query_row("SELECT updated_ms, warming FROM near_snapshot", [], |r| {
            Ok((r.get::<_, i64>(0)? as u64, r.get::<_, bool>(1)?))
        })
        .optional()?
    else {
        return Ok(NearList::default());
    };
    // Older watchers publish the same six columns without debt metadata.
    let debts = if db.table_exists(None, "near_debts")? {
        "SELECT n.*, d.assets FROM near_accounts n LEFT JOIN near_debts d USING(protocol,borrower)"
    } else {
        "SELECT *, NULL FROM near_accounts"
    };
    let mut support = HashMap::new();
    if db.table_exists(None, "asset_support")? {
        for (protocol, asset, supported) in query(
            store,
            "SELECT protocol,asset,supported FROM asset_support",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, [u8; 20]>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )? {
            support
                .entry(protocol)
                .or_insert_with(HashMap::new)
                .insert(asset, supported);
        }
    }
    let mut rows = query(
        store,
        &format!("{debts} ORDER BY health < 1, health, protocol, borrower"),
        [],
        |r| {
            let protocol: String = r.get(0)?;
            let debt_usd = r.get(3)?;
            let debts = r.get::<_, Option<Vec<u8>>>(6)?.unwrap_or_default();
            let flags: Vec<_> = debts
                .as_chunks::<20>()
                .0
                .iter()
                .map(|a| support.get(&protocol)?.get(a).copied())
                .collect();
            Ok((
                scope(&protocol, debt_usd, &flags),
                protocol,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, f64>(2)?,
                debt_usd,
                r.get::<_, Vec<u8>>(4)?,
                r.get::<_, i64>(5)? as u64,
                debts,
            ))
        },
    )?;
    // Rank before limiting so the count and first page describe the whole snapshot.
    rows.sort_by_key(|row| row.0 != IN_SCOPE);
    let total = rows.len() as u64;
    let in_scope = rows.iter().take_while(|row| row.0 == IN_SCOPE).count() as u64;
    let mut symbol = db.prepare(
        "SELECT symbol FROM asset_symbols WHERE protocol = ?1 AND asset = ?2 AND symbol != ''",
    )?;
    let has_history = db.table_exists(None, "price_history")?;
    let mut ranges = HashMap::new();
    let mut accounts = Vec::new();
    for (scope, protocol, borrower, health, debt_usd, assets, checked_ms, debts) in
        rows.into_iter().take(limit as usize)
    {
        let assets = assets.as_chunks::<20>().0;
        let debts = debts.as_chunks::<20>().0;
        let mut collateral: Vec<_> = assets.iter().filter(|a| !debts.contains(a)).collect();
        if collateral.is_empty() {
            collateral.extend(assets);
        }
        let mut range: Option<f64> = None;
        for &asset in &collateral {
            if !has_history || health < 1.0 {
                break;
            }
            let cached = match ranges.entry((protocol.clone(), *asset)) {
                Entry::Occupied(e) => *e.get(),
                Entry::Vacant(e) => *e.insert(price_range(store, &protocol, asset, now_ms)?),
            };
            if let Some(width) = cached {
                range = Some(range.unwrap_or_default().max(width));
            }
        }
        let mut name = |asset: &[u8; 20]| -> Result<String> {
            Ok(symbol
                .query_row(params![protocol, asset], |r| r.get(0))
                .optional()?
                .unwrap_or_else(|| {
                    let hex = alloy::primitives::hex::encode(asset);
                    format!("0x{}…", &hex[..4])
                }))
        };
        let drop_percent = (100.0 * (1.0 - 1.0 / health)).max(0.0);
        accounts.push(NearAccount {
            assets: assets.iter().map(&mut name).collect::<Result<_>>()?,
            debt_assets: debts.iter().map(&mut name).collect::<Result<_>>()?,
            collateral: collateral.into_iter().map(name).collect::<Result<_>>()?,
            closeness: closeness(health, drop_percent, range),
            scope,
            protocol,
            borrower: alloy::primitives::hex::encode_prefixed(borrower),
            health,
            debt_usd,
            drop_percent,
            checked_ms,
        });
    }
    Ok(NearList {
        available: true,
        stale: now_ms.saturating_sub(updated_ms) > STALE_MS,
        warming,
        updated_ms,
        total,
        in_scope,
        accounts,
    })
}

/// Counts over the last seven days, divided by the time the watcher was actually up.
pub fn outlook(store: &Store, now_ms: u64) -> Result<Outlook> {
    let now = i64::try_from(now_ms)?;
    let first: Option<i64> = store.connection().query_row(
        "SELECT min(recorded_ms) FROM block_timings WHERE recorded_ms > 0",
        [],
        |r| r.get(0),
    )?;
    let from = first
        .unwrap_or(now)
        .max(i64::try_from(now_ms.saturating_sub(WINDOW_MS))?)
        .min(now);
    let last = observed_timing(store, now)?.map(|(_, at)| at);
    let coverage = gap_coverage(store, from, now, now, ongoing_gap(now, last))?;
    let down: f64 = ["downtime", "restart"]
        .iter()
        .filter_map(|reason| coverage.ratio_by_reason.get(*reason))
        .sum();
    let observed_ms = (now - from) as f64 * (1.0 - down.min(1.0));
    let rate = |count| Rate {
        count,
        per_day: (observed_ms >= HOUR_MS as f64)
            .then(|| count as f64 * DAY_MS as f64 / observed_ms),
    };
    let count = |sql: &str, protocol: &str| -> Result<i64> {
        Ok(store
            .connection()
            .query_row(sql, params![protocol, from, now], |r| r.get(0))?)
    };
    let mut protocols = Vec::new();
    for protocol in ["Venus", "Aave"] {
        protocols.push(ProtocolOutlook {
            protocol,
            eligible: rate(count(
                // Found during warmup means it was already eligible, not newly so.
                "SELECT count(DISTINCT borrower) FROM opportunities
                 WHERE protocol = ?1 AND opened_ms BETWEEN ?2 AND ?3
                   AND borrower NOT IN (
                       SELECT o.borrower FROM gaps AS g JOIN opportunities AS o
                         ON o.opened_ms BETWEEN g.from_ms AND g.to_ms
                       WHERE g.reason = 'warmup' AND g.to_ms >= ?2 AND o.protocol = ?1)",
                protocol,
            )?),
            liquidated: rate(count(
                "SELECT count(*) FROM actual_liquidations AS a
                 WHERE protocol = ?1 AND block_time_ms BETWEEN ?2 AND ?3
                   AND class NOT IN ('OutOfScope', 'Pending')
                   AND NOT EXISTS (SELECT 1 FROM gaps AS g
                       WHERE g.reason IN ('downtime', 'restart')
                         AND a.block_time_ms BETWEEN g.from_ms AND g.to_ms)",
                protocol,
            )?),
            profitable: rate(count(PROFITABLE, protocol)?),
        });
    }
    Ok(Outlook {
        observed_days: observed_ms / DAY_MS as f64,
        protocols,
    })
}
