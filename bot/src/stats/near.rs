//! Accounts close to liquidation and how often chances have appeared.
use super::*;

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
    pub checked_ms: u64,
}

#[derive(Default, Serialize)]
pub struct NearList {
    pub available: bool,
    pub stale: bool,
    pub warming: bool,
    pub updated_ms: u64,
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

pub fn near(store: &Store, now_ms: u64, limit: u32) -> Result<NearList> {
    // A database written by an older watcher has none of these tables.
    if !store.connection().table_exists(None, "near_snapshot")? {
        return Ok(NearList::default());
    }
    let Some((updated_ms, warming)) = query(
        store,
        "SELECT updated_ms, warming FROM near_snapshot",
        [],
        |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, bool>(1)?)),
    )?
    .pop() else {
        return Ok(NearList::default());
    };
    let total = store
        .connection()
        .query_row("SELECT count(*) FROM near_accounts", [], |r| {
            r.get::<_, i64>(0)
        })? as u64;
    let rows = query(
        store,
        "SELECT protocol, borrower, health, debt_usd, assets, checked_ms FROM near_accounts
         ORDER BY health < 1, health, protocol, borrower LIMIT ?1",
        [limit],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, f64>(3)?,
                r.get::<_, Vec<u8>>(4)?,
                r.get::<_, i64>(5)? as u64,
            ))
        },
    )?;
    let mut symbol = store.connection().prepare(
        "SELECT symbol FROM asset_symbols WHERE protocol = ?1 AND asset = ?2 AND symbol != ''",
    )?;
    let mut accounts = Vec::with_capacity(rows.len());
    for (protocol, borrower, health, debt_usd, assets, checked_ms) in rows {
        let mut names = Vec::new();
        for asset in assets.as_chunks::<20>().0 {
            let mut found = symbol.query(params![protocol, asset])?;
            names.push(match found.next()? {
                Some(row) => row.get(0)?,
                None => {
                    let hex = alloy::primitives::hex::encode(asset);
                    format!("0x{}…", &hex[..4])
                }
            });
        }
        accounts.push(NearAccount {
            protocol,
            borrower: alloy::primitives::hex::encode_prefixed(borrower),
            health,
            debt_usd,
            drop_percent: (100.0 * (1.0 - 1.0 / health)).max(0.0),
            assets: names,
            checked_ms,
        });
    }
    Ok(NearList {
        available: true,
        stale: now_ms.saturating_sub(updated_ms) > STALE_MS,
        warming,
        updated_ms,
        total,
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
