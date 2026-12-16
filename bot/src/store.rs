#[cfg(test)]
mod tests;

use crate::log::{redact, sanitize};
use alloy::primitives::{Address, B256, U256};
use anyhow::Result;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior, params};
use serde_json::Value;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Protocol {
    Venus,
    Aave,
}

impl Protocol {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Venus => "Venus",
            Self::Aave => "Aave",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    OutOfScope,
    MidBlock,
    Missed,
    Late,
    Unprofitable,
    InTime,
    Pending,
}

impl Class {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::OutOfScope => "OutOfScope",
            Self::MidBlock => "MidBlock",
            Self::Missed => "Missed",
            Self::Late => "Late",
            Self::Unprofitable => "Unprofitable",
            Self::InTime => "InTime",
            Self::Pending => "Pending",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TrialRecord {
    pub path: alloy::primitives::Bytes,
    pub protocol: Protocol,
    pub borrower: Address,
    pub state_block: u64,
    pub head_received_ms: u64,
    pub started_ms: u64,
    pub finished_ms: u64,
    pub debt: Address,
    pub collateral: Address,
    pub repay: U256,
    pub profit: Option<U256>,
    pub profit_usd: Option<f64>,
    pub gas_used: u64,
    pub gas_estimated: bool,
    pub gas_price: u128,
    pub net_usd: Option<f64>,
    pub error: Option<String>,
    /// The route came from a quote with some candidate paths missing. Not stored.
    pub partial_quote: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActualLiquidation {
    pub protocol: Protocol,
    pub tx_hash: B256,
    pub log_index: u64,
    pub block: u64,
    pub tx_index: u64,
    pub block_time_ms: u64,
    /// Zero when the event has no observed live receipt time.
    pub received_ms: u64,
    pub borrower: Address,
    pub liquidator: Address,
    pub debt: Address,
    pub collateral: Address,
    pub repay: U256,
    pub gas_price: u128,
}

pub(crate) const ARCHIVE_DAY_LIMIT: u64 = 20_000;
const ARCHIVE_MONTH_LIMIT: u64 = 220_000;
const ARCHIVE_USAGE: &str = "SELECT coalesce(sum(count) FILTER (WHERE day = ?1), 0) AS today,
    coalesce(sum(count), 0) AS month FROM rpc_usage
    WHERE day BETWEEN date(?1, 'start of month') AND ?1
      AND (method = 'matcher_archive' OR method GLOB 'archive:*')";

/// One account close to liquidation, as last read by the watcher.
#[derive(Debug, Clone, PartialEq)]
pub struct NearRow {
    pub debt_assets: Vec<Address>,
    pub protocol: Protocol,
    pub borrower: Address,
    pub health: f64,
    pub debt_usd: f64,
    pub assets: Vec<Address>,
    pub checked_ms: u64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub(crate) fn connection(&self) -> &Connection {
        &self.conn
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let legacy_timings: bool = tx.query_row(
            "SELECT count(*) > 0 AND count(*) FILTER (WHERE name = 'recorded_ms') = 0
             FROM pragma_table_info('block_timings')",
            [],
            |row| row.get(0),
        )?;
        if legacy_timings {
            tx.execute_batch("ALTER TABLE block_timings RENAME TO legacy_block_timings;")?;
        }
        tx.execute_batch(SCHEMA)?;
        let review_migration: bool = tx.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM pragma_table_info('actual_liquidations')
             WHERE name = 'match_attempts')",
            [],
            |row| row.get(0),
        )?;
        for (column, kind) in [
            ("live_net_usd", "REAL"),
            ("same_pair", "INTEGER"),
            ("received_class", "TEXT"),
            ("winner_net_usd", "REAL"),
            ("match_attempts", "INTEGER NOT NULL DEFAULT 0"),
            ("match_retry_ms", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            let present: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('actual_liquidations') WHERE name = ?1)",
                [column],
                |row| row.get(0),
            )?;
            if !present {
                tx.execute_batch(&format!(
                    "ALTER TABLE actual_liquidations ADD COLUMN {column} {kind}"
                ))?;
            }
        }
        if legacy_timings {
            // The original recording times are unknown. Keep them at the epoch.
            tx.execute_batch(
                "INSERT INTO block_timings (block, recv_delay_ms, judge_ms, trial_ms, recorded_ms)
                 SELECT block, recv_delay_ms, judge_ms, trial_ms, 0 FROM legacy_block_timings;
                 DROP TABLE legacy_block_timings;",
            )?;
        }
        if review_migration {
            tx.execute_batch(
                "UPDATE opportunities SET closed_block = last_block + 1
             WHERE closed_block > last_block + 1 AND EXISTS (
                 SELECT 1 FROM gaps WHERE reason = 'warmup' AND from_block = closed_block
             );
             UPDATE actual_liquidations SET received_ms = 0, received_class = NULL
             WHERE received_ms != 0 AND EXISTS (
                 SELECT 1 FROM gaps WHERE reason IN ('downtime', 'restart')
                 AND actual_liquidations.block BETWEEN from_block AND to_block
             );
             UPDATE actual_liquidations AS a
             SET class = 'Pending', reason = NULL, facts = NULL, live_net_usd = NULL,
                 winner_net_usd = NULL, received_class = NULL, same_pair = NULL
             WHERE class IN ('InTime', 'Unprofitable')
               AND json_extract(facts, '$.selected_state_block') IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM opportunities AS o
                   WHERE o.protocol = a.protocol AND o.borrower = a.borrower
                     AND o.first_block < a.block AND (o.closed_block IS NULL OR o.closed_block >= a.block)
                     AND o.first_block <= json_extract(a.facts, '$.selected_state_block')
               );",
            )?;
        }
        tx.commit()?;
        Ok(Self { conn })
    }

    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self { conn })
    }

    pub fn insert_trial(&self, trial: &TrialRecord) -> Result<()> {
        Self::write_trial(&self.conn, trial)
    }

    pub(crate) fn insert_trial_batch(&self, records: &[TrialRecord]) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        for record in records {
            Self::write_trial(&tx, record)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn write_trial(conn: &Connection, trial: &TrialRecord) -> Result<()> {
        conn.execute(
            "INSERT INTO trials (
                protocol, borrower, state_block, head_received_ms, started_ms, finished_ms,
                debt, collateral, repay, profit, profit_usd, gas_used, gas_estimated,
                gas_price, net_usd, error
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
            params![
                trial.protocol.as_str(),
                trial.borrower.as_slice(),
                i64::try_from(trial.state_block)?,
                i64::try_from(trial.head_received_ms)?,
                i64::try_from(trial.started_ms)?,
                i64::try_from(trial.finished_ms)?,
                trial.debt.as_slice(),
                trial.collateral.as_slice(),
                trial.repay.to_string(),
                trial.profit.map(|profit| profit.to_string()),
                trial.profit_usd,
                i64::try_from(trial.gas_used)?,
                trial.gas_estimated,
                trial.gas_price.to_string(),
                trial.net_usd,
                trial.error.as_deref().map(|error| redact(error, &[])),
            ],
        )?;
        Ok(())
    }

    pub fn trials_before(
        &self,
        protocol: Protocol,
        borrower: Address,
        block: u64,
    ) -> Result<Vec<TrialRecord>> {
        self.trials_in_range(protocol, borrower, 0, block)
    }

    pub(crate) fn opportunity_trials(
        &self,
        protocol: Protocol,
        borrower: Address,
        block: u64,
    ) -> Result<Vec<TrialRecord>> {
        let first: Option<i64> = self.conn.query_row(
            "SELECT max(first_block) FROM opportunities
             WHERE protocol = ?1 AND borrower = ?2 AND first_block < ?3
               AND (closed_block IS NULL OR closed_block >= ?3)",
            params![
                protocol.as_str(),
                borrower.as_slice(),
                i64::try_from(block)?
            ],
            |row| row.get(0),
        )?;
        match first {
            Some(first) => self.trials_in_range(protocol, borrower, first.try_into()?, block),
            None => Ok(Vec::new()),
        }
    }

    fn trials_in_range(
        &self,
        protocol: Protocol,
        borrower: Address,
        from: u64,
        block: u64,
    ) -> Result<Vec<TrialRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT state_block, head_received_ms, started_ms, finished_ms,
                    debt, collateral, repay, profit, profit_usd, gas_used, gas_estimated,
                    gas_price, net_usd, error FROM trials
             WHERE protocol = ?1 AND borrower = ?2 AND state_block < ?3 AND state_block >= ?4 ORDER BY state_block, rowid",
        )?;
        let mut rows = statement.query(params![
            protocol.as_str(),
            borrower.as_slice(),
            i64::try_from(block)?,
            i64::try_from(from)?
        ])?;
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            records.push(TrialRecord {
                path: Default::default(),
                protocol,
                borrower,
                state_block: row.get::<_, i64>(0)?.try_into()?,
                head_received_ms: row.get::<_, i64>(1)?.try_into()?,
                started_ms: row.get::<_, i64>(2)?.try_into()?,
                finished_ms: row.get::<_, i64>(3)?.try_into()?,
                debt: Address::new(row.get(4)?),
                collateral: Address::new(row.get(5)?),
                repay: row.get_ref(6)?.as_str()?.parse()?,
                profit: row
                    .get::<_, Option<String>>(7)?
                    .map(|value| value.parse())
                    .transpose()?,
                profit_usd: row.get(8)?,
                gas_used: row.get::<_, i64>(9)?.try_into()?,
                gas_estimated: row.get(10)?,
                gas_price: row.get_ref(11)?.as_str()?.parse()?,
                net_usd: row.get(12)?,
                error: row.get(13)?,
                partial_quote: false,
            });
        }
        Ok(records)
    }

    pub(crate) fn latest_rtts(&self, received_ms: u64) -> Result<Vec<f64>> {
        let mut statement = self.conn.prepare(
            "SELECT ms FROM (
                SELECT ms, row_number() OVER (PARTITION BY endpoint ORDER BY recorded_ms DESC, rowid DESC) AS sample
                FROM rtt WHERE recorded_ms <= ?1
             ) WHERE sample = 1",
        )?;
        Ok(statement
            .query_map([i64::try_from(received_ms)?], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn miss_reason(&self, actual: &ActualLiquidation) -> Result<Option<String>> {
        let reason = self
            .conn
            .query_row(
                "SELECT reason FROM gaps
             WHERE (from_block <= ?1 AND to_block >= ?1 AND reason = 'downtime')
                OR (reason != 'downtime' AND from_block <= ?2 AND to_block >= ?2)
                OR (reason NOT IN ('downtime', 'restart') AND from_ms <= ?3 AND to_ms >= ?3)
             ORDER BY (reason = 'downtime') DESC, (reason = 'restart') DESC LIMIT 1",
                params![
                    i64::try_from(actual.block)?,
                    i64::try_from(actual.block.saturating_sub(1))?,
                    i64::try_from(actual.block_time_ms)?
                ],
                |row| row.get(0),
            )
            .optional()?;
        if matches!(reason.as_deref(), Some("downtime" | "restart")) {
            return Ok(Some("downtime".to_owned()));
        }
        let previous = i64::try_from(actual.block.saturating_sub(1))?;
        let watch_reason: Option<String> = self
            .conn
            .query_row(
                "SELECT reason FROM watch_miss
             WHERE protocol = ?1 AND borrower = ?2 AND state_block <= ?3
               AND (reason IN ('far_tier', 'near_tier') OR state_block = ?3)
             ORDER BY state_block DESC,
               CASE reason WHEN 'dropped_trial_job' THEN 0 WHEN 'rpc_error' THEN 1
                    ELSE 2 END, rowid DESC LIMIT 1",
                params![
                    actual.protocol.as_str(),
                    actual.borrower.as_slice(),
                    previous
                ],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(watch_reason) = watch_reason.filter(|reason| reason != "near_tier") {
            return Ok(Some(watch_reason));
        }
        if reason.is_some() {
            return Ok(reason);
        }
        let known: bool = self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM borrowers WHERE protocol = ?1 AND borrower = ?2)",
            params![actual.protocol.as_str(), actual.borrower.as_slice()],
            |row| row.get(0),
        )?;
        Ok((!known).then(|| "borrower not listed".to_owned()))
    }

    pub(crate) fn record_watch_reason(
        &self,
        protocol: Protocol,
        borrower: Address,
        block: u64,
        reason: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO watch_miss (protocol, borrower, state_block, reason)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                protocol.as_str(),
                borrower.as_slice(),
                i64::try_from(block)?,
                reason
            ],
        )?;
        Ok(())
    }

    pub(crate) fn set_live_estimate(
        &self,
        key: (B256, u64),
        received_class: Option<Class>,
        same_pair: Option<bool>,
        live_net_usd: Option<f64>,
        winner_net_usd: Option<f64>,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE actual_liquidations SET received_class = ?3, same_pair = ?4,
                live_net_usd = ?5, winner_net_usd = ?6 WHERE tx_hash = ?1 AND log_index = ?2",
            params![
                key.0.as_slice(),
                i64::try_from(key.1)?,
                received_class.map(Class::as_str),
                same_pair,
                live_net_usd,
                winner_net_usd
            ],
        )?;
        Ok(())
    }

    pub(crate) fn reserve_archive_call(&self, day: &str, method: &str, limit: u64) -> Result<bool> {
        Ok(self.conn.execute(
            &format!("INSERT INTO rpc_usage (day, method, count)
             SELECT ?1, ?2, 1 FROM ({ARCHIVE_USAGE}) WHERE today < ?3 AND month < {ARCHIVE_MONTH_LIMIT}
             ON CONFLICT (day, method) DO UPDATE SET count = count + 1"),
            params![day, method, i64::try_from(limit)?],
        )? == 1)
    }

    pub(crate) fn month_archive_calls(&self, day: &str) -> Result<i64> {
        Ok(self
            .conn
            .query_row(ARCHIVE_USAGE, [day], |row| row.get(1))?)
    }

    pub(crate) fn archive_resume_ms(&self, day: &str) -> Result<Option<u64>> {
        Ok(self.conn.query_row(
            &format!("SELECT CASE
                 WHEN month >= {ARCHIVE_MONTH_LIMIT} THEN unixepoch(?1, 'start of month', '+1 month') * 1000
                 WHEN today >= {ARCHIVE_DAY_LIMIT} THEN unixepoch(?1, '+1 day') * 1000
             END FROM ({ARCHIVE_USAGE})"),
            [day], |row| row.get::<_, Option<i64>>(0),
        )?.map(|ms| ms as u64))
    }

    pub fn open_or_extend_opportunity(&self, trial: &TrialRecord) -> Result<()> {
        self.record_eligible(
            trial.protocol,
            trial.borrower,
            trial.state_block,
            trial.head_received_ms,
        )
    }

    pub(crate) fn record_eligible(
        &self,
        protocol: Protocol,
        borrower: Address,
        block: u64,
        opened_ms: u64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO opportunities (protocol, borrower, first_block, last_block, opened_ms)
             VALUES (?1, ?2, ?3, ?3, ?4)
             ON CONFLICT (protocol, borrower) WHERE closed_block IS NULL
             DO UPDATE SET last_block = max(last_block, excluded.last_block)",
            params![
                protocol.as_str(),
                borrower.as_slice(),
                i64::try_from(block)?,
                i64::try_from(opened_ms)?,
            ],
        )?;
        Ok(())
    }

    pub fn close_opportunity(
        &self,
        protocol: Protocol,
        borrower: Address,
        block: u64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE opportunities SET closed_block = ?3
             WHERE protocol = ?1 AND borrower = ?2 AND closed_block IS NULL AND last_block <= ?3",
            params![
                protocol.as_str(),
                borrower.as_slice(),
                i64::try_from(block)?
            ],
        )?;
        Ok(())
    }

    pub fn close_all_opportunities(&self, block: u64) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        let block = i64::try_from(block)?;
        tx.execute(
            "INSERT INTO restart_closed_opportunities (protocol, borrower, first_block)
             SELECT protocol, borrower, first_block FROM opportunities
             WHERE closed_block IS NULL AND last_block <= ?1
             ON CONFLICT DO NOTHING",
            [block],
        )?;
        tx.execute(
            "UPDATE opportunities SET closed_block = last_block + 1
             WHERE closed_block IS NULL AND last_block <= ?1",
            [block],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn record_price_cooldown(
        &self,
        protocol: Protocol,
        asset: Address,
        block: u64,
        started_ms: u64,
        retry_ms: u64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO price_cooldowns (protocol, asset, block, started_ms, retry_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                protocol.as_str(),
                asset.as_slice(),
                i64::try_from(block)?,
                i64::try_from(started_ms)?,
                i64::try_from(retry_ms)?
            ],
        )?;
        Ok(())
    }

    pub fn opportunity_count(&self) -> Result<u64> {
        Ok(self
            .conn
            .query_row("SELECT count(*) FROM opportunities", [], |row| {
                row.get::<_, i64>(0)
            })?
            .try_into()?)
    }

    pub fn insert_actual(&self, actual: &ActualLiquidation) -> Result<bool> {
        let inserted = self.conn.execute(
            "INSERT INTO actual_liquidations (
                protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms,
                borrower, liquidator, debt, collateral, repay, gas_price
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            ON CONFLICT (tx_hash, log_index) DO NOTHING",
            params![
                actual.protocol.as_str(),
                actual.tx_hash.as_slice(),
                i64::try_from(actual.log_index)?,
                i64::try_from(actual.block)?,
                i64::try_from(actual.tx_index)?,
                i64::try_from(actual.block_time_ms)?,
                i64::try_from(actual.received_ms)?,
                actual.borrower.as_slice(),
                actual.liquidator.as_slice(),
                actual.debt.as_slice(),
                actual.collateral.as_slice(),
                actual.repay.to_string(),
                actual.gas_price.to_string(),
            ],
        )?;
        Ok(inserted == 1)
    }

    /// Reasons and facts supplied by callers must be free of RPC credentials.
    pub fn set_class(
        &self,
        key: (B256, u64),
        class: Class,
        reason: &str,
        facts: Value,
    ) -> Result<()> {
        let updated = self.conn.execute(
            "UPDATE actual_liquidations SET class = ?3, reason = ?4, facts = ?5,
                match_attempts = 0, match_retry_ms = 0
             WHERE tx_hash = ?1 AND log_index = ?2",
            params![
                key.0.as_slice(),
                i64::try_from(key.1)?,
                class.as_str(),
                redact(reason, &[]),
                sanitize(facts, &[]).to_string()
            ],
        )?;
        anyhow::ensure!(
            updated == 1,
            "expected one liquidation for {}:{}, updated {updated}",
            key.0,
            key.1
        );
        Ok(())
    }

    /// Replay details supplied by callers must be free of RPC credentials.
    pub fn set_estimate(
        &self,
        key: (B256, u64),
        net_usd: Option<f64>,
        detail: Value,
    ) -> Result<()> {
        let updated = self.conn.execute(
            "UPDATE actual_liquidations SET estimate_net_usd = ?3, estimate_detail = ?4
             WHERE tx_hash = ?1 AND log_index = ?2",
            params![
                key.0.as_slice(),
                i64::try_from(key.1)?,
                net_usd,
                sanitize(detail, &[]).to_string()
            ],
        )?;
        anyhow::ensure!(
            updated == 1,
            "expected one liquidation for {}:{}, updated {updated}",
            key.0,
            key.1
        );
        Ok(())
    }

    pub(crate) fn ready_matches(
        &self,
        now: u64,
        active_block: u64,
    ) -> Result<Vec<(ActualLiquidation, Class, u32)>> {
        let mut statement = self.conn.prepare(
            "SELECT protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms,
                    borrower, liquidator, debt, collateral, repay, gas_price, class, match_attempts
             FROM actual_liquidations
             WHERE match_retry_ms <= ?1 AND
                 ((class = 'Pending' AND (?2 = 0 OR block <= ?2)) OR
                  (class IN ('MidBlock', 'Missed', 'Late') AND estimate_detail IS NULL))
             ORDER BY (match_attempts > 0), (class <> 'Pending'), block DESC, tx_index, log_index
             LIMIT 64",
        )?;
        let mut rows =
            statement.query(params![i64::try_from(now)?, i64::try_from(active_block)?])?;
        let mut work = Vec::new();
        while let Some(row) = rows.next()? {
            let class = match row.get_ref(13)?.as_str()? {
                "Pending" => Class::Pending,
                "MidBlock" => Class::MidBlock,
                "Missed" => Class::Missed,
                "Late" => Class::Late,
                _ => unreachable!("filtered matcher classes"),
            };
            work.push((read_actual(row)?, class, row.get(14)?));
        }
        Ok(work)
    }

    pub(crate) fn fail_match(&self, key: (B256, u64), retry_ms: u64, error: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE actual_liquidations SET match_attempts = match_attempts + 1,
                match_retry_ms = ?3,
                class = CASE WHEN class = 'Pending' AND match_attempts >= 7 THEN 'Unresolved' ELSE class END,
                reason = CASE WHEN class = 'Pending' AND match_attempts >= 7 THEN ?4 ELSE reason END,
                received_class = CASE WHEN class = 'Pending' AND match_attempts >= 7 THEN NULL ELSE received_class END,
                estimate_detail = CASE WHEN class <> 'Pending' AND match_attempts >= 7
                    THEN json_object('error', ?4) ELSE estimate_detail END
             WHERE tx_hash = ?1 AND log_index = ?2",
            params![key.0.as_slice(), i64::try_from(key.1)?, i64::try_from(retry_ms)?, redact(error, &[])],
        )?;
        Ok(())
    }

    pub fn pending_actuals(&self) -> Result<Vec<ActualLiquidation>> {
        let mut statement = self.conn.prepare(
            "SELECT protocol, tx_hash, log_index, block, tx_index, block_time_ms, received_ms,
                    borrower, liquidator, debt, collateral, repay, gas_price
             FROM actual_liquidations WHERE class = ?1 ORDER BY block, tx_index, log_index",
        )?;
        let mut rows = statement.query([Class::Pending.as_str()])?;
        let mut actuals = Vec::new();
        while let Some(row) = rows.next()? {
            actuals.push(read_actual(row)?);
        }
        Ok(actuals)
    }

    pub fn record_gap(
        &self,
        from_ms: u64,
        to_ms: u64,
        from_block: impl Into<Option<u64>>,
        to_block: impl Into<Option<u64>>,
        reason: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO gaps (from_ms, to_ms, from_block, to_block, reason)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                i64::try_from(from_ms)?,
                i64::try_from(to_ms)?,
                from_block.into().map(i64::try_from).transpose()?,
                to_block.into().map(i64::try_from).transpose()?,
                redact(reason, &[])
            ],
        )?;
        Ok(())
    }

    pub(crate) fn extend_warmup(
        &self,
        started: u64,
        first: u64,
        block: u64,
        at: u64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE gaps SET to_ms = max(to_ms, ?3), to_block = max(to_block, ?4)
             WHERE rowid = (SELECT max(rowid) FROM gaps
                 WHERE reason = 'warmup' AND from_ms = ?1 AND from_block = ?2)",
            params![
                i64::try_from(started)?,
                i64::try_from(first)?,
                i64::try_from(at)?,
                i64::try_from(block)?
            ],
        )?;
        Ok(())
    }

    pub fn add_rpc_usage(&self, day: &str, method: &str, n: u64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO rpc_usage (day, method, count) VALUES (?1, ?2, ?3)
             ON CONFLICT (day, method) DO UPDATE SET count = count + excluded.count",
            params![day, method, i64::try_from(n)?],
        )?;
        Ok(())
    }

    /// Use an endpoint label for grouping RTT samples.
    pub fn record_rtt(&self, endpoint: &str, ms: f64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO rtt (endpoint, ms) VALUES (?1, ?2)",
            params![redact(endpoint, &[]), ms],
        )?;
        Ok(())
    }

    pub fn record_block_timing(
        &self,
        block: u64,
        recv_delay_ms: u64,
        judge_ms: u64,
        trial_ms: u64,
    ) -> Result<()> {
        self.record_block_timing_signed(block, i64::try_from(recv_delay_ms)?, judge_ms, trial_ms)
    }

    pub(crate) fn record_block_timing_signed(
        &self,
        block: u64,
        recv_delay_ms: i64,
        judge_ms: u64,
        trial_ms: u64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO block_timings (block, recv_delay_ms, judge_ms, trial_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                i64::try_from(block)?,
                recv_delay_ms,
                i64::try_from(judge_ms)?,
                i64::try_from(trial_ms)?
            ],
        )?;
        Ok(())
    }

    pub fn block_row(&self) -> Result<i64> {
        Ok(self.conn.query_row(
            "SELECT coalesce(max(rowid), 0) FROM block_timings",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn last_block_timing(&self) -> Result<Option<(u64, u64)>> {
        let row = self
            .conn
            .query_row(
                "SELECT block, recorded_ms FROM block_timings ORDER BY rowid DESC LIMIT 1",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        match row {
            Some((block, recorded)) => Ok(Some((block.try_into()?, recorded.try_into()?))),
            None => Ok(None),
        }
    }

    pub(crate) fn add_trial_ms(&self, block: u64, elapsed: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE block_timings SET trial_ms = trial_ms + ?2
             WHERE rowid = (SELECT max(rowid) FROM block_timings WHERE block = ?1)",
            params![i64::try_from(block)?, i64::try_from(elapsed)?],
        )?;
        Ok(())
    }

    pub fn borrowers(&self, protocol: Protocol) -> Result<Vec<Address>> {
        let mut stmt = self
            .conn
            .prepare("SELECT borrower FROM borrowers WHERE protocol = ?1 ORDER BY borrower")?;
        let rows = stmt.query_map([protocol.as_str()], |row| row.get(0).map(Address::new))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn borrower_count(&self, protocol: Protocol) -> Result<usize> {
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM borrowers WHERE protocol = ?1",
            [protocol.as_str()],
            |row| row.get(0),
        )?;
        Ok(count.try_into()?)
    }

    pub(crate) fn save_borrowers(
        &self,
        protocol: Protocol,
        borrowers: &[Address],
        cursor: &str,
        through: u64,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut insert = tx.prepare(
                "INSERT INTO borrowers (protocol, borrower) VALUES (?1, ?2)
                 ON CONFLICT (protocol, borrower) DO NOTHING",
            )?;
            for borrower in borrowers {
                insert.execute(params![protocol.as_str(), borrower.as_slice()])?;
            }
        }
        tx.execute(
            "INSERT INTO cursors (name, block) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET block = MAX(block, excluded.block)",
            params![cursor, i64::try_from(through)?],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn replace_near(&self, rows: &[NearRow], updated_ms: u64, warming: bool) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        tx.execute("DELETE FROM near_accounts", [])?;
        tx.execute("DELETE FROM near_debts", [])?;
        for row in rows {
            let debts: Vec<u8> = row.debt_assets.iter().flat_map(|a| a.0.0).collect();
            tx.prepare_cached("INSERT INTO near_debts VALUES (?1,?2,?3)")?
                .execute(params![
                    row.protocol.as_str(),
                    row.borrower.as_slice(),
                    debts
                ])?;
            let assets: Vec<u8> = row.assets.iter().flat_map(|a| a.0.0).collect();
            tx.prepare_cached("INSERT INTO near_accounts VALUES (?1,?2,?3,?4,?5,?6)")?
                .execute(params![
                    row.protocol.as_str(),
                    row.borrower.as_slice(),
                    row.health,
                    row.debt_usd,
                    assets,
                    i64::try_from(row.checked_ms)?
                ])?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO near_snapshot VALUES (1,?1,?2)",
            params![i64::try_from(updated_ms)?, warming],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Token names come from the chain and reach the browser, so keep only a safe subset.
    pub fn save_symbol(&self, protocol: Protocol, asset: Address, symbol: &str) -> Result<()> {
        let symbol: String = symbol
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || ".-_+".contains(*c))
            .take(20)
            .collect();
        self.conn.execute(
            "INSERT OR REPLACE INTO asset_symbols VALUES (?1,?2,?3)",
            params![protocol.as_str(), asset.as_slice(), symbol],
        )?;
        Ok(())
    }

    pub fn asset_support(&self, protocol: Protocol, asset: Address) -> Result<Option<bool>> {
        Ok(self
            .conn
            .prepare_cached("SELECT supported FROM asset_support WHERE protocol=? AND asset=?")?
            .query_row(params![protocol.as_str(), asset.as_slice()], |r| r.get(0))
            .optional()?)
    }

    pub fn save_support(&self, protocol: Protocol, asset: Address, supported: bool) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO asset_support VALUES (?,?,?)",
            params![protocol.as_str(), asset.as_slice(), supported],
        )?;
        Ok(())
    }

    pub fn has_symbol(&self, protocol: Protocol, asset: Address) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM asset_symbols WHERE protocol = ?1 AND asset = ?2)",
            params![protocol.as_str(), asset.as_slice()],
            |row| row.get(0),
        )?)
    }

    pub fn set_cursor(&self, name: &str, block: u64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO cursors (name, block) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET block = excluded.block",
            params![name, i64::try_from(block)?],
        )?;
        Ok(())
    }

    pub fn cursor(&self, name: &str) -> Result<Option<u64>> {
        Ok(self
            .conn
            .query_row("SELECT block FROM cursors WHERE name = ?1", [name], |row| {
                row.get::<_, i64>(0)
            })
            .optional()?
            .map(u64::try_from)
            .transpose()?)
    }
}

fn read_actual(row: &Row<'_>) -> Result<ActualLiquidation> {
    let protocol = match row.get_ref(0)?.as_str()? {
        "Venus" => Protocol::Venus,
        "Aave" => Protocol::Aave,
        _ => anyhow::bail!("invalid stored protocol"),
    };
    let address = |i| -> Result<Address> { Ok(Address::new(row.get(i)?)) };
    Ok(ActualLiquidation {
        protocol,
        tx_hash: B256::new(row.get(1)?),
        log_index: row.get::<_, i64>(2)?.try_into()?,
        block: row.get::<_, i64>(3)?.try_into()?,
        tx_index: row.get::<_, i64>(4)?.try_into()?,
        block_time_ms: row.get::<_, i64>(5)?.try_into()?,
        received_ms: row.get::<_, i64>(6)?.try_into()?,
        borrower: address(7)?,
        liquidator: address(8)?,
        debt: address(9)?,
        collateral: address(10)?,
        repay: row.get_ref(11)?.as_str()?.parse()?,
        gas_price: row.get_ref(12)?.as_str()?.parse()?,
    })
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY, started_ms BIGINT NOT NULL, stopped_ms BIGINT,
    git_sha TEXT NOT NULL, send_mode TEXT NOT NULL, config_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS price_history (
    id INTEGER PRIMARY KEY, protocol TEXT NOT NULL, asset BLOB NOT NULL,
    block BIGINT NOT NULL, observed_ms BIGINT NOT NULL, price TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS price_history_window ON price_history(protocol,asset,observed_ms);
CREATE INDEX IF NOT EXISTS price_history_latest ON price_history(protocol,asset,id);

CREATE TABLE IF NOT EXISTS send_baseline(
 signer BLOB PRIMARY KEY, last_id INTEGER NOT NULL, nonce INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS send_live(singleton INTEGER PRIMARY KEY CHECK(singleton=1),balance_warning INTEGER NOT NULL,disabled INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS send_runtime(singleton INTEGER PRIMARY KEY CHECK(singleton=1),mode TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sends (
 id INTEGER PRIMARY KEY, mode TEXT NOT NULL, created_ms INTEGER NOT NULL, block INTEGER NOT NULL,
 protocol TEXT NOT NULL, borrower BLOB NOT NULL, debt BLOB NOT NULL, collateral BLOB NOT NULL,
 repay TEXT NOT NULL, gross_usd REAL, gas_usd REAL, nonce INTEGER, gas_price TEXT NOT NULL,
 tx_hash BLOB, status TEXT NOT NULL, reason TEXT, gas_used INTEGER, failed_gas_usd REAL,
 profit TEXT, latency_ms INTEGER, estimated_gas INTEGER NOT NULL, signer BLOB, target BLOB
);
CREATE INDEX IF NOT EXISTS send_history ON sends(borrower,created_ms);
CREATE INDEX IF NOT EXISTS send_status ON sends(status,created_ms);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON sends((1)) WHERE status IN ('Pending','Unknown');
CREATE TABLE IF NOT EXISTS send_reset(singleton INTEGER PRIMARY KEY CHECK(singleton=1),last_id INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS trials (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, state_block INTEGER NOT NULL,
    head_received_ms INTEGER NOT NULL, started_ms INTEGER NOT NULL, finished_ms INTEGER NOT NULL,
    debt BLOB NOT NULL, collateral BLOB NOT NULL, repay TEXT NOT NULL, profit TEXT,
    profit_usd REAL, gas_used INTEGER NOT NULL, gas_estimated INTEGER NOT NULL,
    gas_price TEXT NOT NULL, net_usd REAL, error TEXT
);
CREATE INDEX IF NOT EXISTS trials_by_borrower ON trials (protocol, borrower, state_block);
CREATE TABLE IF NOT EXISTS opportunities (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, first_block INTEGER NOT NULL,
    last_block INTEGER NOT NULL, opened_ms INTEGER NOT NULL, closed_block INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS open_opportunity
    ON opportunities (protocol, borrower) WHERE closed_block IS NULL;
CREATE TABLE IF NOT EXISTS actual_liquidations (
    protocol TEXT NOT NULL, tx_hash BLOB NOT NULL, log_index INTEGER NOT NULL,
    block INTEGER NOT NULL, tx_index INTEGER NOT NULL,
    block_time_ms INTEGER NOT NULL, received_ms INTEGER NOT NULL,
    borrower BLOB NOT NULL, liquidator BLOB NOT NULL, debt BLOB NOT NULL, collateral BLOB NOT NULL,
    repay TEXT NOT NULL, gas_price TEXT NOT NULL, class TEXT NOT NULL DEFAULT 'Pending',
    reason TEXT, facts TEXT, estimate_net_usd REAL, estimate_detail TEXT,
    PRIMARY KEY (tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS actual_by_class ON actual_liquidations (class, block, tx_index, log_index);
CREATE TABLE IF NOT EXISTS gaps (
    from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, from_block INTEGER, to_block INTEGER,
    reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS nodereal_usage (
    month TEXT PRIMARY KEY, used_cu INTEGER NOT NULL, fetched_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS rpc_usage (
    day TEXT NOT NULL, method TEXT NOT NULL, count INTEGER NOT NULL, PRIMARY KEY (day, method)
);
CREATE TABLE IF NOT EXISTS rtt (
    endpoint TEXT NOT NULL, ms REAL NOT NULL, recorded_ms INTEGER NOT NULL
        DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER))
);
CREATE TABLE IF NOT EXISTS block_timings (
    block INTEGER NOT NULL, recv_delay_ms INTEGER NOT NULL, judge_ms INTEGER NOT NULL,
    trial_ms INTEGER NOT NULL,
    recorded_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000 AS INTEGER))
);
CREATE TABLE IF NOT EXISTS restart_closed_opportunities (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, first_block INTEGER NOT NULL,
    PRIMARY KEY (protocol, borrower, first_block)
);
CREATE TABLE IF NOT EXISTS price_cooldowns (
    protocol TEXT NOT NULL, asset BLOB NOT NULL, block INTEGER NOT NULL,
    started_ms INTEGER NOT NULL, retry_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS block_timings_by_recorded_ms ON block_timings (recorded_ms);
CREATE INDEX IF NOT EXISTS block_timings_latency ON block_timings (recorded_ms, block, recv_delay_ms, judge_ms) WHERE recorded_ms > 0;
CREATE INDEX IF NOT EXISTS block_timings_by_block ON block_timings (block);
CREATE INDEX IF NOT EXISTS trials_by_finished_ms ON trials (finished_ms);
CREATE INDEX IF NOT EXISTS opportunities_by_opened_ms ON opportunities (opened_ms);
CREATE INDEX IF NOT EXISTS actual_by_block_time_ms ON actual_liquidations (block_time_ms);
CREATE INDEX IF NOT EXISTS pending_actual_by_time ON actual_liquidations (block_time_ms) WHERE class = 'Pending';
CREATE INDEX IF NOT EXISTS actual_by_borrower_block ON actual_liquidations (protocol, borrower, block);
CREATE INDEX IF NOT EXISTS gaps_by_to_ms ON gaps (to_ms);
CREATE INDEX IF NOT EXISTS gaps_by_from_ms ON gaps (from_ms);
CREATE INDEX IF NOT EXISTS gaps_by_to_block ON gaps (to_block);
CREATE TABLE IF NOT EXISTS borrowers (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, PRIMARY KEY (protocol, borrower)
);
CREATE TABLE IF NOT EXISTS watch_miss (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, state_block INTEGER NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY (protocol, borrower, state_block, reason)
);
CREATE TABLE IF NOT EXISTS near_accounts (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, health REAL NOT NULL, debt_usd REAL NOT NULL,
    assets BLOB NOT NULL, checked_ms INTEGER NOT NULL, PRIMARY KEY (protocol, borrower)
);
CREATE TABLE IF NOT EXISTS near_debts (
    protocol TEXT NOT NULL, borrower BLOB NOT NULL, assets BLOB NOT NULL, PRIMARY KEY (protocol, borrower)
);
CREATE TABLE IF NOT EXISTS asset_support (
    protocol TEXT NOT NULL, asset BLOB NOT NULL, supported INTEGER NOT NULL, PRIMARY KEY (protocol, asset)
);
CREATE TABLE IF NOT EXISTS near_snapshot (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), updated_ms INTEGER NOT NULL, warming INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS asset_symbols (
    protocol TEXT NOT NULL, asset BLOB NOT NULL, symbol TEXT NOT NULL, PRIMARY KEY (protocol, asset)
);
CREATE INDEX IF NOT EXISTS profitable_trials ON trials (protocol, finished_ms) WHERE net_usd > 0;
CREATE TABLE IF NOT EXISTS cursors (name TEXT PRIMARY KEY NOT NULL, block INTEGER NOT NULL);
";
