use super::*;
use crate::log::Logger;
use rusqlite::Connection;

pub fn reset(db: &Connection) -> Result<()> {
    db.execute("INSERT OR REPLACE INTO send_reset(singleton,last_id) SELECT 1,coalesce(max(id),0) FROM sends",[])?;
    Ok(())
}
/// `debt` only separates VAI, which is never sent, from real send decisions.
pub(crate) fn context(
    db: &Connection,
    now_ms: u64,
    borrower: Address,
    debt: Address,
) -> Result<Context> {
    let day = i64::try_from(now_ms)? / 86400000 * 86400000;
    let sql = "SELECT
        EXISTS(SELECT 1 FROM sends WHERE status IN ('Pending','Unknown')),
        (SELECT count(*) FROM sends WHERE status='Reverted' AND id>max(
            coalesce((SELECT last_id FROM send_reset),0),
            coalesce((SELECT max(id) FROM sends WHERE status='Success'),0))),
        (SELECT CASE WHEN count(*)=count(failed_gas_usd) THEN coalesce(sum(failed_gas_usd),0) END
            FROM sends WHERE status='Reverted' AND created_ms>=?1 AND created_ms<?2),
        (SELECT max(created_ms) FROM sends WHERE borrower=?3 AND status!='Skipped' AND NOT (mode='live' AND status='Shadow') AND (debt=?4)=?5)";
    Ok(db.query_row(
        sql,
        params![
            day,
            day + 86_400_000,
            borrower.as_slice(),
            crate::trial::VAI.as_slice(),
            debt == crate::trial::VAI
        ],
        |r| {
            Ok(Context {
                now_ms,
                in_flight: r.get(0)?,
                consecutive_failures: r.get(1)?,
                failed_gas_usd: r.get(2)?,
                last_send_ms: r.get::<_, Option<i64>>(3)?.map(|t| t as u64),
                ..Default::default()
            })
        },
    )?)
}

pub(super) fn record(
    db: &Connection,
    c: &Candidate,
    now: u64,
    mode: SendMode,
    skip: Option<Skip>,
) -> Result<i64> {
    let status = decision_status(mode, skip);
    let sql = "INSERT INTO sends(
        mode,created_ms,block,protocol,borrower,debt,collateral,repay,
        gross_usd,gas_usd,gas_price,status,reason,estimated_gas)
        SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14
        WHERE ?13 IS NULL OR NOT EXISTS(
            SELECT 1 FROM sends WHERE borrower=?5 AND reason=?13 AND created_ms>?2-60000
            AND (debt=?15)=?16)";
    let n = db.execute(
        sql,
        params![
            mode.as_str(),
            i64::try_from(now)?,
            i64::try_from(c.state_block)?,
            c.protocol.as_str(),
            c.borrower.as_slice(),
            c.debt.as_slice(),
            c.collateral.as_slice(),
            c.repay.to_string(),
            c.gross_usd.is_finite().then_some(c.gross_usd),
            c.gas_usd.is_finite().then_some(c.gas_usd),
            c.gas_price.to_string(),
            format!("{status:?}"),
            skip.map(Skip::as_str),
            i64::try_from(c.gas_used)?,
            crate::trial::VAI.as_slice(),
            c.debt == crate::trial::VAI
        ],
    )?;
    Ok(if n == 0 { 0 } else { db.last_insert_rowid() })
}

pub fn stuck(db: &Connection) -> Result<Option<(i64, Address, u64)>> {
    use rusqlite::OptionalExtension;
    let row = db
        .query_row(
            "SELECT id,signer,nonce FROM sends WHERE status IN ('Pending','Unknown')",
            [],
            |r| Ok((r.get(0)?, Address::new(r.get(1)?), r.get::<_, i64>(2)?)),
        )
        .optional()?;
    row.map(|(id, signer, n)| Ok((id, signer, n.try_into()?)))
        .transpose()
}
pub fn release(db: &Connection, id: i64) -> Result<()> {
    anyhow::ensure!(
        db.execute(
            "UPDATE sends SET status='Released' WHERE id=? AND mode='fork' AND status IN ('Pending','Unknown')",
            [id]
        )? == 1,
        "no matching unresolved send"
    );
    if let Some(path) = db.path().filter(|p| !p.is_empty()) {
        let logger = Logger::new(&std::path::Path::new(path).with_file_name("logs"), vec![]);
        outcome(db, &logger, id, Status::Released);
    }
    Ok(())
}

pub(super) fn decision_status(mode: SendMode, skip: Option<Skip>) -> Status {
    match (skip, mode) {
        (Some(Skip::NotArmed | Skip::Disabled), SendMode::Live) => Status::Shadow,
        (Some(_), _) => Status::Skipped,
        (_, SendMode::Shadow) => Status::Shadow,
        _ => Status::Pending,
    }
}

pub(super) fn short(borrower: Address) -> String {
    let addr = format!("{borrower:#x}");
    format!("{}…{}", &addr[..6], &addr[38..])
}

pub(super) fn outcome(db: &Connection, logger: &Logger, id: i64, status: Status) {
    use alloy::primitives::B256;
    use serde_json::json;

    let input = db.query_row(
        "SELECT mode,block,protocol,borrower,nonce,tx_hash,gas_used,gross_usd,gas_usd,failed_gas_usd,reason
         FROM sends WHERE id=?",
        [id],
        |r| {
            Ok(json!({
                "id": id,
                "mode": r.get::<_, String>(0)?,
                "block": r.get::<_, i64>(1)?,
                "protocol": r.get::<_, String>(2)?,
                "borrower": short(Address::new(r.get(3)?)),
                "nonce": r.get::<_, Option<i64>>(4)?,
                "tx_hash": r.get::<_, Option<[u8; 32]>>(5)?.map(B256::new),
                "gas_used": r.get::<_, Option<i64>>(6)?,
                "gross_usd": r.get::<_, Option<f64>>(7)?,
                "gas_usd": r.get::<_, Option<f64>>(8)?,
                "failed_gas_usd": r.get::<_, Option<f64>>(9)?,
                "status": format!("{status:?}"),
                "reason": r.get::<_, Option<String>>(10)?,
            }))
        },
    );
    match input {
        Ok(input) => logger.log("send", "outcome", input, None),
        Err(_) => eprintln!("failed to read send {id} for activity log"),
    }
}

pub(super) fn unknown(db: &Connection, logger: &Logger, id: i64) -> Result<()> {
    if db.execute(
        "UPDATE sends SET status='Unknown' WHERE id=? AND status='Pending'",
        [id],
    )? == 1
    {
        outcome(db, logger, id, Status::Unknown);
    } else {
        anyhow::ensure!(
            db.query_row("SELECT status='Unknown' FROM sends WHERE id=?", [id], |r| r
                .get::<_, bool>(0))?,
            "send already resolved"
        );
    }
    Ok(())
}
