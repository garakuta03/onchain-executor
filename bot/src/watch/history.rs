use super::*;
use crate::send::{Limits, SendMode};
use rusqlite::{Connection, OptionalExtension, params};

pub(super) fn start(store: &Store, (mode, limits): (SendMode, Limits)) -> Result<i64> {
    // Only accept numeric limits and compile-time public labels here.
    let config = json!({
        "limits": limits, "block_ms": BLOCK_MS, "batch": BATCH,
        "multicall_concurrency": borrowers::multicall::MAX_CONCURRENT,
        "heavy_batch_limit": borrowers::multicall::HEAVY_LIMIT,
        "public_rpc_names": PUBLIC_RPC_NAMES,
    });
    let sha = option_env!("GIT_SHA")
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown");
    Ok(store.connection().query_row(
        "INSERT INTO runs(started_ms,git_sha,send_mode,config_json) VALUES(?,?,?,?) RETURNING id",
        params![
            i64::try_from(now_ms())?,
            sha,
            mode.as_str(),
            config.to_string()
        ],
        |row| row.get(0),
    )?)
}

pub(super) fn stop(store: &Store, id: i64) -> Result<()> {
    store.connection().execute(
        "UPDATE runs SET stopped_ms=? WHERE id=?",
        params![i64::try_from(now_ms())?, id],
    )?;
    Ok(())
}

pub(super) struct Batch {
    pub block: u64,
    pub observed_ms: u64,
    pub readings: Vec<(Key, Option<U256>)>,
}

// One ordered writer. Seed each asset lazily on first observation after restart.
// Compare exact values independently of the judge's movement threshold.
pub(super) fn write(path: &Path, mut rx: tokio::sync::mpsc::Receiver<Batch>, logger: &Logger) {
    let mut db = None;
    let mut last = HashMap::new();
    while let Some(batch) = rx.blocking_recv() {
        let block = batch.block;
        let result = (|| {
            if db.is_none() {
                db = Some(Connection::open(path)?);
            }
            write_batch(db.as_mut().unwrap(), &mut last, batch)
        })();
        if let Err(error) = result {
            // The cache can contain changes from a rolled-back transaction.
            last.clear();
            db = None;
            log(
                logger,
                "price_history",
                json!({"block":block}),
                Some(&error.to_string()),
            );
        }
    }
}

fn write_batch(db: &mut Connection, last: &mut HashMap<Key, U256>, batch: Batch) -> Result<()> {
    let mut changes = Vec::new();
    for (key @ (protocol, asset), price) in batch.readings {
        let Some(price) = price else { continue };
        if let std::collections::hash_map::Entry::Vacant(entry) = last.entry(key) {
            let raw: Option<String> = db.prepare_cached(
                    "SELECT price FROM price_history WHERE protocol=? AND asset=? ORDER BY id DESC LIMIT 1"
                )?.query_row(params![protocol.as_str(),asset.as_slice()], |r| r.get(0)).optional()?;
            if let Some(raw) = raw {
                entry.insert(raw.parse::<U256>()?);
            }
        }
        if last.insert(key, price) != Some(price) {
            changes.push((protocol, asset, price.to_string()));
        }
    }
    if changes.is_empty() {
        return Ok(());
    }
    let tx = db.transaction()?;
    {
        let mut insert = tx.prepare_cached(
            "INSERT INTO price_history(protocol,asset,block,observed_ms,price) VALUES(?,?,?,?,?)",
        )?;
        for (protocol, asset, price) in changes {
            insert.execute(params![
                protocol.as_str(),
                asset.as_slice(),
                i64::try_from(batch.block)?,
                i64::try_from(batch.observed_ms)?,
                price
            ])?;
        }
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_only_close_on_clean_stop() -> Result<()> {
        let store = Store::open(":memory:")?;
        let settings = (SendMode::Shadow, Limits::default());
        let first = start(&store, settings)?;
        let second = start(&store, settings)?;
        stop(&store, second)?;
        let db = store.connection();
        assert_ne!(first, second);
        assert!(db.query_row(
            "SELECT stopped_ms IS NULL FROM runs WHERE id=?",
            [first],
            |r| r.get::<_, bool>(0)
        )?);
        let (mode, raw) = db.query_row(
            "SELECT send_mode,config_json FROM runs
             WHERE id=? AND stopped_ms>=started_ms AND git_sha<>''",
            [second],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )?;
        assert_eq!(mode, "shadow");
        let config: serde_json::Value = serde_json::from_str(&raw)?;
        assert_eq!(config["limits"]["max_repay_usd"], settings.1.max_repay_usd);
        assert_eq!(config["public_rpc_names"], json!(PUBLIC_RPC_NAMES));
        assert!(!raw.contains("://"));
        Ok(())
    }

    #[test]
    fn failed_batch_does_not_poison_cache_or_stop_writer() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("prices-retry-{}", std::process::id()));
        let path = dir.join("bot.sqlite");
        let store = Store::open(&path)?;
        store.connection().execute_batch("CREATE TRIGGER fail_once BEFORE INSERT ON price_history WHEN NEW.block=1 BEGIN SELECT RAISE(ABORT,'test'); END;")?;
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        for block in 1..=2 {
            tx.blocking_send(Batch {
                block,
                observed_ms: block,
                readings: vec![((Protocol::Venus, Address::ZERO), Some(U256::ONE))],
            })
            .unwrap();
        }
        drop(tx);
        write(&path, rx, &Logger::new(&dir.join("logs"), vec![]));
        assert_eq!(
            store
                .connection()
                .query_row("SELECT block FROM price_history", [], |r| r
                    .get::<_, i64>(0))?,
            2
        );
        drop(store);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn exact_changes_survive_restart_and_missing_readings() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("prices-{}-{}", std::process::id(), now_ms()));
        let path = dir.join("bot.sqlite");
        let store = Store::open(&path)?;
        let venus = (Protocol::Venus, Address::ZERO);
        let aave = (Protocol::Aave, Address::ZERO);
        let high = U256::MAX;
        for (block, values) in [
            (1, vec![Some(high), None, Some(high)]),
            (4, vec![Some(high), Some(high - U256::ONE), Some(high)]),
        ] {
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            for (i, value) in values.into_iter().enumerate() {
                let block = block + i as u64;
                tx.blocking_send(Batch {
                    block,
                    observed_ms: block * 1000,
                    readings: vec![(venus, value), (aave, Some(high))],
                })
                .unwrap();
            }
            drop(tx);
            write(&path, rx, &Logger::new(&dir, vec![]));
        }
        let rows = store
            .connection()
            .prepare("SELECT block,price FROM price_history ORDER BY id")?
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            rows,
            vec![
                (1, high.to_string()),
                (1, high.to_string()),
                (5, (high - U256::ONE).to_string()),
                (6, high.to_string())
            ]
        );
        drop(store);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
