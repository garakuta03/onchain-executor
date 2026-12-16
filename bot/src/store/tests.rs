use super::*;

fn actual() -> ActualLiquidation {
    ActualLiquidation {
        protocol: Protocol::Aave,
        tx_hash: B256::repeat_byte(1),
        log_index: 2,
        block: 12,
        tx_index: 3,
        block_time_ms: 1_800_000_000_000,
        received_ms: 1_800_000_000_020,
        borrower: Address::repeat_byte(4),
        liquidator: Address::repeat_byte(5),
        debt: Address::repeat_byte(6),
        collateral: Address::repeat_byte(7),
        repay: U256::MAX,
        gas_price: u128::MAX,
    }
}

#[test]
fn same_actual_is_counted_once() {
    let store = Store::open(":memory:").unwrap();
    let mut a = actual();
    assert!(store.insert_actual(&a).unwrap());
    assert!(!store.insert_actual(&a).unwrap());
    assert_eq!(store.pending_actuals().unwrap(), vec![a.clone()]);
    let key = (a.tx_hash, a.log_index);
    store
        .set_class(
            key,
            Class::Late,
            "deadline",
            serde_json::json!({"net_usd": 3.0}),
        )
        .unwrap();
    store
        .set_estimate(key, Some(5.0), serde_json::json!({"source": "replay"}))
        .unwrap();
    assert!(!store.insert_actual(&a).unwrap());
    assert!(store.pending_actuals().unwrap().is_empty());
    let saved = store
        .conn
        .query_row(
            "SELECT class, facts, estimate_net_usd, estimate_detail FROM actual_liquidations",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, f64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        saved,
        (
            "Late".into(),
            r#"{"net_usd":3.0}"#.into(),
            5.0,
            r#"{"source":"replay"}"#.into()
        )
    );
    a.log_index += 1;
    assert!(store.insert_actual(&a).unwrap());
    assert_eq!(store.pending_actuals().unwrap(), vec![a]);
}

fn trial() -> TrialRecord {
    TrialRecord {
        partial_quote: false,
        path: Default::default(),
        protocol: Protocol::Venus,
        borrower: Address::ZERO,
        state_block: 10,
        head_received_ms: 1_800_000_000_000,
        started_ms: 1_800_000_000_001,
        finished_ms: 1_800_000_000_002,
        debt: Address::ZERO,
        collateral: Address::ZERO,
        repay: U256::MAX,
        profit: Some(U256::MAX),
        profit_usd: Some(3.0),
        gas_used: 123,
        gas_estimated: true,
        gas_price: u128::MAX,
        net_usd: Some(2.0),
        error: None,
    }
}

#[test]
fn consecutive_eligible_trials_form_one_opportunity() {
    let store = Store::open(":memory:").unwrap();
    let mut trial = trial();
    for block in 10..=12 {
        trial.state_block = block;
        store.insert_trial(&trial).unwrap();
        store.open_or_extend_opportunity(&trial).unwrap();
        assert_eq!(store.opportunity_count().unwrap(), 1);
    }
    store
        .close_opportunity(trial.protocol, trial.borrower, 13)
        .unwrap();
    trial.state_block = 20;
    store.open_or_extend_opportunity(&trial).unwrap();
    assert_eq!(store.opportunity_count().unwrap(), 2);
}

#[test]
fn readonly_store_rejects_writes() {
    let dir = std::env::temp_dir().join(format!("bot-store-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("test.sqlite");
    {
        let store = Store::open(&path).unwrap();
        store.set_cursor("logs", 12).unwrap();
    }
    {
        let ro = Store::open_readonly(&path).unwrap();
        assert_eq!(ro.cursor("logs").unwrap(), Some(12));
        assert!(ro.record_rtt("x", 1.0).is_err());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn block_timing_records_utc_epoch_milliseconds() {
    use std::time::{SystemTime, UNIX_EPOCH};

    let now_ms = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
    };
    let store = Store::open(":memory:").unwrap();
    let before = now_ms();
    store.record_block_timing(12, 30, 4, 6).unwrap();
    let after = now_ms();
    let recorded_ms: i64 = store
        .conn
        .query_row(
            "SELECT recorded_ms FROM block_timings WHERE block = 12",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!((before..=after).contains(&u128::try_from(recorded_ms).unwrap()));
}

#[test]
fn updating_a_missing_actual_returns_an_error() {
    let store = Store::open(":memory:").unwrap();
    let a = actual();
    store.insert_actual(&a).unwrap();
    let missing = (a.tx_hash, a.log_index + 1);
    assert!(
        store
            .set_class(missing, Class::Late, "deadline", Value::Null)
            .is_err()
    );
    assert!(store.set_estimate(missing, None, Value::Null).is_err());
    assert_eq!(store.pending_actuals().unwrap(), vec![a]);
}

#[test]
fn close_all_opportunities_ends_open_rows_across_protocols() {
    let store = Store::open(":memory:").unwrap();
    let mut trial = trial();
    store.open_or_extend_opportunity(&trial).unwrap();
    store
        .close_opportunity(trial.protocol, trial.borrower, 11)
        .unwrap();
    store.open_or_extend_opportunity(&trial).unwrap();
    trial.protocol = Protocol::Aave;
    store.open_or_extend_opportunity(&trial).unwrap();
    store.close_all_opportunities(12).unwrap();
    store.close_all_opportunities(13).unwrap();

    let mut statement = store
        .conn
        .prepare("SELECT closed_block FROM opportunities ORDER BY rowid")
        .unwrap();
    let closed = statement
        .query_map([], |row| row.get::<_, Option<i64>>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(closed, vec![Some(11), Some(11), Some(11)]);

    trial.state_block = 14;
    store.open_or_extend_opportunity(&trial).unwrap();
    assert_eq!(store.opportunity_count().unwrap(), 4);
    store.close_all_opportunities(14).unwrap();
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT closed_block FROM opportunities WHERE first_block = 14",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        15
    );
}

#[test]
fn open_creates_missing_parent_directories() {
    let dir = std::env::temp_dir().join(format!("bot-store-parents-{}", std::process::id()));
    let path = dir.join("nested/state/test.sqlite");
    drop(Store::open(&path).unwrap());
    assert!(path.is_file());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reopening_preserves_actual_cursor_and_open_opportunity() {
    let dir = std::env::temp_dir().join(format!("bot-store-reopen-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("test.sqlite");
    let a = actual();
    let mut trial = trial();
    {
        let store = Store::open(&path).unwrap();
        assert!(store.insert_actual(&a).unwrap());
        store.set_cursor("logs", a.block).unwrap();
        store.open_or_extend_opportunity(&trial).unwrap();
    }
    {
        let store = Store::open(&path).unwrap();
        assert!(!store.insert_actual(&a).unwrap());
        assert_eq!(store.pending_actuals().unwrap(), vec![a.clone()]);
        assert_eq!(store.cursor("logs").unwrap(), Some(a.block));
        trial.state_block += 1;
        store.open_or_extend_opportunity(&trial).unwrap();
        assert_eq!(store.opportunity_count().unwrap(), 1);
        let state = store
            .conn
            .query_row(
                "SELECT first_block, last_block, closed_block FROM opportunities",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(state, (10, 11, None));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reopening_legacy_block_timings_preserves_samples() {
    let dir = std::env::temp_dir().join(format!("bot-store-legacy-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("test.sqlite");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE block_timings (
                block INTEGER NOT NULL, recv_delay_ms INTEGER NOT NULL,
                judge_ms INTEGER NOT NULL, trial_ms INTEGER NOT NULL
             );
             INSERT INTO block_timings VALUES (12, 30, 4, 6);",
        )
        .unwrap();
    }
    for _ in 0..2 {
        let store = Store::open(&path).unwrap();
        let sample = store
            .conn
            .query_row(
                "SELECT block, recv_delay_ms, judge_ms, trial_ms, recorded_ms FROM block_timings",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(sample, (12, 30, 4, 6, 0));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn matcher_only_uses_trials_from_the_opportunity_covering_the_previous_block() {
    let store = Store::open(":memory:").unwrap();
    let mut rec = trial();
    rec.state_block = 10;
    store.open_or_extend_opportunity(&rec).unwrap();
    store.insert_trial(&rec).unwrap();
    store
        .close_opportunity(rec.protocol, rec.borrower, 11)
        .unwrap();
    assert_eq!(
        store
            .opportunity_trials(rec.protocol, rec.borrower, 11)
            .unwrap()
            .as_slice(),
        std::slice::from_ref(&rec)
    );
    store
        .record_eligible(rec.protocol, rec.borrower, 20, 0)
        .unwrap();
    assert!(
        store
            .opportunity_trials(rec.protocol, rec.borrower, 21)
            .unwrap()
            .is_empty()
    );
    rec.state_block = 20;
    store.insert_trial(&rec).unwrap();
    store.close_all_opportunities(30).unwrap();
    assert_eq!(
        store
            .opportunity_trials(rec.protocol, rec.borrower, 21)
            .unwrap()
            .as_slice(),
        std::slice::from_ref(&rec)
    );
    assert!(
        store
            .opportunity_trials(rec.protocol, rec.borrower, 30)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn watcher_miss_reasons_prefer_specific_failures_to_tier_and_gaps() {
    let store = Store::open(":memory:").unwrap();
    let a = actual();
    let block = a.block - 1;
    store
        .record_watch_reason(a.protocol, a.borrower, block - 1, "far_tier")
        .unwrap();
    assert_eq!(store.miss_reason(&a).unwrap().as_deref(), Some("far_tier"));
    store
        .record_watch_reason(a.protocol, a.borrower, block, "rpc_error")
        .unwrap();
    assert_eq!(store.miss_reason(&a).unwrap().as_deref(), Some("rpc_error"));
    store
        .record_watch_reason(a.protocol, a.borrower, block, "dropped_trial_job")
        .unwrap();
    assert_eq!(
        store.miss_reason(&a).unwrap().as_deref(),
        Some("dropped_trial_job")
    );
    store
        .record_gap(0, 0, a.block, a.block, "downtime")
        .unwrap();
    assert_eq!(store.miss_reason(&a).unwrap().as_deref(), Some("downtime"));
}

#[test]
fn fresh_match_work_precedes_retries_and_classification_survives_estimate_retry() {
    let store = Store::open(":memory:").unwrap();
    let a = actual();
    let mut b = a.clone();
    b.log_index += 1;
    store.insert_actual(&a).unwrap();
    store.insert_actual(&b).unwrap();
    let key = (a.tx_hash, a.log_index);
    store.fail_match(key, 10, "test failure").unwrap();
    let ready = store.ready_matches(10, 0).unwrap();
    assert_eq!(
        ready
            .iter()
            .map(|(row, _, _)| row.log_index)
            .collect::<Vec<_>>(),
        [b.log_index, a.log_index]
    );
    assert_eq!(store.ready_matches(9, 0).unwrap().len(), 1);
    store
        .set_class(
            key,
            Class::MidBlock,
            "previous block healthy",
            serde_json::json!({"eligible_at_prev": false}),
        )
        .unwrap();
    assert_eq!(store.pending_actuals().unwrap(), [b]);
    store.fail_match(key, 20, "test failure").unwrap();
    assert_eq!(store.ready_matches(20, 0).unwrap()[1].1, Class::MidBlock);
    store
        .set_estimate(key, Some(2.0), serde_json::json!({"state_block": a.block}))
        .unwrap();
    assert_eq!(store.ready_matches(20, 0).unwrap().len(), 1);
}

#[test]
fn matcher_migration_requeues_classification_using_a_closed_opportunity() {
    let dir = std::env::temp_dir().join(format!("task8-matcher-migration-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("bot.sqlite");
    let a = actual();
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let store = Store { conn };
        store.insert_actual(&a).unwrap();
        store
            .record_eligible(a.protocol, a.borrower, 7, 100)
            .unwrap();
        store.close_opportunity(a.protocol, a.borrower, 9).unwrap();
        store
            .record_eligible(a.protocol, a.borrower, 11, 200)
            .unwrap();
        store
            .record_gap(100, 200, a.block, a.block, "downtime")
            .unwrap();
        store.conn.execute(
            "UPDATE actual_liquidations SET class = 'InTime', facts = '{\"selected_state_block\":7}'",
            [],
        ).unwrap();
    }
    {
        let store = Store::open(&db).unwrap();
        let pending = store.pending_actuals().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].received_ms, 0);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn pending_health_index_migrates_in_place_and_preserves_usage_and_events() {
    let dir = std::env::temp_dir().join(format!("final-fix-migration-{}", std::process::id()));
    let db = dir.join("bot.sqlite");
    let event = ActualLiquidation {
        block_time_ms: 50,
        ..actual()
    };
    {
        let store = Store::open(&db).unwrap();
        store
            .conn
            .execute_batch(
                "DROP INDEX IF EXISTS pending_actual_by_time; DROP TABLE nodereal_usage;",
            )
            .unwrap();
        store.insert_actual(&event).unwrap();
        store
            .add_rpc_usage("1970-01-01", "archive:eth_call", 15)
            .unwrap();
        store.set_cursor(crate::matcher::CURSOR, 50).unwrap();
        store.set_cursor(crate::matcher::OBSERVED, 75).unwrap();
        let health = crate::stats::health(&store, event.block_time_ms + 500).unwrap();
        assert_eq!(health.pending_liquidation_events, 1);
        assert_eq!(health.oldest_pending_liquidation_age_ms, Some(500));
        assert_eq!(health.liquidation_cursor_lag_blocks, Some(25));
        assert_eq!(health.month_to_date_archive_calls, 15);
        assert!(health.nodereal_usage.is_none());
    }
    for _ in 0..2 {
        let store = Store::open(&db).unwrap();
        assert_eq!(
            store.pending_actuals().unwrap().as_slice(),
            std::slice::from_ref(&event)
        );
        assert_eq!(store.month_archive_calls("1970-01-02").unwrap(), 15);
        for (used, remaining) in [(123, 9_999_877), (10_000_001, 0)] {
            store.save_nodereal_usage(used, 1234).unwrap();
            let usage = crate::stats::health(&store, 2000)
                .unwrap()
                .nodereal_usage
                .unwrap();
            assert_eq!(
                (usage.used_cu, usage.remaining_cu, usage.fetched_at_ms),
                (used, remaining, 1234)
            );
            assert!(
                crate::stats::health(&store, 31 * 86_400_000)
                    .unwrap()
                    .nodereal_usage
                    .is_none()
            );
        }
        assert!(
            store
                .conn
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM pragma_index_list('actual_liquidations')
             WHERE name = 'pending_actual_by_time' AND partial = 1)",
                    [],
                    |row| row.get::<_, bool>(0)
                )
                .unwrap()
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// From bot/, run with --lib time_overview -- --ignored --nocapture.
/// OVERVIEW_DB can point to another snapshot. Use its last sample as a stable clock.
#[test]
#[ignore = "requires a dashboard snapshot"]
fn time_overview() -> Result<()> {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::time::Instant;

    let path = std::env::var_os("OVERVIEW_DB").unwrap_or_else(|| "../state/bot.sqlite".into());
    let now: u64 = Store::open_readonly(&path)?
        .conn
        .query_row("SELECT max(recorded_ms) FROM block_timings", [], |r| {
            r.get::<_, i64>(0)
        })?
        .try_into()?;
    for run in 1..=4 {
        let start = Instant::now();
        let mut store = Store::open_readonly(&path)?;
        let mut began = Instant::now();
        store.conn.trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT | TraceEventCodes::SQLITE_TRACE_PROFILE,
            Some(move |event: TraceEvent<'_>| match event {
                TraceEvent::Stmt(..) => began = Instant::now(),
                TraceEvent::Profile(stmt, _) => {
                    let elapsed = began.elapsed();
                    let sql = stmt.sql().split_whitespace().collect::<Vec<_>>().join(" ");
                    eprintln!("{:9.3} ms {:.95}", elapsed.as_secs_f64() * 1000., sql);
                }
                _ => {}
            }),
        )?;
        let json = serde_json::to_vec(&crate::stats::overview(&store, now)?)?;
        eprintln!(
            "run {run} at {now}: {:?} incl. open and JSON ({} bytes)",
            start.elapsed(),
            json.len()
        );
    }
    Ok(())
}

#[test]
fn near_debts_replace_atomically_and_support_survives_snapshots() -> Result<()> {
    let db = Store::open(":memory:")?;
    let asset = Address::repeat_byte(1);
    let row = NearRow {
        protocol: Protocol::Venus,
        borrower: Address::repeat_byte(2),
        health: 1.02,
        debt_usd: 800.,
        assets: vec![asset],
        debt_assets: vec![asset],
        checked_ms: 10,
    };
    assert_eq!(db.asset_support(Protocol::Venus, asset)?, None);
    db.save_support(Protocol::Venus, asset, false)?;
    db.save_support(Protocol::Aave, asset, true)?;
    db.replace_near(std::slice::from_ref(&row), 10, false)?;
    assert!(db.replace_near(&[row.clone(), row], 20, false).is_err());
    let saved: Vec<u8> = db.connection().query_row(
        "SELECT d.assets FROM near_debts d JOIN near_accounts USING(protocol,borrower)
         JOIN near_snapshot ON updated_ms=10",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(saved, asset.as_slice());
    db.replace_near(&[], 30, false)?;
    let count: i64 = db
        .connection()
        .query_row("SELECT count(*) FROM near_debts", [], |r| r.get(0))?;
    assert_eq!(count, 0);
    assert_eq!(db.asset_support(Protocol::Venus, asset)?, Some(false));
    assert_eq!(db.asset_support(Protocol::Aave, asset)?, Some(true));
    db.connection().execute(
        "INSERT INTO near_accounts VALUES ('Venus',zeroblob(20),1,500,X'',1)",
        [],
    )?;
    Ok(())
}
