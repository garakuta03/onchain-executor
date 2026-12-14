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
    assert_eq!(closed, vec![Some(11), Some(12), Some(12)]);

    trial.state_block = 14;
    store.open_or_extend_opportunity(&trial).unwrap();
    assert_eq!(store.opportunity_count().unwrap(), 4);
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
