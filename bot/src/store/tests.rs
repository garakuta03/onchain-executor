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

#[test]
fn consecutive_eligible_trials_form_one_opportunity() {
    let store = Store::open(":memory:").unwrap();
    let mut trial = TrialRecord {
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
    };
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
        let ro = Store::open_readonly(&path).unwrap();
        assert_eq!(ro.cursor("logs").unwrap(), Some(12));
        assert!(ro.record_rtt("x", 1.0).is_err());
    }
    std::fs::remove_dir_all(dir).unwrap();
}
