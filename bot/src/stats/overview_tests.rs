use super::*;
use crate::{
    send::{SendMode, Skip},
    store::{Class, Protocol},
};

#[test]
fn status_boundaries_and_priority() {
    let db = Store::open(":memory:").unwrap();
    db.connection()
        .execute("INSERT INTO block_timings VALUES (1,0,0,0,10000)", [])
        .unwrap();
    let mut h = health(&db, 40000).unwrap();
    h.send.consecutive_failures = 2;
    assert_eq!(status(&h, Some(0.9), 20, 3).level, "正常");
    assert_eq!(status(&h, Some(0.89999), 20, 3).level, "注意");
    h.send.in_flight = true;
    assert_eq!(status(&h, Some(1.), 20, 3).level, "注意");
    h.send.in_flight = false;
    h.send.stop_file = true;
    assert_eq!(status(&h, Some(1.), 20, 3).level, "異常");
    h.send.stop_file = false;
    h.send.consecutive_failures = 3;
    assert_eq!(status(&h, Some(1.), 20, 3).level, "異常");
    assert_eq!(
        status(&health(&db, 40001).unwrap(), Some(0.89), 20, 3).level,
        "異常"
    );
    db.record_gap(1, 2, None, None, "restart").unwrap();
    assert_eq!(
        status(&health(&db, 40000).unwrap(), Some(1.), 20, 3).level,
        "注意"
    );
}

#[test]
fn every_displayed_code_has_a_japanese_label() {
    for class in [
        Class::InTime,
        Class::Late,
        Class::Missed,
        Class::MidBlock,
        Class::Unprofitable,
        Class::OutOfScope,
        Class::Pending,
    ] {
        assert_ne!(label(class.as_str()), UNKNOWN);
    }
    assert_eq!(label("Unresolved"), "結果不明");
    for skip in [
        Skip::NotArmed,
        Skip::Disabled,
        Skip::RepayCap,
        Skip::GasCap,
        Skip::Simulation,
        Skip::Gross,
        Skip::Gas,
        Skip::DailyLoss,
        Skip::Failures,
        Skip::InFlight,
        Skip::Lag,
        Skip::Cooldown,
        Skip::Stop,
        Skip::Unavailable,
    ] {
        assert_ne!(label(skip.as_str()), UNKNOWN);
    }
    for mode in [
        SendMode::Off,
        SendMode::Shadow,
        SendMode::Fork,
        SendMode::Live,
    ] {
        assert_ne!(label(mode.as_str()), UNKNOWN);
    }
    assert_eq!(label("https://secret.invalid"), UNKNOWN);
}

#[test]
fn overview_is_safe_before_send_tables_exist() {
    let db = Store::open(":memory:").unwrap();
    db.connection()
        .execute_batch("DROP TABLE sends; DROP TABLE send_runtime; DROP TABLE send_reset;")
        .unwrap();
    let data = overview(&db, 90_000_100).unwrap();
    assert_eq!(data.send.mode, UNKNOWN);
    assert_eq!(data.status.level, "注意");
    assert!(data.hours.iter().all(|h| h.ratio.is_none()));
    assert!(!db.connection().table_exists(None, "sends").unwrap());
}

#[test]
fn daily_counts_and_recent_rows_cross_jst_midnight() {
    let db = Store::open(":memory:").unwrap();
    db.connection().execute_batch("
        INSERT INTO opportunities VALUES ('Venus',zeroblob(20),1,1,53999999,2),
                                          ('Aave',zeroblob(20),5,5,54000000,NULL);
        INSERT INTO actual_liquidations
        (protocol,tx_hash,log_index,block,tx_index,block_time_ms,received_ms,borrower,liquidator,debt,collateral,repay,gas_price,class,estimate_net_usd)
        VALUES ('Aave',X'01',1,6,0,54000010,54000010,zeroblob(20),X'01',X'02',X'03','5','1','Late',12.5);
        INSERT INTO sends (mode,created_ms,block,protocol,borrower,debt,collateral,repay,gas_price,status,reason,estimated_gas)
        VALUES ('shadow',1,1,'Aave',X'01',X'02',X'03','1','1','Shadow',NULL,1),
               ('shadow',2,1,'Aave',X'01',X'02',X'03','1','1','Skipped','min_gross',1),
               ('fork',3,1,'Aave',X'01',X'02',X'03','1','1','Skipped','min_gross',1);
    ").unwrap();
    let data = overview(&db, 54_000_100).unwrap();
    assert_eq!(data.opportunities, 1);
    assert_eq!(data.recent[0].borrower, "0x0000…0000");
    assert_eq!(data.recent[0].result, "遅れた");
    assert_eq!(data.liquidations[1].count, 1);
    assert_eq!(data.liquidations[1].profit_usd, Some(12.5));
    assert_eq!(data.send.would_send, 1);
    assert_eq!(data.send.recent.len(), 2);
    assert_eq!(data.send.recent[0].reason, Some("粗利益が少ない"));
    assert_eq!(
        serde_json::to_value(&data.send.month).unwrap()["shadow_would_send"],
        1
    );
    assert_eq!(data.send.skips["粗利益が少ない"], 1);
}

#[test]
fn latency_counts_a_height_once_if_any_sample_is_fast() {
    let db = Store::open(":memory:").unwrap();
    db.connection()
        .execute_batch(
            "INSERT INTO block_timings VALUES
             (10,0,0,0,0), (11,400,50,0,1), (13,451,0,0,2),
             (11,450,0,0,3), (13,0,0,0,4), (14,0,0,0,5);",
        )
        .unwrap();
    let result = window(&db, 0, 4).unwrap();
    assert_eq!(result.blocks, 3);
    assert_eq!(result.ratio, Some(2.0 / 3.0));
}

#[test]
fn send_history_limits_after_filtering_and_abbreviates_hashes() -> Result<()> {
    let store = Store::open(":memory:")?;
    for n in 1..=115 {
        let mode = if n > 12 { "fork" } else { "live" };
        store.connection().execute(
            "INSERT INTO sends(mode,created_ms,block,protocol,borrower,debt,collateral,repay,gas_price,status,estimated_gas,tx_hash)
             VALUES(?,?,1,'<script>',zeroblob(20),X'01',X'02','1','1','Success',1,zeroblob(32))",
            params![mode,n],
        )?;
    }
    let data = overview(&store, 54_000_100)?;
    assert_eq!(data.send.recent.len(), 10);
    assert_eq!(data.send.recent[0].created_ms, 12);
    assert_eq!(data.send.recent[9].created_ms, 3);
    assert_eq!(data.send.recent[0].protocol, UNKNOWN);
    assert_eq!(
        data.send.recent[0].tx_hash.as_deref(),
        Some("0x000000…0000")
    );
    assert_eq!(serde_json::to_value(data.send.month)?["success"], 12);
    Ok(())
}

#[test]
fn near_accounts_reach_the_browser_without_full_addresses() {
    let db = Store::open(":memory:").unwrap();
    let rows: Vec<_> = (1..=25)
        .map(|n| crate::store::NearRow {
            protocol: Protocol::Venus,
            borrower: alloy::primitives::Address::repeat_byte(n),
            health: 1.0 + f64::from(n) / 1000.0,
            debt_usd: 900.0,
            assets: Vec::new(),
            debt_assets: Vec::new(),
            checked_ms: 1,
        })
        .collect();
    db.replace_near(&rows, 90_000_000, false).unwrap();
    let data = serde_json::to_value(overview(&db, 90_000_100).unwrap()).unwrap();
    assert_eq!(data["near"]["total"], 25);
    assert_eq!(data["near"]["accounts"].as_array().unwrap().len(), 20);
    assert_eq!(data["near"]["accounts"][0]["borrower"], "0x0101…0101");
    assert_eq!(data["outlook"]["protocols"][0]["protocol"], "Venus");
    assert!(!data.to_string().contains(&"01".repeat(20)));
}

#[test]
fn today_counts_only_live_sends_since_jst_midnight() -> Result<()> {
    let db = Store::open(":memory:")?;
    for (mode, at, status) in [
        ("live", 53_999_999, "Success"),
        ("live", 54_000_000, "Success"),
        ("live", 54_000_001, "Reverted"),
        ("live", 54_000_002, "Pending"),
        ("live", 54_000_003, "Skipped"),
        ("live", 54_000_004, "Shadow"),
        ("shadow", 54_000_005, "Shadow"),
        ("fork", 54_000_006, "Success"),
    ] {
        db.connection().execute(
            "INSERT INTO sends(mode,created_ms,block,protocol,borrower,debt,collateral,repay,
                               gas_price,status,estimated_gas,failed_gas_usd)
             VALUES(?,?,1,'Aave',zeroblob(20),X'01',X'02','1','1',?,1,?)",
            params![mode, at, status, (status == "Reverted").then_some(0.5)],
        )?;
    }
    let s = overview(&db, 54_000_100)?.send;
    assert_eq!((s.today_sent, s.today_success, s.today_reverted), (3, 1, 1));
    Ok(())
}

#[test]
fn judge_gap_warning_is_strictly_above_five_percent() {
    let db = Store::open(":memory:").unwrap();
    for block in 1..=20 {
        db.connection()
            .execute("INSERT INTO block_timings VALUES (?1,0,0,0,10000)", [block])
            .unwrap();
    }
    let warns = || {
        overview(&db, 11000)
            .unwrap()
            .status
            .reasons
            .iter()
            .any(|reason| reason == "直近1時間に記録の欠落があります")
    };
    db.record_gap(9000, 9500, Some(1), Some(1), "judge_degraded")
        .unwrap();
    assert!(!warns());
    db.record_gap(9500, 9900, Some(2), Some(2), "judge_degraded")
        .unwrap();
    assert!(warns());
    db.connection().execute("DELETE FROM gaps", []).unwrap();
    db.record_gap(9000, 9500, 1, 1, "sweep_degraded").unwrap();
    assert!(warns());
}

#[test]
fn class_rows_explain_the_result() {
    let db = Store::open(":memory:").unwrap();
    let data = serde_json::to_value(overview(&db, 10000).unwrap()).unwrap();
    assert_eq!(label("MidBlock"), "同じブロックで決着");
    for row in data["liquidations"].as_array().unwrap() {
        assert!(!row["explanation"].as_str().unwrap().is_empty());
    }
}

#[test]
fn failure_limit_follows_the_running_config() {
    let db = Store::open(":memory:").unwrap();
    assert_eq!(limits(&db).unwrap().0, Limits::default().max_failures);
    db.connection()
        .execute_batch(
            "INSERT INTO runs (started_ms, git_sha, send_mode, config_json)
             VALUES (1, 'a', 'live', '{\"limits\":{\"max_failures\":20,\"daily_loss_usd\":7.5}}')",
        )
        .unwrap();
    assert_eq!(limits(&db).unwrap(), (20, 7.5));
}
