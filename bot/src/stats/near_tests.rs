use super::*;
use crate::store::{NearRow, Protocol};
use alloy::primitives::Address;

fn row(n: u8, health: f64) -> NearRow {
    NearRow {
        protocol: Protocol::Venus,
        borrower: Address::with_last_byte(n),
        health,
        debt_usd: 1000.0,
        assets: vec![Address::with_last_byte(100)],
        checked_ms: 5,
    }
}

#[test]
fn near_list_is_sorted_limited_and_has_drop_and_safe_symbols() {
    let db = Store::open(":memory:").unwrap();
    db.save_symbol(
        Protocol::Venus,
        Address::with_last_byte(100),
        "<img src=x>v-USDT_1.+",
    )
    .unwrap();
    db.replace_near(&[row(1, 1.09), row(2, 0.9), row(3, 1.25)], 1000, false)
        .unwrap();
    let list = near(&db, 1000, 2).unwrap();
    assert!(list.available && !list.stale && !list.warming);
    assert_eq!(list.total, 3);
    assert_eq!(list.accounts.len(), 2);
    assert_eq!(list.accounts[0].health, 1.09);
    assert_eq!(list.accounts[0].assets, ["imgsrcxv-USDT_1.+"]);
    let all = near(&db, 1000, 20).unwrap();
    assert!((all.accounts[1].drop_percent - 20.0).abs() < 1e-9);
    assert_eq!(
        (all.accounts[2].health, all.accounts[2].drop_percent),
        (0.9, 0.0)
    );
}

#[test]
fn near_list_goes_stale_after_30_seconds_and_replaces_old_rows() {
    let db = Store::open(":memory:").unwrap();
    db.replace_near(&[row(1, 1.01)], 1000, true).unwrap();
    assert!(!near(&db, 31_000, 20).unwrap().stale);
    assert!(near(&db, 31_001, 20).unwrap().stale);
    assert!(near(&db, 1000, 20).unwrap().warming);
    db.replace_near(&[], 2000, false).unwrap();
    assert_eq!(near(&db, 2000, 20).unwrap().total, 0);
}

#[test]
fn near_list_is_unavailable_without_tables_or_snapshot() {
    let db = Store::open(":memory:").unwrap();
    assert!(!near(&db, 1000, 20).unwrap().available);
    db.connection()
        .execute_batch(
            "DROP TABLE near_accounts; DROP TABLE near_snapshot; DROP TABLE asset_symbols;",
        )
        .unwrap();
    assert!(!near(&db, 1000, 20).unwrap().available);
}

#[test]
fn outlook_averages_distinct_counts_over_observed_days() {
    let db = Store::open(":memory:").unwrap();
    let day = 86_400_000_i64;
    let c = db.connection();
    c.execute(
        "INSERT INTO block_timings VALUES (1,0,0,0,?1), (2,0,0,0,?2)",
        [day, 5 * day],
    )
    .unwrap();
    // Four days of records, two of them down.
    db.record_gap(2 * day as u64, 4 * day as u64, None, None, "downtime")
        .unwrap();
    db.record_gap(4 * day as u64, 5 * day as u64, None, None, "warmup")
        .unwrap();
    for (borrower, at) in [(1, day + 1), (1, day + 2), (2, day + 3), (3, 0)] {
        c.execute(
            "INSERT INTO opportunities VALUES ('Venus',?1,1,1,?2,1)",
            rusqlite::params![[borrower as u8; 20], at],
        )
        .unwrap();
    }
    for (log, class, at) in [
        (0, "MidBlock", day + 1),
        (1, "OutOfScope", day + 1),
        (2, "Pending", day + 1),
        (3, "Missed", 3 * day),
    ] {
        c.execute(
            "INSERT INTO actual_liquidations (protocol,tx_hash,log_index,block,tx_index,block_time_ms,
             received_ms,borrower,liquidator,debt,collateral,repay,gas_price,class)
             VALUES ('Venus',x'01',?1,1,0,?2,0,x'02',x'03',x'04',x'05','1','1',?3)",
            rusqlite::params![log, at, class],
        )
        .unwrap();
    }
    for (borrower, net) in [(1, 2.0), (1, 3.0), (2, -1.0)] {
        c.execute(
            "INSERT INTO trials (protocol,borrower,state_block,head_received_ms,started_ms,finished_ms,
             debt,collateral,repay,gas_used,gas_estimated,gas_price,net_usd)
             VALUES ('Venus',?1,1,0,0,?2,x'04',x'05','1',0,0,'1',?3)",
            rusqlite::params![[borrower as u8; 20], day + 1, net],
        )
        .unwrap();
    }
    let out = outlook(&db, 5 * day as u64).unwrap();
    assert!((out.observed_days - 2.0).abs() < 0.001);
    let venus = &out.protocols[0];
    assert_eq!((venus.protocol, venus.eligible.count), ("Venus", 2));
    assert_eq!(venus.eligible.per_day, Some(1.0));
    // The Missed one fell inside downtime.
    assert_eq!(venus.liquidated.count, 1);
    assert_eq!(venus.profitable.count, 1);
    assert_eq!(out.protocols[1].protocol, "Aave");
    assert_eq!(out.protocols[1].eligible.count, 0);
}

#[test]
fn outlook_has_no_average_under_one_hour() {
    let db = Store::open(":memory:").unwrap();
    assert_eq!(
        outlook(&db, 1000).unwrap().protocols[0].eligible.per_day,
        None
    );
    // Blocks every 20 seconds, so none of the hour counts as downtime.
    for at in (1000..=3_601_000).step_by(20_000) {
        db.connection()
            .execute("INSERT INTO block_timings VALUES (1,0,0,0,?1)", [at])
            .unwrap();
    }
    assert_eq!(
        outlook(&db, 3_600_999).unwrap().protocols[0]
            .eligible
            .per_day,
        None
    );
    assert_eq!(
        outlook(&db, 3_601_000).unwrap().protocols[0]
            .eligible
            .per_day,
        Some(0.0)
    );
}

#[test]
fn accounts_still_approaching_come_before_those_already_under_one() {
    let db = Store::open(":memory:").unwrap();
    db.replace_near(
        &[row(1, 0.8), row(2, 1.05), row(3, 1.0), row(4, 0.99)],
        1000,
        false,
    )
    .unwrap();
    let order: Vec<_> = near(&db, 1000, 20)
        .unwrap()
        .accounts
        .iter()
        .map(|a| a.health)
        .collect();
    assert_eq!(order, [1.0, 1.05, 0.8, 0.99]);
}

#[test]
fn accounts_already_eligible_during_warmup_are_not_newly_eligible() {
    let db = Store::open(":memory:").unwrap();
    db.connection()
        .execute(
            "INSERT INTO block_timings VALUES (1,0,0,0,1000), (2,0,0,0,9000)",
            [],
        )
        .unwrap();
    db.record_gap(1000, 2000, None, None, "warmup").unwrap();
    db.record_gap(5000, 6000, None, None, "warmup").unwrap();
    // 1 was found during the first warmup and reopened later; 2 became eligible while watching.
    for (borrower, at, closed) in [
        (1_u8, 1500, Some(1)),
        (1, 5500, Some(1)),
        (1, 7000, None),
        (2, 8000, None),
    ] {
        db.connection()
            .execute(
                "INSERT INTO opportunities VALUES ('Venus',?1,1,1,?2,?3)",
                rusqlite::params![[borrower; 20], at, closed],
            )
            .unwrap();
    }
    assert_eq!(outlook(&db, 9000).unwrap().protocols[0].eligible.count, 1);
}

#[test]
fn profitable_trials_are_read_through_the_time_index() {
    let db = Store::open(":memory:").unwrap();
    let plan = query(
        &db,
        &format!("EXPLAIN QUERY PLAN {PROFITABLE}"),
        params!["Venus", 0, 1],
        |r| r.get::<_, String>(3),
    )
    .unwrap()
    .join(" ");
    assert!(
        plan.contains("profitable_trials") && plan.contains("finished_ms>"),
        "{plan}"
    );
}
