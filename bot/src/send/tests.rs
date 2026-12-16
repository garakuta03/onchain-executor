use super::*;
use crate::notify::{Kind, Notifier};
pub(super) fn candidate() -> Candidate {
    Candidate {
        protocol: Protocol::Venus,
        borrower: Address::ZERO,
        state_block: 10,
        debt: Address::ZERO,
        collateral: Address::ZERO,
        repay: U256::ONE,
        path: Bytes::new(),
        profit: U256::from(101),
        gross_usd: 25.,
        gas_usd: 2.5,
        gas_used: 100000,
        gas_price: 101,
    }
}
#[test]
fn boundaries() {
    let l = Limits::default();
    let x = Context {
        head_block: 11,
        now_ms: 70000,
        last_send_ms: Some(10000),
        failed_gas_usd: 2.,
        consecutive_failures: 2,
        ..Default::default()
    };
    let c = candidate();
    assert_eq!(gate(&l, &c, &x), Ok(()));
    for (c, skip) in [
        (
            Candidate {
                gross_usd: 0.99,
                ..candidate()
            },
            Skip::Gross,
        ),
        (
            Candidate {
                gas_usd: 12.51,
                ..candidate()
            },
            Skip::Gas,
        ),
        (
            Candidate {
                gas_usd: f64::NAN,
                ..candidate()
            },
            Skip::Unavailable,
        ),
        (
            Candidate {
                gross_usd: f64::INFINITY,
                ..candidate()
            },
            Skip::Unavailable,
        ),
        (
            Candidate {
                gas_price: 0,
                ..candidate()
            },
            Skip::Unavailable,
        ),
        (
            Candidate {
                gas_used: 0,
                ..candidate()
            },
            Skip::Unavailable,
        ),
    ] {
        assert_eq!(gate(&l, &c, &x), Err(skip));
    }
    for (ctx, skip) in [
        (
            Context {
                failed_gas_usd: 2.01,
                ..x
            },
            Skip::DailyLoss,
        ),
        (
            Context {
                consecutive_failures: 3,
                ..x
            },
            Skip::Failures,
        ),
        (
            Context {
                in_flight: true,
                ..x
            },
            Skip::InFlight,
        ),
        (
            Context {
                head_block: 12,
                ..x
            },
            Skip::Lag,
        ),
        (
            Context {
                last_send_ms: Some(10001),
                ..x
            },
            Skip::Cooldown,
        ),
        (
            Context {
                stop_file: true,
                ..x
            },
            Skip::Stop,
        ),
    ] {
        assert_eq!(gate(&l, &c, &ctx), Err(skip));
    }
}
#[test]
fn persistence() -> Result<()> {
    let path = std::env::temp_dir().join(format!("sends-{}.sqlite", crate::stats::now_ms()));
    let store = Store::open(&path)?;
    let db = store.connection();
    for status in ["Reverted", "Success", "Reverted"] {
        let id = record(db, &candidate(), 100, SendMode::Fork, None)?;
        db.execute(
            "UPDATE sends SET status=?1,failed_gas_usd=1 WHERE id=?2",
            params![status, id],
        )?;
    }
    drop(store);
    let store = Store::open(&path)?;
    let db = store.connection();
    assert_eq!(
        context(db, 100, Address::ZERO, Address::ZERO)?.consecutive_failures,
        1
    );
    reset(db)?;
    let x = context(db, 100, Address::ZERO, Address::ZERO)?;
    assert_eq!((x.consecutive_failures, x.failed_gas_usd), (0, 2.));
    assert_eq!(
        context(db, 86400000, Address::ZERO, Address::ZERO)?.failed_gas_usd,
        0.
    );
    for t in [100, 60099, 60100] {
        record(db, &candidate(), t, SendMode::Shadow, Some(Skip::Stop))?;
    }
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sends WHERE status='Skipped'",
            [],
            |r| r.get::<_, i64>(0)
        )?,
        2
    );
    Ok(())
}

use alloy::{
    primitives::{B256, keccak256},
    signers::local::PrivateKeySigner,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

pub(super) fn actions(dir: &std::path::Path) -> Result<Vec<Value>> {
    let mut entries = Vec::new();
    for file in std::fs::read_dir(dir.join("logs"))? {
        let path = file?.path();
        if path.extension().is_some_and(|ext| ext == "jsonl") {
            for line in std::fs::read_to_string(path)?.lines() {
                let v: Value = serde_json::from_str(line)?;
                if v["actor"] == "send" {
                    entries.push(v);
                }
            }
        }
    }
    Ok(entries)
}

#[tokio::test]
async fn fork_lifecycle() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("fork-send-{}", crate::stats::now_ms()));
    let db = dir.join("db");
    let stop = dir.join("STOP");
    let state = Arc::new(Mutex::new(
        json!({"web3_clientVersion":"geth","eth_chainId":"0x38","eth_getBalance":"0xde0b6b3a7640000","eth_getTransactionCount":"0x0"}),
    ));
    let server = state.clone();
    let reply = move |req: Value| {
        let method = req["method"].as_str().unwrap();
        let s = server.lock().unwrap();
        let result = if method == "eth_sendRawTransaction" {
            if s["fail"] == true {
                return json!({"error":"secret-url"});
            }
            json!(keccak256(
                req["params"][0].as_str().unwrap().parse::<Bytes>().unwrap()
            ))
        } else {
            s[method].clone()
        };
        json!({"jsonrpc":"2.0","id":req["id"],"result":result})
    };
    let key = PrivateKeySigner::random();
    let limits = Limits {
        receipt_timeout_ms: 10,
        cooldown_ms: 0,
        ..Default::default()
    };
    let err = Sender::fork(
        "http://192.0.2.1/secret-url",
        key.clone(),
        Address::ZERO,
        Address::ZERO,
        &db,
        &stop,
        limits,
    )
    .await
    .err()
    .unwrap();
    assert!(!format!("{err:#}").contains("secret-url"));
    let open = || Sender::fake(reply.clone(), key.clone(), &db, &stop, limits);
    assert!(open().await.is_err());
    state.lock().unwrap()["web3_clientVersion"] = json!("anvil/v1");
    let (notifier, mut alerts) = Notifier::capture();
    let sender = open().await?.with_notifier(notifier);
    let store = Store::open(&db)?;
    let status = || {
        store.connection().query_row(
            "SELECT status FROM sends WHERE nonce IS NOT NULL ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get::<_, String>(0),
        )
    };
    state.lock().unwrap()["fail"] = json!(true);
    let err = sender.submit(candidate(), 10).await.unwrap_err();
    assert!(!format!("{err:?}").contains("secret-url"));
    assert_eq!(status()?, "Pending");
    assert_eq!(sender.settle(1).await?, Status::Unknown);
    assert_eq!(alerts.try_recv()?.0, Kind::Unknown);
    assert_eq!(alerts.try_recv()?.0, Kind::Unknown);
    assert_eq!(
        sender.submit(candidate(), 10).await?,
        Submitted::Skipped(Skip::InFlight)
    );
    sender.recover().await?;
    assert_eq!(status()?, "Unknown");
    release(store.connection(), 1)?;
    state.lock().unwrap()["fail"] = json!(false);
    let Submitted::Sent { id, .. } = sender
        .submit(
            Candidate {
                gas_usd: 1.,
                ..candidate()
            },
            10,
        )
        .await?
    else {
        panic!()
    };
    assert_eq!(
        store
            .connection()
            .query_row("SELECT gas_price FROM sends WHERE id=?", [id], |r| r
                .get::<_, String>(0))?,
        "112"
    );
    state.lock().unwrap()["eth_getTransactionReceipt"] = json!({"status":"0x0","gasUsed":"0xc350"});
    let (kind, text) = alerts.try_recv()?;
    assert_eq!(kind, Kind::Sent);
    assert!(text.contains("0x0000…0000"));
    assert!(!text.contains(&Address::ZERO.to_string()));
    drop(sender);
    let (notifier, mut alerts) = Notifier::capture();
    let sender = open().await?.with_notifier(notifier);
    assert_eq!(status()?, "Reverted");
    let history = context(
        store.connection(),
        crate::stats::now_ms(),
        Address::ZERO,
        Address::ZERO,
    )?;
    assert_eq!(history.consecutive_failures, 1);
    assert!((history.failed_gas_usd - 0.5 * 112.0 / 101.0).abs() < 1e-10);
    let mut c = candidate();
    c.gas_usd = 1.;
    state.lock().unwrap()["eth_getTransactionCount"] = json!("0x1");
    sender.submit(c.clone(), 10).await?;
    state.lock().unwrap()["eth_getTransactionReceipt"] = Value::Null;
    state.lock().unwrap()["eth_getTransactionCount"] = json!("0x2");
    sender.recover().await?;
    assert_eq!(status()?, "Released");
    sender.submit(c, 10).await?;
    use alloy::sol_types::{SolEvent, SolValue};
    let data = (
        Address::ZERO,
        Address::ZERO,
        U256::ONE,
        U256::ONE,
        U256::ONE,
        U256::from(42),
    )
        .abi_encode();
    state.lock().unwrap()["eth_getTransactionReceipt"] = json!({
        "status":"0x1","gasUsed":"0x1234",
        "logs":[{
            "address":Address::ZERO,
            "topics":[sender::LiquidationExecuted::SIGNATURE_HASH,B256::ZERO],
            "data":Bytes::from(data)
        }]
    });
    sender.recover().await?;
    assert_eq!(status()?, "Success");
    for kind in [Kind::Sent, Kind::Sent, Kind::Success] {
        assert_eq!(alerts.try_recv()?.0, kind);
    }
    assert_eq!(
        store.connection().query_row(
            "SELECT profit FROM sends WHERE status='Success'",
            [],
            |r| r.get::<_, String>(0)
        )?,
        "42"
    );
    state.lock().unwrap()["eth_getTransactionCount"] = json!("0x3");
    state.lock().unwrap()["eth_getTransactionReceipt"] = json!({"status":"0x0","gasUsed":"0xc350"});
    let Submitted::Sent { id, .. } = sender.submit(candidate(), 10).await? else {
        panic!("expected a send");
    };
    sender.recover().await?;
    assert_eq!(alerts.try_recv()?.0, Kind::Sent);
    let (kind, text) = alerts.try_recv()?;
    assert_eq!(kind, Kind::Failed);
    assert!(text.contains(&format!("Send {id} ")));
    let logs = actions(&dir)?;
    assert!(logs.iter().any(|v| v["action"] == "balance_above_200_usd"));
    let events: Vec<_> = logs
        .iter()
        .filter_map(|v| v["input"]["status"].as_str())
        .collect();
    assert_eq!(
        events,
        [
            "Pending", "Unknown", "Skipped", "Released", "Pending", "Reverted", "Pending",
            "Released", "Pending", "Success", "Pending", "Reverted"
        ]
    );
    let last = &logs.last().unwrap()["input"];
    assert_eq!(last["gas_used"], 50000);
    assert_eq!(last["id"], id);
    assert_eq!(last["borrower"], "0x0000…0000");
    assert_eq!(last["tx_hash"].as_str().unwrap().len(), 66);
    assert!(last["failed_gas_usd"].is_number());
    for file in std::fs::read_dir(&dir)?.chain(std::fs::read_dir(dir.join("logs"))?) {
        let path = file?.path();
        if !path.is_file() {
            continue;
        }
        let bytes = std::fs::read(path)?;
        for secret in ["secret-url".to_owned(), format!("{:x}", key.to_bytes())] {
            assert!(!bytes.windows(secret.len()).any(|w| w == secret.as_bytes()))
        }
    }
    Ok(())
}
#[test]
fn min_profit_rounds_up() {
    assert_eq!(sender::minimum(&candidate()).unwrap(), U256::from(13));
}

#[tokio::test]
async fn stop_and_unreadable_history_fail_closed() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("closed-{}", crate::stats::now_ms()));
    let db = dir.join("bot.sqlite");
    let stop = dir.join("STOP");
    let (notifier, mut alerts) = Notifier::capture();
    let sender = Sender::shadow(&db, &stop, Limits::default())?.with_notifier(notifier);
    let store = Store::open(&db)?;
    std::fs::write(&stop, [])?;
    for _ in 0..2 {
        assert_eq!(
            sender.submit(candidate(), 10).await?,
            Submitted::Skipped(Skip::Stop)
        );
    }
    assert!(
        crate::stats::health(&store, crate::stats::now_ms())?
            .send
            .stop_file
    );
    let report = crate::stats::recent_sends(&store, 20)?;
    assert_eq!(report["skip_counts"]["stop_file"], 1);
    let logs = actions(&dir)?;
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["input"]["reason"], "stop_file");
    assert_eq!(logs[0]["input"]["status"], "Skipped");
    assert_eq!(report["sends"][0]["mode"], "shadow");
    assert_eq!(alerts.try_recv()?.0, Kind::Stop);
    std::fs::remove_file(&stop)?;
    for (limits, reason, kind) in [
        (
            Limits {
                daily_loss_usd: 2.,
                ..Limits::default()
            },
            Skip::DailyLoss,
            Kind::DailyLoss,
        ),
        (
            Limits {
                max_failures: 0,
                ..Limits::default()
            },
            Skip::Failures,
            Kind::Failures,
        ),
    ] {
        let (notifier, mut alerts) = Notifier::capture();
        let sender = Sender::shadow(&db, &stop, limits)?.with_notifier(notifier);
        assert_eq!(
            sender.submit(candidate(), 10).await?,
            Submitted::Skipped(reason)
        );
        assert_eq!(alerts.try_recv()?.0, kind);
    }
    store.connection().execute("DROP TABLE send_reset", [])?;
    assert_eq!(
        sender.submit(candidate(), 10).await?,
        Submitted::Skipped(Skip::Unavailable)
    );
    let report = crate::stats::recent_sends(&store, 1)?;
    assert_eq!(report["skip_counts"], json!({"unavailable":1}));
    Ok(())
}

#[test]
fn small_send_covers_the_full_gas_limit_even_with_relaxed_settings() {
    let mut c = candidate();
    c.gross_usd = 1.;
    c.gas_usd = 0.5;
    c.profit = U256::from(3);
    let x = Context {
        head_block: 10,
        ..Default::default()
    };
    assert_eq!(gate(&Limits::default(), &c, &x), Ok(()));
    assert_eq!(sender::minimum(&c).unwrap(), U256::from(2));
    c.gas_usd = 0.85;
    let limits = Limits {
        max_gas_ratio: 2.,
        ..Default::default()
    };
    assert_eq!(gate(&limits, &c, &x), Err(Skip::Gas));
}

#[test]
fn minimum_accounts_for_the_last_fractional_gas_unit() {
    let mut c = candidate();
    c.gas_used = 6;
    c.profit = U256::from(100);
    c.gross_usd = 1.;
    c.gas_usd = 0.5;
    assert_eq!(sender::minimum(&c).unwrap(), U256::from(67));
}

#[tokio::test]
async fn vai_is_recorded_but_never_sent_and_does_not_delay_other_sends() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("vai-shadow-{}", crate::stats::now_ms()));
    let db = dir.join("db");
    let reply = |req: Value| {
        let result = match req["method"].as_str().unwrap() {
            "web3_clientVersion" => json!("anvil/v1"),
            "eth_chainId" => json!("0x38"),
            method => panic!("VAI must not reach the chain: {method}"),
        };
        json!({"jsonrpc":"2.0","id":req["id"],"result":result})
    };
    let sender = Sender::fake(
        reply,
        PrivateKeySigner::random(),
        &db,
        &dir.join("STOP"),
        Limits::default(),
    )
    .await?;
    let vai = Candidate {
        debt: crate::trial::VAI,
        ..candidate()
    };
    assert_eq!(sender.submit(vai.clone(), 10).await?, Submitted::Shadow);
    assert_eq!(
        sender.submit(vai, 10).await?,
        Submitted::Skipped(Skip::Cooldown)
    );
    let store = Store::open(&db)?;
    let count =
        |sql: &str| -> Result<i64> { Ok(store.connection().query_row(sql, [], |r| r.get(0))?) };
    assert_eq!(
        count(
            "SELECT count(*) FROM sends WHERE mode='shadow' AND status='Shadow' AND nonce IS NULL"
        )?,
        1
    );
    let context = |debt| {
        records::context(
            store.connection(),
            crate::stats::now_ms(),
            Address::ZERO,
            debt,
        )
    };
    assert_eq!(context(Address::ZERO)?.last_send_ms, None);
    assert!(context(crate::trial::VAI)?.last_send_ms.is_some());
    Ok(())
}
