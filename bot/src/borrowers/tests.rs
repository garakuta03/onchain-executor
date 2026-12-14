use super::*;
use alloy::{primitives::address, sol_types::SolEvent};
use axum::{Json, Router, routing::post};
use std::sync::{Arc, Mutex};

const ON_BEHALF: Address = address!("0000000000000000000000000000000000000001");
const USER: Address = address!("0000000000000000000000000000000000000002");

fn borrow_log() -> Log {
    let event = abi::AavePool::Borrow {
        reserve: Address::ZERO,
        user: USER,
        onBehalfOf: ON_BEHALF,
        amount: U256::from(1),
        interestRateMode: 2,
        borrowRate: U256::ZERO,
        referralCode: 0,
    };
    Log {
        inner: alloy::primitives::Log {
            address: abi::AAVE_POOL,
            data: event.encode_log_data(),
        },
        ..Default::default()
    }
}

#[test]
fn ranges_cover_everything_without_overlap() {
    assert_eq!(
        ranges(0, 120_000, 50_000),
        vec![(0, 49_999), (50_000, 99_999), (100_000, 120_000)]
    );
    assert_eq!(ranges(u64::MAX, u64::MAX, 50_000), [(u64::MAX, u64::MAX)]);
    assert!(ranges(10, 9, 50_000).is_empty());
}

#[test]
fn aave_borrow_takes_on_behalf_of() {
    assert_eq!(
        decode_borrow(Protocol::Aave, &borrow_log()),
        Some(ON_BEHALF)
    );
}

async fn fake_rpc(
    name: &str,
    respond: impl Fn(Value) -> Value + Clone + Send + Sync + 'static,
) -> (Rpc, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().route(
        "/",
        post(move |Json(request): Json<Value>| async move { Json(respond(request)) }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let dir = std::env::temp_dir().join(format!("bot-backfill-{name}-{}", std::process::id()));
    (
        Rpc::archive(url, crate::log::Logger::new(&dir, vec![])),
        task,
    )
}

fn logs_request(request: &Value, result: impl FnOnce(u64, u64) -> Value) -> Value {
    let response = match request["method"].as_str().unwrap() {
        "eth_blockNumber" => json!({"result":"0x186a1"}),
        "eth_getCode" => {
            let block = quantity(&request["params"][1]).unwrap();
            json!({"result": if block >= 1 { "0x60" } else { "0x" }})
        }
        "eth_getLogs" => {
            let filter = &request["params"][0];
            let from = quantity(&filter["fromBlock"]).unwrap();
            let to = quantity(&filter["toBlock"]).unwrap();
            assert!(to - from < 50_000);
            result(from, to)
        }
        method => panic!("unexpected method {method}"),
    };
    let mut response = response;
    response["id"] = request["id"].clone();
    response["jsonrpc"] = json!("2.0");
    response
}

#[tokio::test]
async fn backfill_resumes_after_interruption() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = calls.clone();
    let (rpc, server) = fake_rpc("resume", move |request| {
        logs_request(&request, |from, to| {
            let mut calls = observed.lock().unwrap();
            calls.push((from, to));
            if from == 50_001 && calls.iter().filter(|(start, _)| *start == from).count() == 1 {
                return json!({"error":{"code":-32000,"message":"interrupted"}});
            }
            let mut log = borrow_log();
            log.block_number = Some(from);
            json!({"result":[log]})
        })
    })
    .await;
    let path =
        std::env::temp_dir().join(format!("bot-backfill-resume-{}.sqlite", std::process::id()));
    let store = Store::open(&path).unwrap();
    assert!(backfill(&rpc, &store, Protocol::Aave).await.is_err());
    assert_eq!(store.cursor("borrowers:aave").unwrap(), Some(50_000));
    assert_eq!(store.borrowers(Protocol::Aave).unwrap(), [ON_BEHALF]);
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(backfill(&rpc, &store, Protocol::Aave).await.unwrap(), 1);
    assert_eq!(store.borrowers(Protocol::Aave).unwrap(), [ON_BEHALF]);
    assert_eq!(store.cursor("borrowers:aave").unwrap(), Some(100_001));
    assert_eq!(
        *calls.lock().unwrap(),
        [
            (1, 50_000),
            (50_001, 100_000),
            (50_001, 100_000),
            (100_001, 100_001)
        ]
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
    server.abort();
}

#[tokio::test]
async fn backfill_stops_when_canary_is_empty() {
    let (rpc, server) = fake_rpc("empty", |request| {
        logs_request(&request, |_, _| json!({"result":[]}))
    })
    .await;
    let store = Store::open(":memory:").unwrap();
    let error = backfill(&rpc, &store, Protocol::Aave).await.unwrap_err();
    assert!(error.to_string().contains("canary"));
    assert_eq!(store.cursor("borrowers:aave").unwrap(), None);
    assert!(store.borrowers(Protocol::Aave).unwrap().is_empty());
    server.abort();
}

#[test]
fn stale_checkpoint_keeps_cursor_and_deduplicates_by_protocol() {
    let store = Store::open(":memory:").unwrap();
    let cursor = cursor_name(Protocol::Aave);
    store
        .save_borrowers(Protocol::Aave, &[ON_BEHALF, ON_BEHALF], cursor, 50_000)
        .unwrap();
    store
        .save_borrowers(Protocol::Aave, &[ON_BEHALF, USER], cursor, 25_000)
        .unwrap();
    store
        .save_borrowers(
            Protocol::Venus,
            &[ON_BEHALF],
            cursor_name(Protocol::Venus),
            10,
        )
        .unwrap();
    assert_eq!(store.cursor(cursor).unwrap(), Some(50_000));
    assert_eq!(store.borrowers(Protocol::Aave).unwrap(), [ON_BEHALF, USER]);
    assert_eq!(store.borrower_count(Protocol::Aave).unwrap(), 2);
    assert_eq!(store.borrowers(Protocol::Venus).unwrap(), [ON_BEHALF]);
}
