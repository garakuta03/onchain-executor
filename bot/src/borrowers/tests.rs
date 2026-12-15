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
    assert_eq!(store.cursor("borrowers:aave").unwrap(), Some(99_981));
    assert_eq!(
        *calls.lock().unwrap(),
        [(1, 50_000), (50_001, 99_981), (50_001, 99_981)]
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

#[tokio::test]
async fn splits_result_caps_and_repeated_transport_but_stops_on_rate() {
    let dir = std::env::temp_dir().join(format!("bot-split-{}", std::process::id()));
    let rpc = Rpc::public(vec![], crate::log::Logger::new(&dir, vec![]));
    let scan = Scan::new(&rpc, Protocol::Aave, 20).await.unwrap();
    for (kind, attempt_count) in [
        (RpcError::Range, 1),
        (RpcError::Transport, 4),
        (RpcError::Rate, 4),
    ] {
        let mut calls = Vec::new();
        let result = scan
            .borrow_logs_with(1, 20, async |from, to| {
                calls.push((from, to));
                if (from, to) == (1, 20) {
                    return Err(match kind {
                        RpcError::Range => RpcError::Range,
                        RpcError::Transport => RpcError::Transport,
                        _ => RpcError::Rate,
                    });
                }
                let mut log = borrow_log();
                log.block_number = Some(from);
                Ok(json!([log]))
            })
            .await;
        let mut expected = vec![(1, 20); attempt_count];
        if kind == RpcError::Rate {
            assert_eq!(
                result.unwrap_err().downcast::<RpcError>().unwrap(),
                RpcError::Rate
            );
        } else {
            expected.extend([(1, 10), (11, 20)]);
            let chunk = result.unwrap();
            assert_eq!(chunk.borrowers, [ON_BEHALF, ON_BEHALF]);
            assert_eq!(chunk.split_size, Some(10));
        }
        assert_eq!(calls, expected);
    }
}

#[tokio::test]
async fn empty_split_chunks_are_counted_and_logged() {
    let dir = std::env::temp_dir().join(format!("bot-empty-split-{}", std::process::id()));
    let rpc = Rpc::public(vec![], crate::log::Logger::new(&dir, vec![]));
    let scan = Scan::new(&rpc, Protocol::Aave, 20).await.unwrap();
    let result = scan
        .borrow_logs_with(1, 20, async |from, to| {
            if (from, to) == (1, 20) {
                return Err(RpcError::Range);
            }
            if from == 1 {
                return Ok(json!([]));
            }
            let mut log = borrow_log();
            log.block_number = Some(from);
            Ok(json!([log]))
        })
        .await
        .unwrap();
    assert_eq!(result.borrowers, [ON_BEHALF]);
    assert_eq!(rpc.empty_log_chunks(), 1);
    let file = std::fs::read_dir(&dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .unwrap();
    let entry: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    assert_eq!(entry["action"], "zero_event_chunk");
    assert_eq!(
        entry["input"],
        json!({"protocol":"Aave", "from_block":1, "to_block":10})
    );
    assert_eq!(entry["ok"], true);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn backfill_target_leaves_twenty_blocks_and_accepts_stale_heads() {
    assert_eq!(backfill_target(120, None), Some(100));
    assert_eq!(backfill_target(120, Some(99)), Some(100));
    assert_eq!(backfill_target(120, Some(100)), None);
    assert_eq!(backfill_target(119, Some(121)), None);
    assert_eq!(backfill_target(19, None), None);
}

#[tokio::test]
async fn catch_up_replays_fifty_blocks_and_deduplicates() {
    let (rpc, server) = fake_rpc("overlap", |request| {
        logs_request(&request, |from, to| {
            assert_eq!((from, to), (51, 110));
            let mut duplicate = borrow_log();
            duplicate.block_number = Some(51);
            let mut late = borrow_log();
            let mut event = AavePool::Borrow::decode_log_validate(&late.inner)
                .unwrap()
                .data;
            event.onBehalfOf = USER;
            late.inner.data = event.encode_log_data();
            late.block_number = Some(99);
            json!({"result":[duplicate, late]})
        })
    })
    .await;
    let store = Store::open(":memory:").unwrap();
    let cursor = cursor_name(Protocol::Aave);
    store
        .save_borrowers(Protocol::Aave, &[ON_BEHALF], cursor, 100)
        .unwrap();
    catch_up(&rpc, &store, Protocol::Aave, 110).await.unwrap();
    assert_eq!(store.borrowers(Protocol::Aave).unwrap(), [ON_BEHALF, USER]);
    assert_eq!(store.cursor(cursor).unwrap(), Some(110));
    server.abort();
}

#[tokio::test]
async fn concurrent_scan_commits_only_the_contiguous_prefix() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Barrier, Notify};

    let rpc = Rpc::public(
        vec![],
        crate::log::Logger::new(std::path::Path::new("/tmp"), vec![]),
    );
    let scan = Scan::new(&rpc, Protocol::Aave, 8 * CHUNK).await.unwrap();
    let store = Store::open(":memory:").unwrap();
    let cursor = cursor_name(Protocol::Aave);
    store
        .save_borrowers(Protocol::Aave, &[ON_BEHALF], cursor, 7)
        .unwrap();

    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let started = Barrier::new(6);
    let later_finished = Notify::new();
    let first = 8;
    let fetch = |from, _| {
        let (active, peak, started, later_finished) = (&active, &peak, &started, &later_finished);
        async move {
            let running = active.fetch_add(1, Ordering::Relaxed) + 1;
            peak.fetch_max(running, Ordering::Relaxed);
            if from < first + 6 * CHUNK {
                started.wait().await;
            }
            if from == first + 2 * CHUNK {
                later_finished.notify_one();
            }
            if from == first {
                later_finished.notified().await;
            }
            active.fetch_sub(1, Ordering::Relaxed);
            if from == first + CHUNK {
                bail!("interrupted middle chunk");
            }
            let who = Address::with_last_byte(if from == first { 3 } else { 4 });
            Ok(BorrowChunk {
                events: Vec::new(),
                borrowers: vec![who],
                split_size: None,
            })
        }
    };
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        scan.scan_with(&store, first, 8 * CHUNK, false, ChunkSize::default(), fetch),
    )
    .await
    .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("interrupted middle chunk")
    );
    assert_eq!(peak.load(Ordering::Relaxed), 6);
    assert_eq!(store.cursor(cursor).unwrap(), Some(first + CHUNK - 1));
    assert_eq!(
        store.borrowers(Protocol::Aave).unwrap(),
        [ON_BEHALF, Address::with_last_byte(3)]
    );
}

#[tokio::test]
async fn following_chunks_shrink_after_split_and_grow_after_small_results() {
    let rpc = Rpc::public(
        vec![],
        crate::log::Logger::new(std::path::Path::new("/tmp"), vec![]),
    );
    let head = 20 * CHUNK;
    let scan = Scan::new(&rpc, Protocol::Aave, head).await.unwrap();
    let store = Store::open(":memory:").unwrap();
    let calls = Mutex::new(Vec::new());
    scan.scan_with(&store, 1, head, false, ChunkSize::default(), |from, to| {
        calls.lock().unwrap().push((from, to));
        std::future::ready(Ok(BorrowChunk {
            events: Vec::new(),
            borrowers: vec![ON_BEHALF],
            split_size: (from == 1).then_some(CHUNK / 2),
        }))
    })
    .await
    .unwrap();
    let calls = calls.into_inner().unwrap();
    assert_eq!(calls[6], (6 * CHUNK + 1, 6 * CHUNK + CHUNK / 2));
    assert_eq!(calls[17].1 - calls[17].0 + 1, CHUNK);
    assert_eq!(calls.first().unwrap().0, 1);
    assert_eq!(calls.last().unwrap().1, head);
    assert!(calls.windows(2).all(|pair| pair[0].1 + 1 == pair[1].0));
    assert!(calls.iter().all(|&(from, to)| to - from < CHUNK));
    assert_eq!(
        store.cursor(cursor_name(Protocol::Aave)).unwrap(),
        Some(head)
    );
    assert_eq!(store.borrower_count(Protocol::Aave).unwrap(), 1);
}

#[tokio::test]
async fn archive_scan_splits_transport_without_retrying_the_chunk_again() {
    let dir = std::env::temp_dir().join(format!("bot-archive-split-{}", std::process::id()));
    let rpc = Rpc::archive(
        "https://example.invalid".into(),
        crate::log::Logger::new(&dir, vec![]),
    );
    let scan = Scan::new(&rpc, Protocol::Aave, 20).await.unwrap();
    let mut calls = Vec::new();
    let chunk = scan
        .borrow_logs_with(1, 20, async |from, to| {
            calls.push((from, to));
            if (from, to) == (1, 20) {
                Err(RpcError::Transport)
            } else {
                Ok(json!([]))
            }
        })
        .await
        .unwrap();
    assert_eq!(calls, [(1, 20), (1, 10), (11, 20)]);
    assert_eq!(chunk.split_size, Some(10));
}

#[tokio::test]
async fn aave_canary_finds_borrow_in_second_window_without_skipping_blocks() {
    let rpc = Rpc::public(
        vec![],
        crate::log::Logger::new(std::path::Path::new("/tmp"), vec![]),
    );
    let deployment = 33_571_625;
    let first_borrow = 35_500_318;
    let head = 35_600_000;
    let scan = Scan::new(&rpc, Protocol::Aave, head).await.unwrap();
    let store = Store::open(":memory:").unwrap();
    let cursor = cursor_name(Protocol::Aave);
    let mut size = ChunkSize::default();
    let mut probed = Vec::new();

    let through = scan
        .canary_with(&store, deployment, head, &mut size, async |from, to| {
            assert_eq!(store.cursor(cursor).unwrap(), None);
            probed.push((from, to));
            Ok(BorrowChunk {
                events: Vec::new(),
                borrowers: if (from..=to).contains(&first_borrow) {
                    vec![ON_BEHALF]
                } else {
                    vec![]
                },
                split_size: None,
            })
        })
        .await
        .unwrap();

    assert_eq!(through, deployment + 1_950_000 - 1);
    assert_eq!(probed, ranges(deployment, through, CHUNK));
    assert_eq!(store.cursor(cursor).unwrap(), Some(through));
    assert_eq!(store.borrowers(Protocol::Aave).unwrap(), [ON_BEHALF]);

    let scanned = Mutex::new(Vec::new());
    scan.scan_with(&store, through + 1, head, false, size, |from, to| {
        scanned.lock().unwrap().push((from, to));
        std::future::ready(Ok(BorrowChunk::default()))
    })
    .await
    .unwrap();
    let scanned = scanned.into_inner().unwrap();
    assert_eq!(scanned, ranges(through + 1, head, CHUNK));
    assert_eq!(store.cursor(cursor).unwrap(), Some(head));
}

#[tokio::test]
async fn empty_canary_stops_at_five_million_or_head_without_checkpointing() {
    let rpc = Rpc::public(
        vec![],
        crate::log::Logger::new(std::path::Path::new("/tmp"), vec![]),
    );
    let start = 33_571_625;
    for (head, end) in [
        (start + 6_000_000, start + 4_999_999),
        (start + 1_010_000, start + 1_010_000),
    ] {
        let scan = Scan::new(&rpc, Protocol::Aave, head).await.unwrap();
        let store = Store::open(":memory:").unwrap();
        let mut probed = Vec::new();
        let error = scan
            .canary_with(
                &store,
                start,
                head,
                &mut ChunkSize::default(),
                async |from, to| {
                    probed.push((from, to));
                    Ok(BorrowChunk::default())
                },
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("canary returned no events"));
        assert_eq!(probed, ranges(start, end, CHUNK));
        assert_eq!(store.cursor(cursor_name(Protocol::Aave)).unwrap(), None);
        assert!(store.borrowers(Protocol::Aave).unwrap().is_empty());
    }
}

#[tokio::test]
async fn venus_follow_uses_topic_only_and_keeps_only_core_markets() {
    let market = Address::with_last_byte(9);
    let event = abi::VToken::Borrow {
        borrower: USER,
        borrowAmount: U256::ONE,
        accountBorrows: U256::ONE,
        totalBorrows: U256::ONE,
    };
    let logs = [market, Address::with_last_byte(10)].map(|address| Log {
        inner: alloy::primitives::Log {
            address,
            data: event.encode_log_data(),
        },
        block_number: Some(42),
        ..Default::default()
    });
    let logger = crate::log::Logger::new(&std::env::temp_dir().join("task7-follow-topic"), vec![]);
    let rpc = Rpc::fake(logger, move |request| {
        assert_eq!(request["method"], "eth_getLogs");
        let filter = &request["params"][0];
        assert!(filter.get("address").is_none());
        assert_eq!(
            filter["topics"][0],
            json!(abi::VToken::Borrow::SIGNATURE_HASH)
        );
        json!({"id": 1, "result": logs})
    });
    let store = Store::open(":memory:").unwrap();
    let events = follow_borrows(&rpc, &store, Protocol::Venus, &[market], 40, 42)
        .await
        .unwrap();
    assert_eq!(events, vec![(42, USER)]);
    assert_eq!(
        store.cursor(cursor_name(Protocol::Venus)).unwrap(),
        Some(42)
    );
}
