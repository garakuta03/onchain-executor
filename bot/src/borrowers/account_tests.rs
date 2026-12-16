use super::*;
use crate::borrowers::multicall::{HEAVY_LIMIT, MAX_CONCURRENT};
use crate::log::Logger;
use alloy::{
    primitives::{Bytes, aliases::U40},
    sol,
    sol_types::{SolCall, SolValue},
};
use serde_json::{Value, json};

sol! {
    struct TestCall { address target; bool allowFailure; bytes callData; }
    struct TestResult { bool success; bytes returnData; }
    function aggregate3(TestCall[] calls) returns (TestResult[]);
}

const ORACLE: Address = Address::repeat_byte(1);
const PROVIDER: Address = Address::repeat_byte(2);
const ASSET: Address = Address::repeat_byte(3);
const VAI: Address = Address::repeat_byte(4);
const BROKEN: Address = Address::repeat_byte(5);
const RESERVE_ZERO: Address = Address::repeat_byte(6);

fn reply(call: TestCall) -> TestResult {
    assert!(call.allowFailure);
    let data = call.callData.as_ref();
    let value = match data[..4].try_into().unwrap() {
        Venus::oracleCall::SELECTOR | Provider::getPriceOracleCall::SELECTOR => ORACLE.abi_encode(),
        Venus::vaiControllerCall::SELECTOR
        | Pool::ADDRESSES_PROVIDERCall::SELECTOR
        | Provider::getPoolDataProviderCall::SELECTOR => PROVIDER.abi_encode(),
        VaiController::getVAIAddressCall::SELECTOR => VAI.abi_encode(),
        Venus::getAssetsInCall::SELECTOR => vec![ASSET].abi_encode(),
        Pool::getReservesListCall::SELECTOR => vec![RESERVE_ZERO, ASSET].abi_encode(),
        Pool::getReserveAddressByIdCall::SELECTOR => {
            let id = Pool::getReserveAddressByIdCall::abi_decode(data)
                .unwrap()
                .id;
            match id {
                0 => RESERVE_ZERO,
                2 => ASSET,
                _ => Address::ZERO,
            }
            .abi_encode()
        }
        Venus::getAccountLiquidityCall::SELECTOR => {
            let borrower = Venus::getAccountLiquidityCall::abi_decode(data)
                .unwrap()
                .borrower;
            if borrower == BROKEN {
                return TestResult {
                    success: false,
                    returnData: Bytes::new(),
                };
            }
            (U256::ZERO, U256::ZERO, U256::from(60u128 * 10u128.pow(18))).abi_encode()
        }
        Venus::mintedVAIsCall::SELECTOR => U256::from(100u128 * 10u128.pow(18)).abi_encode(),
        VToken::getAccountSnapshotCall::SELECTOR => {
            assert_eq!(call.target, ASSET);
            (
                U256::ZERO,
                U256::from(400_000_000),
                U256::from(250_000_000),
                U256::from(10u64.pow(18)),
            )
                .abi_encode()
        }
        VenusOracle::getUnderlyingPriceCall::SELECTOR => {
            U256::from(2 * 10u128.pow(30)).abi_encode()
        }
        Pool::getUserConfigurationCall::SELECTOR => U256::from(0b110000).abi_encode(),
        Pool::getUserAccountDataCall::SELECTOR => (
            U256::ZERO,
            U256::from(50_000_000_000u64),
            U256::ZERO,
            U256::ZERO,
            U256::ZERO,
            U256::from(9 * 10u64.pow(17)),
        )
            .abi_encode(),
        AaveDataProvider::getUserReserveDataCall::SELECTOR => {
            assert_eq!(
                AaveDataProvider::getUserReserveDataCall::abi_decode(data)
                    .unwrap()
                    .asset,
                ASSET
            );
            (
                U256::from(400_000_000),
                U256::from(50_000_000),
                U256::from(200_000_000),
                U256::ZERO,
                U256::ZERO,
                U256::ZERO,
                U256::ZERO,
                U40::ZERO,
                true,
            )
                .abi_encode()
        }
        AaveOracle::getAssetPriceCall::SELECTOR => U256::from(200_000_000).abi_encode(),
        TokenMetadata::decimalsCall::SELECTOR => U256::from(6).abi_encode(),
        _ => panic!("unexpected selector {data:?}"),
    };
    TestResult {
        success: true,
        returnData: value.into(),
    }
}

fn failed() -> TestResult {
    TestResult {
        success: false,
        returnData: Bytes::new(),
    }
}

fn response(request: &Value, responses: Vec<TestResult>) -> Value {
    json!({"jsonrpc": "2.0", "id": request["id"], "result": Bytes::from(responses.abi_encode())})
}

fn fake_rpc(test: &str) -> Rpc {
    fake_with(test, |request, calls| async move {
        assert_eq!(request["params"][1], "0x2a");
        response(&request, calls.into_iter().map(reply).collect())
    })
}

fn fake_with<F: std::future::Future<Output = Value> + Send + 'static>(
    test: &str,
    respond: impl Fn(Value, Vec<TestCall>) -> F + Send + Sync + 'static,
) -> Rpc {
    let logger = Logger::new(
        &std::env::temp_dir().join(format!("bot-accounts-{}-{test}", std::process::id())),
        vec![],
    );
    Rpc::fake_async(logger, move |request| {
        assert_eq!(request["method"], "eth_call");
        assert_eq!(
            request["params"][0]["to"]
                .as_str()
                .unwrap()
                .parse::<Address>()
                .unwrap(),
            "0xcA11bde05977b3631167028862bE2a173976CA11"
                .parse::<Address>()
                .unwrap(),
        );
        let data: Bytes = serde_json::from_value(request["params"][0]["data"].clone()).unwrap();
        assert!(data.len() <= 256 * 1024);
        let calls = aggregate3Call::abi_decode(&data).unwrap().calls;
        respond(request, calls)
    })
}

fn requests(rpc: &Rpc) -> u64 {
    rpc.usage().iter().map(|(_, count)| count).sum()
}

#[tokio::test]
async fn one_broken_account_does_not_stop_the_batch() {
    let rpc = fake_rpc("positions");
    let good = Address::repeat_byte(10);
    let results = load_accounts(&rpc, Protocol::Venus, &[good, BROKEN, good], 42).await;
    assert_eq!(results.len(), 3);
    assert_eq!(results[1].as_ref().unwrap_err().0, BROKEN);
    for index in [0, 2] {
        let account = results[index].as_ref().unwrap();
        assert_eq!(account.borrower, good);
        assert_eq!(account.debt_usd, 600.0);
        assert_eq!(account.health, 0.9);
        assert_eq!(
            account.position.debts,
            vec![
                (ASSET, U256::from(250_000_000), 500.0),
                (VAI, U256::from(100u128 * 10u128.pow(18)), 100.0)
            ]
        );
        assert_eq!(
            account.position.collaterals,
            vec![(ASSET, U256::from(400_000_000), 800.0)]
        );
    }
    let accounts = load_accounts(&rpc, Protocol::Aave, &[good], 42).await;
    let account = accounts[0].as_ref().unwrap();
    assert_eq!(account.debt_usd, 500.0);
    assert_eq!(account.health, 0.9);
    assert_eq!(
        account.position.debts,
        vec![(ASSET, U256::from(250_000_000), 500.0)]
    );
    assert_eq!(
        account.position.collaterals,
        vec![(ASSET, U256::from(400_000_000), 800.0)]
    );
}

#[tokio::test]
async fn many_accounts_use_a_handful_of_requests() {
    let rpc = fake_rpc("count");
    let borrowers: Vec<_> = (1000..1500u32)
        .map(|id| {
            let mut bytes = [0; 20];
            bytes[16..].copy_from_slice(&id.to_be_bytes());
            Address::from(bytes)
        })
        .collect();
    for protocol in [Protocol::Venus, Protocol::Aave] {
        let before = requests(&rpc);
        let accounts = load_accounts(&rpc, protocol, &borrowers, 42).await;
        assert_eq!(accounts.len(), borrowers.len());
        for (account, borrower) in accounts.iter().zip(&borrowers) {
            assert_eq!(account.as_ref().unwrap().borrower, *borrower);
        }
        let used = requests(&rpc) - before;
        assert!(
            (1..=borrowers.len().div_ceil(HEAVY_LIMIT) as u64 + 7).contains(&used),
            "{protocol:?} used {used} requests"
        );
        eprintln!(
            "{protocol:?}: {used} requests for {} accounts",
            borrowers.len()
        );
    }
    let before = requests(&rpc);
    let keys: Vec<_> = borrowers
        .iter()
        .enumerate()
        .map(|(index, &borrower)| {
            let protocol = if index % 2 == 0 {
                Protocol::Venus
            } else {
                Protocol::Aave
            };
            (protocol, borrower)
        })
        .collect();
    let results = load_health(&rpc, &keys, 42, deadline()).await;
    assert_eq!(results.len(), keys.len());
    assert!(results.iter().all(Result::is_ok));
    assert!(matches!(results[0], Ok(Health::Venus { shortfall, .. }) if !shortfall.is_zero()));
    assert!(matches!(
        results[1],
        Ok(Health::Aave {
            health: 0.9,
            debt_usd: 500.0
        })
    ));
    assert_eq!(
        requests(&rpc) - before,
        keys.len().div_ceil(HEAVY_LIMIT) as u64
    );
}

fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(2)
}

#[tokio::test]
async fn gas_failure_and_failed_subcalls_are_retried_to_singletons() {
    let rpc = fake_with("gas", |request, calls| async move {
        assert!(calls.len() <= HEAVY_LIMIT);
        if calls.len() > 37 {
            return json!({"jsonrpc":"2.0", "id":request["id"], "error":{"code":-32000,"message":"out of gas"}});
        }
        let single = calls.len() == 1;
        response(
            &request,
            calls
                .into_iter()
                .map(|call| {
                    let borrower = Venus::getAccountLiquidityCall::abi_decode(&call.callData)
                        .unwrap()
                        .borrower;
                    if borrower == Address::with_last_byte(20) && !single {
                        return failed();
                    }
                    reply(call)
                })
                .collect(),
        )
    });
    let keys: Vec<_> = (10..=160)
        .map(|id| (Protocol::Venus, Address::with_last_byte(id)))
        .chain([(Protocol::Venus, BROKEN)])
        .collect();
    let readings = load_health(&rpc, &keys, 42, deadline()).await;
    assert!(readings[..keys.len() - 1].iter().all(Result::is_ok));
    assert_eq!(readings.last().unwrap().as_ref().unwrap_err().0, BROKEN);
    assert!(requests(&rpc) > 2);
}

#[test]
fn full_watch_fits_one_round_with_gas_headroom() {
    assert_eq!((HEAVY_LIMIT, MAX_CONCURRENT), (80, 8));
    assert!(455usize.div_ceil(HEAVY_LIMIT) <= MAX_CONCURRENT);
}

#[tokio::test]
async fn late_health_batches_leave_early_batches_usable_and_concurrency_is_bounded() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let observed_peak = peak.clone();
    let rpc = fake_with("deadline", move |request, calls| {
        let (active, peak) = (active.clone(), peak.clone());
        async move {
            peak.fetch_max(active.fetch_add(1, SeqCst) + 1, SeqCst);
            let slow = Venus::getAccountLiquidityCall::abi_decode(&calls[0].callData)
                .unwrap()
                .borrower
                == Address::with_last_byte(1);
            tokio::time::sleep(std::time::Duration::from_millis(if slow {
                1000
            } else {
                5
            }))
            .await;
            active.fetch_sub(1, SeqCst);
            response(&request, calls.into_iter().map(reply).collect())
        }
    });
    let keys: Vec<_> = (1..=(HEAVY_LIMIT * MAX_CONCURRENT + 1) as u16)
        .map(|id| {
            let mut bytes = [0; 20];
            bytes[18..].copy_from_slice(&id.to_be_bytes());
            (Protocol::Venus, Address::from(bytes))
        })
        .collect();
    let results = load_health(
        &rpc,
        &keys,
        42,
        tokio::time::Instant::now() + std::time::Duration::from_millis(500),
    )
    .await;
    assert!(results[..HEAVY_LIMIT].iter().all(Result::is_err));
    assert!(results[HEAVY_LIMIT..].iter().all(Result::is_ok));
    assert_eq!(observed_peak.load(SeqCst), MAX_CONCURRENT);
}

#[tokio::test]
async fn prices_use_one_warm_oracle_batch_and_metadata_is_cached() {
    let rpc = fake_with("cache", |request, calls| async move {
        if request["params"][1] == "0x2b" {
            for call in &calls {
                let selector: [u8; 4] = call.callData[..4].try_into().unwrap();
                assert!(!matches!(
                    selector,
                    Venus::oracleCall::SELECTOR
                        | Venus::vaiControllerCall::SELECTOR
                        | VaiController::getVAIAddressCall::SELECTOR
                        | Pool::ADDRESSES_PROVIDERCall::SELECTOR
                        | Pool::getReservesListCall::SELECTOR
                        | Provider::getPriceOracleCall::SELECTOR
                        | Provider::getPoolDataProviderCall::SELECTOR
                        | Pool::getReserveAddressByIdCall::SELECTOR
                        | TokenMetadata::decimalsCall::SELECTOR
                ));
            }
        }
        response(&request, calls.into_iter().map(reply).collect())
    });
    let assets = [(Protocol::Venus, ASSET), (Protocol::Aave, ASSET)];
    for block in [42, 43] {
        for protocol in [Protocol::Venus, Protocol::Aave] {
            assert!(
                load_accounts(&rpc, protocol, &[Address::repeat_byte(10)], block).await[0].is_ok()
            );
        }
    }
    let before = requests(&rpc);
    let prices = super::super::load_prices(&rpc, &assets, 43).await;
    assert_eq!(prices[0].as_ref().unwrap(), &U256::from(2 * 10u128.pow(30)));
    assert_eq!(prices[1].as_ref().unwrap(), &U256::from(200_000_000));
    assert_eq!(requests(&rpc) - before, 1);
}

#[tokio::test]
async fn initial_account_chunks_finish_in_order_and_light_batches_stop_at_500() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    let positions = Arc::new(AtomicUsize::new(0));
    let observed = positions.clone();
    let rpc = fake_with("chunks", move |request, calls| {
        let positions = positions.clone();
        async move {
            assert!(calls.len() <= 500);
            for call in &calls {
                if call
                    .callData
                    .starts_with(&Pool::getUserConfigurationCall::SELECTOR)
                {
                    let config =
                        Pool::getUserConfigurationCall::abi_decode(&call.callData).unwrap();
                    if config.user == Address::with_last_byte(1) {
                        assert_eq!(positions.load(SeqCst), 500);
                    }
                }
                if call
                    .callData
                    .starts_with(&AaveDataProvider::getUserReserveDataCall::SELECTOR)
                {
                    positions.fetch_add(1, SeqCst);
                }
            }
            response(&request, calls.into_iter().map(reply).collect())
        }
    });
    let mut borrowers: Vec<_> = (1000..1500u32)
        .map(|id| {
            let mut bytes = [0; 20];
            bytes[16..].copy_from_slice(&id.to_be_bytes());
            Address::from(bytes)
        })
        .collect();
    borrowers.push(Address::with_last_byte(1));
    let accounts = load_accounts(&rpc, Protocol::Aave, &borrowers, 42).await;
    assert_eq!(accounts.len(), borrowers.len());
    for (account, borrower) in accounts.iter().zip(borrowers) {
        assert_eq!(account.as_ref().unwrap().borrower, borrower);
    }
    assert_eq!(observed.load(SeqCst), 501);
}

#[tokio::test]
async fn screening_reads_debt_and_assets_without_loading_positions() {
    let low_debt = Address::with_last_byte(10);
    let rpc = fake_with("screening", move |request, calls| async move {
        let results = calls
            .into_iter()
            .map(|call| {
                let selector = &call.callData[..4];
                assert_ne!(selector, VToken::getAccountSnapshotCall::SELECTOR);
                assert_ne!(selector, AaveDataProvider::getUserReserveDataCall::SELECTOR);
                if selector == Venus::getAccountLiquidityCall::SELECTOR {
                    let call = Venus::getAccountLiquidityCall::abi_decode(&call.callData).unwrap();
                    assert_ne!(call.borrower, low_debt);
                }
                if selector == Pool::getUserConfigurationCall::SELECTOR {
                    // Reserve 0 is collateral only. Reserve 2 is borrowed.
                    return TestResult {
                        success: true,
                        returnData: U256::from(0b010010).abi_encode().into(),
                    };
                }
                if selector == VToken::borrowBalanceStoredCall::SELECTOR {
                    let call = VToken::borrowBalanceStoredCall::abi_decode(&call.callData).unwrap();
                    let amount = if call.borrower == low_debt {
                        0u64
                    } else {
                        250_000_000
                    };
                    return TestResult {
                        success: true,
                        returnData: U256::from(amount).abi_encode().into(),
                    };
                }
                reply(call)
            })
            .collect();
        response(&request, results)
    });
    let borrower = Address::with_last_byte(9);
    let readings = screen_accounts(
        &rpc,
        &[
            (Protocol::Venus, borrower),
            (Protocol::Aave, borrower),
            (Protocol::Venus, low_debt),
        ],
        42,
        deadline(),
    )
    .await;
    let venus = readings[0].as_ref().unwrap();
    let aave = readings[1].as_ref().unwrap();
    assert_eq!(venus.assets, vec![ASSET]);
    assert_eq!(venus.debt_assets, vec![ASSET]);
    assert!((venus.debt_usd - 600.0).abs() < 0.001);
    assert!((venus.health - 0.9).abs() < 0.001);
    assert_eq!(aave.assets, vec![RESERVE_ZERO, ASSET]);
    assert_eq!(aave.debt_assets, vec![ASSET]);
    assert_eq!(aave.debt_usd, 500.0);
    let ignored = readings[2].as_ref().unwrap();
    assert_eq!(ignored.debt_usd, 100.0);
    assert_eq!(ignored.health, f64::INFINITY);
    assert_eq!(ignored.assets, vec![ASSET]);
    assert!(ignored.debt_assets.is_empty());
}

#[tokio::test]
async fn batch_failures_only_split_for_execution_or_size_errors() {
    let keys = [
        (Protocol::Venus, Address::with_last_byte(10)),
        (Protocol::Venus, Address::with_last_byte(11)),
    ];
    for (message, expected) in [
        ("rate limit exceeded", 1),
        ("invalid response", 1),
        ("header not found", 2), // The public RPC's own lag retry.
        ("invalid argument", 1),
        ("invalid block range", 1),
        ("execution reverted", 3),
        ("response too large", 3),
        ("out of gas", 3),
    ] {
        let rpc = fake_with("split-policy", move |request, calls| async move {
            if message == "invalid response" {
                return json!({"jsonrpc": "2.0"});
            }
            if calls.len() > 1 || expected < 3 {
                return json!({"jsonrpc": "2.0", "id": request["id"], "error": {
                    "code": -32000, "message": message,
                }});
            }
            response(&request, calls.into_iter().map(reply).collect())
        });
        let readings = load_health(&rpc, &keys, 42, deadline()).await;
        assert_eq!(requests(&rpc), expected, "{message}");
        assert_eq!(
            readings.iter().all(Result::is_ok),
            expected == 3,
            "{message}"
        );
    }
}

#[tokio::test]
async fn price_deadline_retains_successes_before_a_split_times_out() {
    let slow = Address::with_last_byte(11);
    let fast = Address::with_last_byte(10);
    let rpc = fake_with("price-deadline", move |request, calls| async move {
        if calls.len() > 1 {
            return json!({"jsonrpc":"2.0", "id":request["id"], "error":{
                "code": -32000, "message": "response too large",
            }});
        }
        let data = &calls[0].callData;
        if data.starts_with(&VenusOracle::getUnderlyingPriceCall::SELECTOR)
            && VenusOracle::getUnderlyingPriceCall::abi_decode(data)
                .unwrap()
                .vToken
                == slow
        {
            std::future::pending::<()>().await;
        }
        response(&request, calls.into_iter().map(reply).collect())
    });
    let results = load_prices_until(
        &rpc,
        &[(Protocol::Venus, fast), (Protocol::Venus, slow)],
        42,
        Some(tokio::time::Instant::now() + std::time::Duration::from_millis(100)),
    )
    .await;
    assert!(results[0].is_ok());
    assert_eq!(results[1].as_ref().unwrap_err().0, slow);
}
