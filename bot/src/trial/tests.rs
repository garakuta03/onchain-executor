use super::*;
use crate::log::Logger;
use alloy::sol_types::{SolError, SolValue};

#[test]
fn close_limit_matches_phase1_cases() {
    let wad = U256::from(10u64.pow(18));
    let usd = U256::from(10u64.pow(8));
    let unit = U256::from(10u64.pow(6));
    let hf = wad * U256::from(96) / U256::from(100);
    let debt = unit * U256::from(1500);
    let total = usd * U256::from(4000);
    let collateral = usd * U256::from(2000);
    let price = usd * U256::from(2);
    assert_eq!(
        aave_close_limit(hf, debt, total, price, unit, collateral),
        unit * U256::from(1000)
    );
    assert_eq!(
        aave_close_limit(hf, debt, usd * U256::from(7000), price, unit, collateral),
        debt
    );
    assert_eq!(
        aave_close_limit(hf, debt, total + U256::from(399), price, unit, collateral),
        unit * U256::from(1000) + U256::ONE
    );

    let threshold = wad * U256::from(95) / U256::from(100);
    let debt = unit * U256::from(2000);
    assert_eq!(
        aave_close_limit(
            threshold + U256::ONE,
            debt,
            collateral,
            usd,
            unit,
            collateral
        ),
        unit * U256::from(1000)
    );
    assert_eq!(
        aave_close_limit(threshold, debt, collateral, usd, unit, collateral),
        debt
    );
    assert_eq!(
        aave_close_limit(
            threshold + U256::ONE,
            debt,
            collateral,
            usd,
            unit,
            collateral - U256::ONE
        ),
        debt
    );
    assert_eq!(
        aave_close_limit(
            threshold + U256::ONE,
            debt - U256::ONE,
            collateral,
            usd,
            unit,
            collateral
        ),
        debt - U256::ONE
    );
}

#[test]
fn dust_is_avoided() {
    for (debt, limit, repay, expected) in [
        (20, 20, 10, 20),
        (20, 10, 10, 0),
        (1, 1, 1, 1),
        (3000, 1500, 1500, 1500),
        (2500, 2500, 1875, 2500),
        (2500, 1800, 1800, 1500),
    ] {
        assert_eq!(
            aave_avoid_dust(
                U256::from(repay),
                U256::from(debt),
                U256::from(limit),
                U256::from(100_000_000),
                U256::ONE
            ),
            U256::from(expected)
        );
    }
}

#[test]
fn sizes() {
    assert_eq!(repay_sizes(U256::from(100)), [100, 50, 25].map(U256::from));
}

#[test]
fn net_subtracts_gas_in_usd() {
    let net = net_usd(
        U256::from(10) * U256::from(10u64.pow(18)),
        1.0,
        18,
        1_000_000,
        1_000_000_000,
        600.0,
    );
    assert!((net - 9.4).abs() < 1e-9);
}

async fn fixed_trial(supported: bool, at: At, protocol: Protocol) -> (Vec<TrialRecord>, Rpc) {
    let debt = Address::with_last_byte(1);
    let borrower = Address::with_last_byte(2);
    let revert_data = Bytes::from(
        ProfitTooLow {
            profit: U256::ZERO,
            minProfit: U256::ZERO,
        }
        .abi_encode(),
    );
    let rpc = Rpc::fake(
        Logger::new(
            &std::env::temp_dir().join(format!("bot-trial-{}", std::process::id())),
            vec![],
        ),
        move |request| {
            let method = request["method"].as_str().unwrap();
            let params = &request["params"];
            if method == "eth_callMany" {
                assert_eq!(params[0][0]["transactions"][0]["gas"], "0xe4e1c0");
                assert_eq!(
                    params[1],
                    json!({"blockNumber":"0x64","transactionIndex":14})
                );
                assert_eq!(params[2][SIM_ADDRESS.to_string()]["code"], "0x");
                return json!({"result":[[{"error":{"data":revert_data}}]]});
            }
            if method == "eth_estimateGas" {
                return json!({"result":"0xf4240"});
            }
            assert_eq!(method, "eth_call");
            let tx = &params[0];
            let data: Bytes = serde_json::from_value(tx["data"].clone()).unwrap();
            let selector: [u8; 4] = data[..4].try_into().unwrap();
            let result = match selector {
                MarketToken::underlyingCall::SELECTOR => debt.abi_encode(),
                AavePool::getReservesListCall::SELECTOR => {
                    if supported { vec![debt] } else { Vec::new() }.abi_encode()
                }
                AaveV3Liquidator::liquidateCall::SELECTOR if supported => {
                    assert_eq!(tx["from"], json!(DUMMY_OWNER));
                    let call = AaveV3Liquidator::liquidateCall::abi_decode(&data).unwrap();
                    assert_eq!(call.minProfit, U256::ZERO);
                    return json!({"error":{"code":3,"message":"execution reverted","data":revert_data}});
                }
                _ => panic!("unexpected selector {selector:?}"),
            };
            json!({"result":Bytes::from(result)})
        },
    );
    let account = Account {
        protocol,
        borrower,
        health: 0.9,
        debt_usd: 1000.0,
        position: Position::default(),
    };
    let fixed = FixedInputs {
        debt,
        collateral: debt,
        repay: U256::from(10),
        path: Bytes::new(),
        gas_price: 1,
    };
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    (
        trial(
            &rpc,
            &contracts,
            &account,
            at,
            Some(fixed),
            42,
            &mut TrialCache::default(),
        )
        .await,
        rpc,
    )
}

#[tokio::test]
async fn revert_is_recorded_with_reason() {
    for at in [
        At::Block(100),
        At::MidBlock {
            block: 100,
            tx_index: 14,
        },
    ] {
        let (records, _) = fixed_trial(true, at, Protocol::Aave).await;
        let [rec] = records.as_slice() else {
            panic!("expected one trial");
        };
        assert!(rec.error.as_deref().unwrap().contains("ProfitTooLow"));
        assert_eq!(rec.head_received_ms, 42);
        assert_eq!(rec.state_block, 100);
        assert_eq!(rec.gas_used, 727_147);
        assert!(!rec.gas_estimated);
        assert!(best(&records).is_none());
    }
}

#[tokio::test]
async fn debt_not_on_aave_is_reported_without_calling() {
    let (records, rpc) = fixed_trial(false, At::Block(100), Protocol::Venus).await;
    assert_eq!(records.len(), 1);
    assert!(
        records[0]
            .error
            .as_deref()
            .unwrap()
            .contains("DebtNotOnAave")
    );
    assert_eq!(rpc.usage(), vec![("eth_call".to_owned(), 2)]);
}

#[tokio::test]
async fn lagging_public_block_uses_one_resolved_latest_block() {
    let rpc = Rpc::fake(
        Logger::new(
            &std::env::temp_dir().join(format!("bot-trial-{}", std::process::id())),
            vec![],
        ),
        |request| {
            let params = &request["params"];
            let value = match request["method"].as_str().unwrap() {
                "eth_getBlockByNumber" => {
                    assert_eq!(params, &json!(["latest", false]));
                    json!({"number":"0x65"})
                }
                "eth_estimateGas" => {
                    assert!(params[1] == "0x64" || params[1] == "0x65");
                    assert_eq!(params[2][SIM_ADDRESS.to_string()]["code"], "0x");
                    json!("0xf4240")
                }
                "eth_call" if params[1] == "0x64" => {
                    return json!({"error":{"code":-32000,"message":"header not found"}});
                }
                "eth_call" => {
                    assert_eq!(params[1], "0x65");
                    let data: Bytes = serde_json::from_value(params[0]["data"].clone()).unwrap();
                    let selector: [u8; 4] = data[..4].try_into().unwrap();
                    let bytes = match selector {
                        AaveV3Liquidator::liquidateCall::SELECTOR => WAD.abi_encode(),
                        AavePool::ADDRESSES_PROVIDERCall::SELECTOR
                        | AaveAddressesProvider::getPriceOracleCall::SELECTOR => {
                            Address::with_last_byte(4).abi_encode()
                        }
                        aggregate3Call::SELECTOR => aggregate_reply(&data, |call| {
                            if call
                                .callData
                                .starts_with(&TokenMetadata::decimalsCall::SELECTOR)
                            {
                                U256::from(18).abi_encode()
                            } else {
                                assert!(
                                    call.callData
                                        .starts_with(&AaveOracle::getAssetPriceCall::SELECTOR)
                                );
                                U256::from(AAVE_USD).abi_encode()
                            }
                        }),
                        _ => panic!("unexpected selector {selector:?}"),
                    };
                    json!(Bytes::from(bytes))
                }
                method => panic!("unexpected method {method}"),
            };
            json!({"result":value})
        },
    );
    let token = Address::with_last_byte(1);
    let account = Account {
        protocol: Protocol::Aave,
        borrower: Address::with_last_byte(2),
        health: 0.9,
        debt_usd: 1000.0,
        position: Position::default(),
    };
    let fixed = FixedInputs {
        debt: token,
        collateral: token,
        repay: WAD,
        path: Bytes::new(),
        gas_price: 1_000_000_000,
    };
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::Block(100),
        Some(fixed),
        42,
        &mut TrialCache::default(),
    )
    .await;
    let record = best(&records).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(record.state_block, 101);
    assert_eq!(record.head_received_ms, 42);
    assert_eq!(record.gas_used, 1_000_000);
    assert!(record.gas_estimated);
    assert!((record.net_usd.unwrap() - 0.999).abs() < 1e-9);
    assert!(
        rpc.usage()
            .contains(&("eth_getBlockByNumber".to_owned(), 1))
    );
}

fn aggregate_reply(data: &[u8], reply: impl Fn(Call3) -> Vec<u8>) -> Vec<u8> {
    let request = aggregate3Call::abi_decode(data).unwrap();
    let values = request
        .calls
        .into_iter()
        .map(|call| crate::borrowers::multicall::CallResult {
            success: true,
            returnData: reply(call).into(),
        })
        .collect();
    aggregate3Call::abi_encode_returns(&values)
}

#[test]
fn vai_is_tried_apart_from_the_other_debts() {
    let debt = Address::with_last_byte(1);
    let other = Address::with_last_byte(2);
    let collateral = Address::with_last_byte(3);
    let position = Position {
        debts: vec![
            (VAI, U256::ONE, 9999.0),
            (debt, U256::ONE, 10.0),
            (other, U256::ONE, 5.0),
        ],
        collaterals: vec![(collateral, U256::ONE, 10.0)],
    };
    assert_eq!(
        pairs(&position),
        vec![(debt, collateral), (other, collateral)]
    );
    assert_eq!(vai_pairs(&position), vec![(VAI, collateral)]);
}

#[derive(Default)]
struct Trace {
    quotes: Vec<(usize, U256)>,
    pricing_batches: usize,
    simulations: Vec<(U256, Bytes)>,
    mid_balance_reads: usize,
    drop_quote: bool,
    rate_quote: bool,
    revert_subcall: bool,
    revert_simulation: bool,
}

fn fixture_address(n: u8) -> Address {
    Address::repeat_byte(n)
}

fn quote_reply(call: Call3) -> Vec<u8> {
    let input = quoteExactInputCall::abi_decode(&call.callData).unwrap();
    let selected = candidate_paths(
        Address::from_slice(&input.path[..20]),
        Address::from_slice(&input.path[input.path.len() - 20..]),
    );
    quoteExactInputCall::abi_encode_returns(&quoteExactInputReturn {
        amountOut: U256::from(if input.path == selected[2] { 100 } else { 1 }),
        sqrtPriceX96AfterList: vec![],
        initializedTicksCrossedList: vec![],
        gasEstimate: U256::ZERO,
    })
}

fn automatic_rpc(trace: std::sync::Arc<std::sync::Mutex<Trace>>, late_lag: bool) -> Rpc {
    let debt = fixture_address(11);
    Rpc::fake(
        Logger::new(
            &std::env::temp_dir().join(format!("bot-trial-{}", std::process::id())),
            vec![],
        ),
        move |request| {
            let method = request["method"].as_str().unwrap();
            let params = &request["params"];
            if method == "eth_gasPrice" {
                return json!({"result":"0x1"});
            }
            if method == "eth_getBlockByNumber" {
                assert!(late_lag);
                // Preserve the completed block even when the latest retry cannot resolve a head.
                return json!({"error":{"code":-32000,"message":"latest unavailable"}});
            }
            let mid = method == "eth_callMany";
            let tx = if mid {
                assert_eq!(
                    params[1],
                    json!({"blockNumber":"0x64","transactionIndex":14})
                );
                &params[0][0]["transactions"][0]
            } else {
                &params[0]
            };
            let to: Address = serde_json::from_value(tx["to"].clone()).unwrap();
            let data: Bytes = serde_json::from_value(tx["data"].clone()).unwrap();
            if method == "eth_estimateGas" {
                return json!({"result":"0xf4240"});
            }
            let selector: [u8; 4] = data[..4].try_into().unwrap();
            let bytes = match selector {
                AavePool::ADDRESSES_PROVIDERCall::SELECTOR
                | AaveAddressesProvider::getPriceOracleCall::SELECTOR
                | AaveAddressesProvider::getPoolDataProviderCall::SELECTOR => {
                    fixture_address(22).abi_encode()
                }
                MarketToken::underlyingCall::SELECTOR => {
                    assert_ne!(to, VAI, "VAI has no underlying()");
                    to.abi_encode()
                }
                AavePool::getReservesListCall::SELECTOR => vec![debt, USDT].abi_encode(),
                aggregate3Call::SELECTOR => {
                    let calls = aggregate3Call::abi_decode(&data).unwrap().calls;
                    if calls[0].target == QUOTER {
                        let input = quoteExactInputCall::abi_decode(&calls[0].callData).unwrap();
                        let mut trace = trace.lock().unwrap();
                        trace.quotes.push((calls.len(), input.amountIn));
                        let first = candidate_paths(fixture_address(12), debt).remove(0);
                        if input.path == first {
                            if trace.rate_quote {
                                return json!({"error":{"code":429,"message":"rate limited"}});
                            }
                            if trace.drop_quote {
                                return json!({"unexpected":true});
                            }
                        }
                        if trace.revert_subcall {
                            let results = calls
                                .into_iter()
                                .map(|call| {
                                    let success = quoteExactInputCall::abi_decode(&call.callData)
                                        .unwrap()
                                        .path
                                        != first;
                                    crate::borrowers::multicall::CallResult {
                                        success,
                                        returnData: if success {
                                            quote_reply(call).into()
                                        } else {
                                            Bytes::new()
                                        },
                                    }
                                })
                                .collect();
                            aggregate3Call::abi_encode_returns(&results)
                        } else {
                            aggregate_reply(&data, quote_reply)
                        }
                    } else {
                        trace.lock().unwrap().pricing_batches += 1;
                        aggregate_reply(&data, |call| {
                            match call.callData[..4].try_into().unwrap() {
                                AaveOracle::getAssetPriceCall::SELECTOR => {
                                    U256::from(AAVE_USD).abi_encode()
                                }
                                TokenMetadata::decimalsCall::SELECTOR => U256::ZERO.abi_encode(),
                                closeFactorMantissaCall::SELECTOR => {
                                    (WAD / U256::from(2)).abi_encode()
                                }
                                MarketToken::borrowBalanceStoredCall::SELECTOR => {
                                    U256::from(4000).abi_encode()
                                }
                                AavePool::getUserAccountDataCall::SELECTOR => (
                                    U256::from(8000 * AAVE_USD),
                                    U256::from(4000 * AAVE_USD),
                                    U256::ZERO,
                                    U256::ZERO,
                                    U256::ZERO,
                                    WAD * U256::from(9) / U256::from(10),
                                )
                                    .abi_encode(),
                                AaveDataProvider::getUserReserveDataCall::SELECTOR => {
                                    assert!(mid);
                                    trace.lock().unwrap().mid_balance_reads += 1;
                                    (
                                        U256::ZERO,
                                        U256::from(1000),
                                        U256::from(2000),
                                        U256::ZERO,
                                        U256::ZERO,
                                        U256::ZERO,
                                        U256::ZERO,
                                        U256::ZERO,
                                        true,
                                    )
                                        .abi_encode()
                                }
                                selector => panic!("unexpected subcall {selector:?}"),
                            }
                        })
                    }
                }
                AaveV3Liquidator::liquidateCall::SELECTOR => {
                    let call = AaveV3Liquidator::liquidateCall::abi_decode(&data).unwrap();
                    if trace.lock().unwrap().revert_simulation
                        && call.repayAmount == U256::from(if mid { 3000 } else { 4000 })
                    {
                        return if mid {
                            json!({"result":[[{"error":"execution reverted"}]]})
                        } else {
                            json!({"error":{"code":3,"message":"execution reverted"}})
                        };
                    }
                    if late_lag && call.collateralAsset == fixture_address(13) {
                        return json!({"error":{"code":-32000,"message":"header not found"}});
                    }
                    trace
                        .lock()
                        .unwrap()
                        .simulations
                        .push((call.repayAmount, call.path));
                    U256::from(10).abi_encode()
                }
                VenusLiquidator::liquidateCall::SELECTOR => {
                    let call = VenusLiquidator::liquidateCall::abi_decode(&data).unwrap();
                    trace
                        .lock()
                        .unwrap()
                        .simulations
                        .push((call.repayAmount, call.path));
                    U256::from(10).abi_encode()
                }
                VaiLiquidator::liquidateCall::SELECTOR => {
                    assert_eq!(tx["to"], json!(SIM_ADDRESS));
                    let call = VaiLiquidator::liquidateCall::abi_decode(&data).unwrap();
                    assert_eq!(call.vCollateral, fixture_address(12));
                    assert!(call.path.ends_with(USDT.as_slice()));
                    trace
                        .lock()
                        .unwrap()
                        .simulations
                        .push((call.vaiAmount, call.path));
                    U256::from(10).abi_encode()
                }
                _ => panic!("unexpected selector {selector:?}"),
            };
            let value = Bytes::from(bytes);
            if mid {
                json!({"result":[[{"value":value.to_string().trim_start_matches("0x")}]]})
            } else {
                json!({"result":value})
            }
        },
    )
}

fn automatic_account(protocol: Protocol) -> Account {
    Account {
        protocol,
        borrower: fixture_address(9),
        health: 0.9,
        debt_usd: 4000.0,
        position: Position {
            debts: vec![(fixture_address(11), U256::from(4000), 4000.0)],
            collaterals: vec![(fixture_address(12), U256::from(8000), 8000.0)],
        },
    }
}

async fn automatic(protocol: Protocol, expected: [u64; 3], quote_amounts: &[u64]) {
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Trace::default()));
    let rpc = automatic_rpc(trace.clone(), false);
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let account = automatic_account(protocol);
    let mut cache = TrialCache::default();
    let selected = candidate_paths(fixture_address(12), fixture_address(11))[2].clone();
    for block in [100, 101] {
        let before: u64 = rpc.usage().iter().map(|(_, count)| count).sum();
        let records = trial(
            &rpc,
            &contracts,
            &account,
            At::Block(block),
            None,
            0,
            &mut cache,
        )
        .await;
        assert_eq!(
            records
                .iter()
                .map(|record| record.repay)
                .collect::<Vec<_>>(),
            expected.map(U256::from)
        );
        assert!(
            records
                .iter()
                .all(|record| record.error.is_none() && record.gas_estimated)
        );
        let trace = trace.lock().unwrap();
        let mut unique = trace
            .quotes
            .iter()
            .map(|&(_, amount)| amount)
            .collect::<Vec<_>>();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(
            unique,
            quote_amounts
                .iter()
                .copied()
                .map(U256::from)
                .collect::<Vec<_>>()
        );
        assert_eq!(trace.quotes.len(), 4 * quote_amounts.len());
        assert!(trace.quotes.iter().all(|&(chunk, _)| chunk <= 10));
        assert!(trace.simulations.iter().all(|(_, path)| path == &selected));
        assert_eq!(trace.simulations.len(), (block as usize - 99) * 3);
        assert_eq!(trace.pricing_batches, block as usize - 99);
        if block == 101 {
            let after: u64 = rpc.usage().iter().map(|(_, count)| count).sum();
            // One pricing multicall, one gas price, three simulations, three estimates.
            assert_eq!(after - before, 8);
        }
    }
}

#[tokio::test]
async fn automatic_venus_sizes_paths_and_warm_requests() {
    automatic(Protocol::Venus, [2000, 1000, 500], &[525, 2100]).await;
}

#[tokio::test]
async fn automatic_aave_sizes_paths_and_warm_requests() {
    automatic(Protocol::Aave, [4000, 2000, 1000], &[4200]).await;
}

// The fixture prices the debt at $1 with no decimals, so base units are dollars.
#[tokio::test]
async fn repay_cap_shrinks_the_sizes_without_adding_simulations() {
    for (protocol, cap, expected) in [
        (Protocol::Venus, 1500., [1498, 749, 374]),
        (Protocol::Aave, 1500., [1498, 749, 374]),
        (Protocol::Venus, 5000., [2000, 1000, 500]),
        (Protocol::Aave, 5000., [4000, 2000, 1000]),
    ] {
        let mut fixture = QuoteFixture::new(Trace::default());
        fixture.account = automatic_account(protocol);
        fixture.cache.repay_cap_usd = Some(cap);
        let records = fixture.trial(100).await;
        assert_eq!(
            records.iter().map(|r| r.repay).collect::<Vec<_>>(),
            expected.map(U256::from)
        );
    }
}

#[tokio::test]
async fn automatic_midblock_reads_current_reserve_debt() {
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Trace::default()));
    let rpc = automatic_rpc(trace.clone(), false);
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let account = automatic_account(Protocol::Aave);
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::MidBlock {
            block: 100,
            tx_index: 14,
        },
        None,
        0,
        &mut TrialCache::default(),
    )
    .await;
    assert_eq!(
        records.iter().map(|r| r.repay).collect::<Vec<_>>(),
        [3000, 1500, 750].map(U256::from)
    );
    assert!(
        records
            .iter()
            .all(|r| r.error.is_none() && !r.gas_estimated)
    );
    assert_eq!(trace.lock().unwrap().mid_balance_reads, 1);
}

#[tokio::test]
async fn late_lag_keeps_successes_from_the_first_pair() {
    let rpc = automatic_rpc(Default::default(), true);
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let mut account = automatic_account(Protocol::Aave);
    account
        .position
        .collaterals
        .push((fixture_address(13), U256::from(7000), 7000.0));
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::Block(100),
        None,
        0,
        &mut TrialCache::default(),
    )
    .await;
    assert_eq!(
        records
            .iter()
            .filter(|r| r.error.is_none()
                && r.state_block == 100
                && r.collateral == fixture_address(12))
            .count(),
        3
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| r.collateral == fixture_address(13)
                && r.error
                    .as_deref()
                    .is_some_and(|error| error.contains("lagging")))
            .count(),
        3
    );
    assert!(rpc.usage().contains(&("eth_getBlockByNumber".into(), 1)));
}

#[tokio::test]
async fn quote_split_keeps_other_chunks_and_propagates_lag() {
    for lag in [false, true] {
        let collateral = fixture_address(12);
        let debt = fixture_address(11);
        let paths = candidate_paths(collateral, debt);
        let failed_path = paths[10].clone();
        let split_requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let split = split_requests.clone();
        let rpc = Rpc::fake(
            Logger::new(
                &std::env::temp_dir().join(format!("bot-trial-{}", std::process::id())),
                vec![],
            ),
            move |request| {
                let data: Bytes =
                    serde_json::from_value(request["params"][0]["data"].clone()).unwrap();
                let calls = aggregate3Call::abi_decode(&data).unwrap().calls;
                if calls.len() == 5 {
                    split.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if calls.len() == 10
                    && quoteExactInputCall::abi_decode(&calls[0].callData)
                        .unwrap()
                        .path
                        == failed_path
                {
                    let message = if lag {
                        "header not found"
                    } else {
                        "quote chunk failed"
                    };
                    return json!({"error":{"code":-32000,"message":message}});
                }
                json!({"result":Bytes::from(aggregate_reply(&data, quote_reply))})
            },
        );
        let result = State {
            rpc: &rpc,
            at: At::Block(100),
        }
        .quote(collateral, debt, U256::from(100))
        .await;
        if lag {
            assert!(lagging(&result.unwrap_err()));
            assert_eq!(split_requests.load(std::sync::atomic::Ordering::Relaxed), 0);
        } else {
            let quote = result.unwrap();
            assert!(quote.complete);
            assert_eq!(quote.path, paths[2]);
            assert_eq!(split_requests.load(std::sync::atomic::Ordering::Relaxed), 2);
        }
    }
}

struct QuoteFixture {
    rpc: Rpc,
    contracts: Contracts,
    account: Account,
    cache: TrialCache,
    trace: std::sync::Arc<std::sync::Mutex<Trace>>,
}

impl QuoteFixture {
    fn new(trace: Trace) -> Self {
        let trace = std::sync::Arc::new(std::sync::Mutex::new(trace));
        Self {
            rpc: automatic_rpc(trace.clone(), false),
            contracts: Contracts {
                venus_code: Bytes::new(),
                aave_code: Bytes::new(),
                vai_code: Bytes::new(),
            },
            account: automatic_account(Protocol::Aave),
            cache: TrialCache::default(),
            trace,
        }
    }

    async fn trial(&mut self, block: u64) -> Vec<TrialRecord> {
        trial(
            &self.rpc,
            &self.contracts,
            &self.account,
            At::Block(block),
            None,
            0,
            &mut self.cache,
        )
        .await
    }
}

#[tokio::test]
async fn dropped_rpc_path_allows_this_trial_but_does_not_cache_the_route() {
    let mut fixture = QuoteFixture::new(Trace {
        drop_quote: true,
        ..Trace::default()
    });
    let records = fixture.trial(100).await;
    assert_eq!(records.len(), 3);
    assert!(records.iter().all(|r| r.error.is_none()));
    assert!(records.iter().any(|r| r.partial_quote));
    assert!(fixture.cache.paths.is_empty());
    {
        let mut trace = fixture.trace.lock().unwrap();
        assert!(trace.quotes.iter().any(|&(size, _)| size == 1));
        trace.drop_quote = false;
        trace.quotes.clear();
    }
    let complete = fixture.trial(101).await;
    assert!(best(&complete).is_some());
    assert!(complete.iter().all(|r| !r.partial_quote));
    assert_eq!(fixture.trace.lock().unwrap().quotes.len(), 4);
    assert_eq!(fixture.cache.paths.len(), 1);
}

#[tokio::test]
async fn quote_rate_limit_does_not_split_the_chunk() {
    let mut fixture = QuoteFixture::new(Trace {
        rate_quote: true,
        ..Trace::default()
    });
    let records = fixture.trial(100).await;
    assert_eq!(records.len(), 3);
    assert!(
        records
            .iter()
            .all(|r| r.error.as_deref().is_some_and(|e| e.contains("rate limit")))
    );
    assert!(fixture.cache.paths.is_empty());
    let trace = fixture.trace.lock().unwrap();
    assert_eq!(trace.quotes.len(), 4);
    assert!(trace.simulations.is_empty());
}

#[tokio::test]
async fn quoter_subcall_revert_does_not_prevent_caching() {
    let mut fixture = QuoteFixture::new(Trace {
        revert_subcall: true,
        ..Trace::default()
    });
    assert!(best(&fixture.trial(100).await).is_some());
    assert_eq!(fixture.cache.paths.len(), 1);
    assert!(best(&fixture.trial(101).await).is_some());
    assert_eq!(fixture.trace.lock().unwrap().quotes.len(), 4);
}

#[tokio::test]
async fn simulation_revert_evicts_the_cached_route() {
    let mut fixture = QuoteFixture::new(Trace::default());
    assert!(best(&fixture.trial(100).await).is_some());
    assert_eq!(fixture.cache.paths.len(), 1);
    fixture.trace.lock().unwrap().revert_simulation = true;
    let records = fixture.trial(101).await;
    assert_eq!(records.iter().filter(|r| r.error.is_some()).count(), 1);
    assert_eq!(fixture.trace.lock().unwrap().quotes.len(), 4);
    assert!(fixture.cache.paths.is_empty());
    fixture.trace.lock().unwrap().revert_simulation = false;
    assert!(best(&fixture.trial(102).await).is_some());
    assert_eq!(fixture.trace.lock().unwrap().quotes.len(), 8);
    assert_eq!(fixture.cache.paths.len(), 1);
}

#[tokio::test]
async fn midblock_simulation_revert_without_data_evicts_the_route() {
    let mut fixture = QuoteFixture::new(Trace::default());
    assert!(best(&fixture.trial(99).await).is_some());
    fixture.trace.lock().unwrap().revert_simulation = true;
    let records = trial(
        &fixture.rpc,
        &fixture.contracts,
        &fixture.account,
        At::MidBlock {
            block: 100,
            tx_index: 14,
        },
        None,
        0,
        &mut fixture.cache,
    )
    .await;
    assert!(records.iter().any(|r| {
        r.error
            .as_deref()
            .is_some_and(|error| error.contains("execution reverted"))
    }));
    assert!(
        !fixture
            .cache
            .paths
            .contains_key(&(fixture_address(12), fixture_address(11), 4))
    );
    assert!(
        fixture
            .cache
            .paths
            .contains_key(&(fixture_address(12), fixture_address(11), 3))
    );
}

#[tokio::test]
async fn automatic_trial_skips_cached_debt_but_tries_the_other_debt() {
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Trace::default()));
    let rpc = automatic_rpc(trace, false);
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let mut account = automatic_account(Protocol::Venus);
    let unsupported = fixture_address(17);
    account
        .position
        .debts
        .push((unsupported, U256::from(5000), 5000.0));
    let mut cache = TrialCache::default();
    cache.excluded_debts.insert(unsupported);
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::LiveBlock(100),
        None,
        0,
        &mut cache,
    )
    .await;
    assert!(!records.is_empty());
    assert!(
        records
            .iter()
            .all(|record| record.debt == fixture_address(11) && record.error.is_none())
    );
}

#[tokio::test]
async fn vai_debt_is_sized_from_the_position_and_simulated_with_its_own_contract() {
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Trace::default()));
    let rpc = automatic_rpc(trace.clone(), false);
    let contracts = Contracts {
        venus_code: Bytes::new(),
        aave_code: Bytes::new(),
        vai_code: Bytes::new(),
    };
    let mut account = automatic_account(Protocol::Venus);
    account.position.debts = vec![
        (fixture_address(11), U256::from(4000), 4000.0),
        (VAI, U256::from(1000), 1000.0),
    ];
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::Block(100),
        None,
        42,
        &mut TrialCache::vai(),
    )
    .await;
    assert!(records.iter().all(|r| r.error.is_none()), "{records:?}");
    assert_eq!(records.len(), 3);
    assert!(
        records
            .iter()
            .all(|r| r.debt == VAI && r.profit_usd.is_some())
    );
    let mut sizes: Vec<_> = records.iter().map(|r| r.repay.to::<u64>()).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [125, 250, 500]);
    assert_eq!(trace.lock().unwrap().simulations.len(), 3);
}
