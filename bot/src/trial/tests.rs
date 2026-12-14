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
    };
    (
        trial(&rpc, &contracts, &account, at, Some(fixed), 42).await,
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
                    assert_eq!(params[1], "0x65");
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
                        AaveOracle::getAssetPriceCall::SELECTOR => {
                            U256::from(AAVE_USD).abi_encode()
                        }
                        TokenMetadata::decimalsCall::SELECTOR => U256::from(18).abi_encode(),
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
    };
    let records = trial(&rpc, &contracts, &account, At::Block(100), Some(fixed), 42).await;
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
