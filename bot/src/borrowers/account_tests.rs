use super::*;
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

fn fake_rpc(test: &str) -> Rpc {
    let logger = Logger::new(
        &std::env::temp_dir().join(format!("bot-accounts-{}-{test}", std::process::id())),
        vec![],
    );
    Rpc::fake(logger, |request: &Value| {
        assert_eq!(request["method"], "eth_call");
        assert_eq!(request["params"][1], "0x2a");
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
        let responses: Vec<_> = calls.into_iter().map(reply).collect();
        json!({"jsonrpc": "2.0", "id": request["id"], "result": Bytes::from(responses.abi_encode())})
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
        assert!((1..=6).contains(&used), "{protocol:?} used {used} requests");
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
    let results = load_health(&rpc, &keys, 42).await;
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
    assert_eq!(requests(&rpc) - before, 1);
}
