use alloy::primitives::Address;
use bot::{
    abi::Contracts,
    borrowers::{Account, load_accounts},
    config::REPO_ROOT,
    log::Logger,
    rpc::Rpc,
    store::Protocol,
    trial::{At, TrialCache, best, trial},
};
use serde_json::json;
use std::path::Path;

mod common;
use common::{fixed, fixture, matching_fixture};

async fn setup() -> (Rpc, Contracts) {
    let url = std::env::var("BSC_ARCHIVE_RPC_URL").expect("BSC_ARCHIVE_RPC_URL is required");
    let logs = Path::new(REPO_ROOT).join("state/logs");
    let rpc = Rpc::archive(url.clone(), Logger::new(&logs, vec![url]));
    let contracts = Contracts::load(&rpc, &Path::new(REPO_ROOT).join("out"))
        .await
        .unwrap();
    (rpc, contracts)
}

#[tokio::test]
#[ignore = "requires NodeReal archive and Foundry artifacts"]
async fn previous_block() {
    let (rpc, contracts) = setup().await;
    let mut cache = TrialCache::default();
    let mut failures = Vec::new();
    println!(
        "protocol | case | fixed net USD | automatic net USD | automatic debt | automatic collateral | automatic repay"
    );
    for (protocol, eligible_count, positive_count) in
        [(Protocol::Venus, 10, 6), (Protocol::Aave, 3, 3)]
    {
        let rows = fixture("cases", protocol);
        let reports = fixture("reports", protocol);
        let mut eligible = 0;
        let mut positive = 0;
        for report in reports.iter().filter(|r| r["eligible"] == true) {
            eligible += 1;
            let index = report["caseIndex"].as_u64().unwrap() as usize;
            let row = &rows[index];
            matching_fixture(row, report);
            let borrower = row["borrower"]
                .as_str()
                .unwrap()
                .parse::<Address>()
                .unwrap();
            let block = row["block"].as_u64().unwrap() - 1;
            let account = match load_accounts(&rpc, protocol, &[borrower], block)
                .await
                .pop()
                .unwrap()
            {
                Ok(account) => account,
                Err((_, error)) => {
                    failures.push(format!("{protocol:?} case {index}, account: {error}"));
                    continue;
                }
            };
            if account.health >= 1.0 || !account.health.is_finite() {
                failures.push(format!(
                    "{protocol:?} case {index}, health: {}",
                    account.health
                ));
            }
            let records = trial(
                &rpc,
                &contracts,
                &account,
                At::Block(block),
                Some(fixed(row)),
                0,
                &mut cache,
            )
            .await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].state_block, block);
            let net = best(&records).and_then(|record| record.net_usd);
            let is_positive = net.is_some_and(|usd| usd > 0.0);
            positive += usize::from(is_positive);
            let expected = report["success"] == true && report["netUsd"].as_i64().unwrap() > 0;
            if is_positive != expected {
                failures.push(format!(
                    "{protocol:?} case {index}, expected positive={expected}: {:?}",
                    records[0]
                ));
            }

            let automatic = trial(
                &rpc,
                &contracts,
                &account,
                At::Block(block),
                None,
                0,
                &mut cache,
            )
            .await;
            if let Some(record) = best(&automatic) {
                println!(
                    "{protocol:?} | {index} | {net:?} | {:?} | {} | {} | {}",
                    record.net_usd, record.debt, record.collateral, record.repay
                );
            } else {
                let errors = automatic
                    .iter()
                    .filter_map(|record| record.error.as_deref())
                    .collect::<Vec<_>>();
                println!("{protocol:?} | {index} | {net:?} | unavailable {errors:?} | | |");
            }
        }
        assert_eq!(eligible, eligible_count);
        if positive != positive_count {
            failures.push(format!(
                "{protocol:?} profitable count: {positive}, expected {positive_count}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
#[ignore = "requires NodeReal archive and Foundry artifacts"]
async fn before_winner_transaction() {
    let (rpc, contracts) = setup().await;
    let mut cache = TrialCache::default();
    let mut failures = Vec::new();
    // Two report-positive cases per protocol that were ineligible at B−1.
    for (protocol, indices) in [(Protocol::Venus, [15, 22]), (Protocol::Aave, [0, 3])] {
        let rows = fixture("cases", protocol);
        let reports = fixture("reports", protocol);
        for index in indices {
            let row = &rows[index];
            let report = reports.iter().find(|r| r["caseIndex"] == index).unwrap();
            matching_fixture(row, report);
            assert_eq!(report["eligible"], false);
            assert_eq!(report["atTxSuccess"], true);
            assert!(report["atTxNetUsd"].as_i64().unwrap() > 0);
            let block = row["block"].as_u64().unwrap();
            let receipt = rpc
                .call("eth_getTransactionReceipt", json!([row["txHash"]]))
                .await
                .unwrap();
            let hex = |key: &str| {
                u64::from_str_radix(
                    receipt[key].as_str().unwrap().strip_prefix("0x").unwrap(),
                    16,
                )
                .unwrap()
            };
            assert_eq!(hex("blockNumber"), block);
            let tx_index = hex("transactionIndex");
            let account = Account {
                protocol,
                borrower: row["borrower"].as_str().unwrap().parse().unwrap(),
                health: f64::NAN,
                debt_usd: f64::NAN,
                position: Default::default(),
            };
            let records = trial(
                &rpc,
                &contracts,
                &account,
                At::MidBlock { block, tx_index },
                Some(fixed(row)),
                0,
                &mut cache,
            )
            .await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].state_block, block);
            if !best(&records)
                .and_then(|record| record.net_usd)
                .is_some_and(|usd| usd > 0.0)
            {
                failures.push(format!(
                    "{protocol:?} case {index}, block {block} tx {tx_index}: {:?}",
                    records[0]
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
