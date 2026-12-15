use alloy::primitives::U256;
use bot::{config::REPO_ROOT, store::Protocol, trial::FixedInputs};
use serde_json::Value;
use std::path::Path;

pub fn fixture(kind: &str, protocol: Protocol) -> Vec<Value> {
    let name = match protocol {
        Protocol::Venus => "venus",
        Protocol::Aave => "aave",
    };
    let path = Path::new(REPO_ROOT)
        .join("verification")
        .join(kind)
        .join(format!("{name}.json"));
    let value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    value["cases"].as_array().unwrap().clone()
}

pub fn fixed(row: &Value) -> FixedInputs {
    let field = |key: &str| row[key].as_str().unwrap();
    FixedInputs {
        repay: U256::from_str_radix(field("repayAmount"), 10).unwrap(),
        debt: field("debtMarket").parse().unwrap(),
        collateral: field("collateralMarket").parse().unwrap(),
        path: field("path").parse().unwrap(),
        gas_price: field("gasPrice").parse().unwrap(),
    }
}

pub fn matching_fixture(row: &Value, report: &Value) {
    assert_eq!(row["txHash"], report["txHash"]);
    assert_eq!(row["borrower"], report["borrower"]);
    assert_eq!(row["block"], report["blockNumber"]);
    assert_eq!(row["eligible"], report["eligible"]);
}
