//! Run explicitly with an archive endpoint and prebuilt Foundry artifacts.
use alloy::{
    primitives::{Address, Bytes, U256},
    sol_types::SolCall,
};
use anyhow::{Context, Result};
use bot::{
    rpc::Rpc,
    send::{Limits, Sender, Status, Submitted},
    stats,
    store::{Protocol, Store},
};
use serde_json::json;

mod common;
#[path = "common/fork.rs"]
mod fork;
use common::fixed;
use fork::{Fixture, prepare, quantity, select};

#[tokio::test]
#[ignore = "requires NodeReal archive, Anvil and Foundry artifacts"]
async fn fork_send() -> Result<()> {
    for protocol in [Protocol::Venus, Protocol::Aave] {
        let Fixture {
            child: _child,
            dir,
            rpc,
            url,
            key,
            target,
            other,
            receiver,
            candidate,
        } = prepare(protocol, false).await?;
        assert_eq!(target, other);
        let db = dir.join("bot.sqlite");
        let token = Address::from_slice(&candidate.path[candidate.path.len() - 20..]);
        let before = balance(&rpc, token, receiver).await?;
        let sender = Sender::fork(
            &url,
            key,
            target,
            target,
            &db,
            &dir.join("STOP"),
            Limits {
                cooldown_ms: 0,
                ..Default::default()
            },
        )
        .await?;
        let head = quantity(&rpc, "eth_blockNumber").await?;
        let Submitted::Sent { id, .. } = sender.submit(candidate.clone(), head).await? else {
            anyhow::bail!("first send skipped")
        };
        assert_eq!(sender.settle(id).await?, Status::Success);
        let conn =
            rusqlite::Connection::open_with_flags(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let profit = conn
            .query_row("SELECT profit FROM sends WHERE id=?", [id], |r| {
                r.get::<_, String>(0)
            })?
            .parse::<U256>()?;
        assert!(profit > U256::ZERO);
        assert_eq!(balance(&rpc, token, receiver).await? - before, profit);
        let head = quantity(&rpc, "eth_blockNumber").await?;
        let Submitted::Sent { id, .. } = sender.submit(candidate, head).await? else {
            anyhow::bail!("repeat skipped")
        };
        assert_eq!(sender.settle(id).await?, Status::Reverted);
        assert!(
            conn.query_row("SELECT failed_gas_usd FROM sends WHERE id=?", [id], |r| r
                .get::<_, f64>(
                0
            ))? > 0.
        );
        assert_eq!(
            stats::health(&Store::open_readonly(&db)?, stats::now_ms())?
                .send
                .consecutive_failures,
            1
        );
    }
    Ok(())
}

alloy::sol! {function balanceOf(address account) external view returns(uint256);}
async fn balance(rpc: &Rpc, token: Address, account: Address) -> Result<U256> {
    let data = Bytes::from(balanceOfCall { account }.abi_encode());
    let v = rpc
        .call("eth_call", json!([{"to":token,"data":data},"latest"]))
        .await?;
    Ok(v.as_str().context("balance result")?.parse()?)
}

#[test]
fn both_protocols_have_profitable_fixtures() -> Result<()> {
    for p in [Protocol::Venus, Protocol::Aave] {
        assert!(fixed(&select(p)?).path.len() >= 43)
    }
    Ok(())
}
