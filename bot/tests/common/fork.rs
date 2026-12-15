use super::common::{fixed, fixture, matching_fixture};
use alloy::{
    primitives::{Address, Bytes, address},
    signers::local::PrivateKeySigner,
    sol_types::SolValue,
};
use anyhow::{Context, Result, ensure};
use bot::{
    abi::Contracts,
    borrowers::load_accounts,
    config::REPO_ROOT,
    log::Logger,
    rpc::Rpc,
    send::Candidate,
    stats,
    store::Protocol,
    trial::{At, TrialCache, best, trial},
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

pub struct Fixture {
    pub child: tokio::process::Child,
    pub dir: PathBuf,
    pub rpc: Rpc,
    pub url: String,
    pub key: PrivateKeySigner,
    pub target: Address,
    pub other: Address,
    pub receiver: Address,
    pub candidate: Candidate,
}

pub async fn prepare(protocol: Protocol, both: bool) -> Result<Fixture> {
    let row = select(protocol)?;
    let block = row["block"].as_u64().unwrap() - 1;
    let dir =
        Path::new(REPO_ROOT).join(format!("bot/target/send-{protocol:?}-{}", stats::now_ms()));

    let (_child, url, rpc) = start(block, &dir).await?;
    let key = PrivateKeySigner::from_slice(TEST_KEY_SEED_HASH().as_slice())?;
    let owner = key.address();
    let receiver = Address::from_slice(
        &alloy::primitives::keccak256(format!("receiver-{protocol:?}-{}", stats::now_ms()))[12..],
    );
    rpc.call("anvil_setBalance", json!([owner, "0x16345785d8a0000"]))
        .await?;
    let target = deploy(&rpc, protocol, owner, receiver).await?;
    let other = if both {
        let other = match protocol {
            Protocol::Aave => Protocol::Venus,
            Protocol::Venus => Protocol::Aave,
        };
        deploy(&rpc, other, owner, receiver).await?
    } else {
        target
    };
    let block = quantity(&rpc, "eth_blockNumber").await?;
    let contracts = Contracts::load(&rpc, &Path::new(REPO_ROOT).join("out")).await?;
    let borrower = row["borrower"].as_str().unwrap().parse()?;
    let account = load_accounts(&rpc, protocol, &[borrower], block)
        .await
        .pop()
        .unwrap()
        .map_err(|_| anyhow::anyhow!("account lookup failed"))?;
    assert!(account.health.is_finite() && account.health < 1.);
    let mut input = fixed(&row);
    input.gas_price = quantity(&rpc, "eth_gasPrice").await?.into();
    let records = trial(
        &rpc,
        &contracts,
        &account,
        At::Block(block),
        Some(input),
        0,
        &mut TrialCache::default(),
    )
    .await;
    let candidate = Candidate::from(best(&records).context("no successful trial")?);
    assert!(candidate.gross_usd >= 25. && candidate.gas_usd < candidate.gross_usd);
    Ok(Fixture {
        child: _child,
        dir,
        rpc,
        url,
        key,
        target,
        other,
        receiver,
        candidate,
    })
}

// Not anvil's well-known key: that address carries code and activity on BSC mainnet.
#[allow(non_snake_case)]
fn TEST_KEY_SEED_HASH() -> alloy::primitives::B256 {
    alloy::primitives::keccak256(b"onchain-executor fork test signer")
}

pub fn select(protocol: Protocol) -> Result<Value> {
    let reports = fixture("reports", protocol);
    let report = reports
        .iter()
        .find(|r| {
            r["eligible"] == true
                && r["success"] == true
                && r["netUsd"].as_i64().is_some_and(|v| v > 0)
                && r["grossProfitUsd"]
                    .as_i64()
                    .is_some_and(|v| v >= 25 * 100_000_000)
        })
        .context("no profitable fixture")?;
    let row = fixture("cases", protocol)[report["caseIndex"].as_u64().unwrap() as usize].clone();
    matching_fixture(&row, report);
    Ok(row)
}

async fn start(block: u64, dir: &Path) -> Result<(tokio::process::Child, String, Rpc)> {
    let archive = std::env::var("BSC_ARCHIVE_RPC_URL")
        .ok()
        .context("archive endpoint required")?;
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let mut child = tokio::process::Command::new("anvil")
        .args([
            "--host",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--fork-url",
            &archive,
            "--fork-block-number",
            &block.to_string(),
            "--accounts",
            "1",
            "--balance",
            "0",
            "--no-storage-caching",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let url = format!("http://127.0.0.1:{port}");
    let rpc = Rpc::public(
        vec![url.clone()],
        Logger::new(&dir.join("logs"), vec![archive, url.clone()]),
    );
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            ensure!(child.try_wait()?.is_none(), "anvil exited");
            if let Ok(v) = rpc.call("web3_clientVersion", json!([])).await {
                ensure!(
                    v.as_str().is_some_and(|s| s.starts_with("anvil")),
                    "unexpected fork client"
                );
                ensure!(
                    quantity(&rpc, "eth_blockNumber").await? == block,
                    "wrong fork height"
                );
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await??;
    Ok((child, url, rpc))
}

pub async fn quantity(rpc: &Rpc, method: &str) -> Result<u64> {
    let v = rpc.call(method, json!([])).await?;
    Ok(u64::from_str_radix(
        v.as_str()
            .and_then(|s| s.strip_prefix("0x"))
            .context("invalid quantity")?,
        16,
    )?)
}

async fn deploy(
    rpc: &Rpc,
    protocol: Protocol,
    owner: Address,
    receiver: Address,
) -> Result<Address> {
    let pool = address!("6807dc923806fE8Fd134338EABCA509979a7e0cB");
    let router = address!("1b81D678ffb9C0263b24A97847620C99d213eB14");
    let (name, args) = match protocol {
        Protocol::Venus => (
            "VenusLiquidator",
            (
                owner,
                receiver,
                pool,
                router,
                address!("fD36E2c2a6789Db23113685031d7F16329158384"),
                address!("A07c5b74C9B40447a954e1466938b865b6BBea36"),
                address!("bb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c"),
            )
                .abi_encode(),
        ),
        Protocol::Aave => (
            "AaveV3Liquidator",
            (owner, receiver, pool, router, pool).abi_encode(),
        ),
    };
    let file = Path::new(REPO_ROOT).join(format!("out/{name}.sol/{name}.json"));
    let artifact: Value = serde_json::from_slice(&std::fs::read(file)?)?;
    let mut data = artifact["bytecode"]["object"]
        .as_str()
        .context("creation bytecode")?
        .parse::<Bytes>()?
        .to_vec();
    data.extend(args);
    rpc.call("anvil_impersonateAccount", json!([owner])).await?;
    let price = quantity(rpc, "eth_gasPrice").await?;
    let hash = rpc
        .call(
            "eth_sendTransaction",
            json!([{"from":owner,"data":Bytes::from(data),"gas":"0x7a1200",
                    "gasPrice":format!("{:#x}", price * 2)}]),
        )
        .await?;
    let mut receipt = Value::Null;
    for _ in 0..150 {
        receipt = rpc.call("eth_getTransactionReceipt", json!([hash])).await?;
        if !receipt.is_null() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let seen = rpc.call("eth_getTransactionByHash", json!([hash])).await?;
    let head = quantity(rpc, "eth_blockNumber").await?;
    ensure!(
        receipt["status"] == "0x1",
        "deployment failed: hash={hash} receipt={receipt} head={head} tx_found={}",
        !seen.is_null()
    );
    Ok(serde_json::from_value(receipt["contractAddress"].clone())?)
}
