use anyhow::{Context, Result, ensure};
use bot::{
    abi::Contracts,
    borrowers,
    config::{Config, PUBLIC_RPC_NAMES, PUBLIC_RPC_URLS, WS_URL},
    log::Logger,
    rpc::{Head, Rpc, subscribe},
    store::{Protocol, Store},
};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{self, Instant};

mod soak;

const WS_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Build or resume the Venus and Aave borrower lists.
    Backfill,
    /// Watch new BSC blocks and simulate liquidations.
    Run,
    /// Check the environment for BSC dry-run monitoring.
    Doctor {
        /// Monitor block subscriptions and log queries continuously.
        #[arg(long)]
        soak: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let Cli { command } = Cli::parse();
    let config = Config::load()?;
    let logger = Logger::new(
        &config.log_dir,
        config.archive_rpc_url.iter().cloned().collect(),
    );
    let run_soak = match command {
        Command::Run => return bot::watch::run(config).await,
        Command::Backfill => return backfill(&config, &logger).await,
        Command::Doctor { soak } => soak,
    };
    let public = PUBLIC_RPC_NAMES
        .into_iter()
        .zip(PUBLIC_RPC_URLS.map(|url| Rpc::public(vec![url.to_owned()], logger.clone())))
        .collect::<Vec<_>>();
    if run_soak {
        soak::run(&public, &logger).await;
        return Ok(());
    }
    doctor(&config, &logger, &public).await
}

async fn backfill(config: &Config, logger: &Logger) -> Result<()> {
    let url = config
        .archive_rpc_url
        .clone()
        .context("BSC_ARCHIVE_RPC_URL is missing")?;
    let rpc = Rpc::archive(url, logger.clone());
    let result = async {
        std::fs::create_dir_all(&config.state_dir)?;
        let store = Store::open(config.state_dir.join("bot.sqlite"))?;
        for (name, protocol) in [("Venus", Protocol::Venus), ("Aave", Protocol::Aave)] {
            println!("Backfilling {name} borrowers");
            let count = borrowers::backfill(&rpc, &store, protocol).await?;
            println!("{name} unique borrowers {count}");
            logger.log(
                "backfill",
                "protocol_complete",
                json!({"protocol": name, "borrowers": count}),
                None,
            );
        }
        Ok(())
    }
    .await;
    let usage = rpc.usage();
    let empty_chunks = rpc.empty_log_chunks();
    println!("Zero-event chunks {empty_chunks}");
    println!("Archive RPC calls by method");
    for (method, count) in &usage {
        println!("{method} {count}");
    }
    let error = result
        .as_ref()
        .err()
        .map(|error: &anyhow::Error| format!("{error:#}"));
    logger.log(
        "backfill",
        "complete",
        json!({"rpc_calls": usage, "zero_event_chunks": empty_chunks}),
        error.as_deref(),
    );
    result
}

async fn doctor(config: &Config, logger: &Logger, public: &[(&str, Rpc)]) -> Result<()> {
    let mut ok = true;
    for (name, rpc) in public {
        ok &= report(logger, "chain_id", name, chain_id(rpc).await);
    }
    let archive = match &config.archive_rpc_url {
        Some(url) => chain_id(&Rpc::archive(url.clone(), logger.clone())).await,
        None => Err(anyhow::anyhow!("BSC_ARCHIVE_RPC_URL is missing")),
    };
    ok &= report(logger, "chain_id", "NodeReal", archive);

    for (name, rpc) in public {
        let result = async {
            Contracts::load(rpc, &config.out_dir)
                .await?
                .check_not_owner(rpc)
                .await?;
            Ok("Venus and Aave reverted with NotOwner".into())
        }
        .await;
        ok &= report(logger, "state_override", name, result);
    }
    ok &= report(logger, "websocket", "publicnode", websocket_check().await);
    for (name, rpc) in public {
        ok &= report(logger, "median_rtt", name, median_rtt(rpc).await);
    }
    ok &= report(logger, "ntp", "local clock", ntp().await);
    ensure!(ok, "doctor checks failed");
    Ok(())
}

fn report(logger: &Logger, action: &str, target: &str, result: Result<String>) -> bool {
    let input = json!({"target": target, "result": result.as_ref().ok()});
    match result {
        Ok(detail) => {
            println!("OK {action} {target} ({detail})");
            logger.log("doctor", action, input, None);
            true
        }
        Err(error) => {
            let detail = format!("{error:#}");
            eprintln!("FAIL {action} {target} ({detail})");
            logger.log("doctor", action, input, Some(&detail));
            false
        }
    }
}

async fn chain_id(rpc: &Rpc) -> Result<String> {
    let id = rpc.call("eth_chainId", json!([])).await?;
    check_chain_id(id)?;
    Ok("chain ID 56".into())
}

fn check_chain_id(id: Value) -> Result<()> {
    ensure!(id == "0x38", "expected chain ID 56");
    Ok(())
}

async fn median_rtt(rpc: &Rpc) -> Result<String> {
    let mut samples = [Duration::ZERO; 20];
    let mut failure = None;
    for sample in &mut samples {
        let measurement = async {
            let (id, elapsed) = rpc.call_timed("eth_chainId", json!([])).await?;
            check_chain_id(id)?;
            Ok::<_, anyhow::Error>(elapsed)
        }
        .await;
        match measurement {
            Ok(elapsed) => *sample = elapsed,
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    samples.sort_unstable();
    let median = (samples[9] + samples[10]) / 2;
    Ok(format!(
        "{:.3} ms over 20 requests",
        median.as_secs_f64() * 1000.0
    ))
}

async fn websocket_check() -> Result<String> {
    let heads = subscribe(WS_URL, "newHeads");
    tokio::pin!(heads);
    let end = Instant::now() + WS_TIMEOUT;
    let mut count = 0;
    while let Ok(item) = time::timeout_at(end, heads.next()).await {
        parse_head(&item.context("subscription ended")??)?;
        count += 1;
    }
    ensure!(
        count >= 10,
        "received {count} block notifications in 10 seconds, expected at least 10"
    );
    Ok(format!("{count} block notifications in 10 seconds"))
}

fn parse_head(value: &Value) -> Result<Head> {
    let received_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?;
    Head::parse(value, received_ms)
}

async fn ntp() -> Result<String> {
    let output = time::timeout(
        WS_TIMEOUT,
        tokio::process::Command::new("timedatectl")
            .args(["show", "-p", "NTPSynchronized"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("timedatectl timed out")??;
    ensure!(output.status.success(), "timedatectl failed");
    ensure!(
        std::str::from_utf8(&output.stdout)?.trim() == "NTPSynchronized=yes",
        "NTP is unsynchronized"
    );
    Ok("synchronized".into())
}
