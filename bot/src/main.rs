use anyhow::{Context, Result, ensure};
use bot::{
    abi::Contracts,
    config::{Config, PUBLIC_RPC_URLS},
    log::Logger,
    rpc::{Head, Rpc, RpcError, subscribe},
};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{self, Instant};

const WS_URL: &str = "wss://bsc-rpc.publicnode.com";
const PUBLIC_NAMES: [&str; 3] = ["publicnode", "48 Club", "BlockRazor"];
const WS_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Check the environment for BSC dry-run monitoring.
    Doctor {
        /// Monitor block subscriptions and log queries continuously.
        #[arg(long)]
        soak: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let Cli {
        command: Command::Doctor { soak: run_soak },
    } = Cli::parse();
    let config = Config::load()?;
    let logger = Logger::new(
        &config.log_dir,
        config.archive_rpc_url.iter().cloned().collect(),
    );
    let public = PUBLIC_NAMES
        .into_iter()
        .zip(PUBLIC_RPC_URLS.map(|url| Rpc::public(vec![url.to_owned()], logger.clone())));
    if run_soak {
        let rpc = public.into_iter().next().unwrap().1;
        soak(&rpc, &logger).await;
        return Ok(());
    }
    let public: Vec<_> = public.collect();
    doctor(&config, &logger, &public).await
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

#[derive(Default)]
struct SoakCounts {
    disconnects: u64,
    missing_blocks: u64,
    limits: u64,
    log_errors: u64,
    invalid_headers: u64,
}

async fn soak(rpc: &Rpc, logger: &Logger) {
    let counts = RefCell::new(SoakCounts::default());
    let hour = Duration::from_secs(3600);
    let summary = async {
        let mut hourly = time::interval_at(Instant::now() + hour, hour);
        loop {
            hourly.tick().await;
            let counts = counts.take();
            let input = json!({
                "disconnects": counts.disconnects,
                "missing_blocks": counts.missing_blocks,
                "limits": counts.limits,
                "get_logs_errors": counts.log_errors,
                "invalid_headers": counts.invalid_headers,
            });
            println!("soak hourly summary {input}");
            logger.log("doctor", "soak_hourly", input, None);
        }
    };
    logger.log("doctor", "soak_start", json!({}), None);
    tokio::join!(summary, monitor(rpc, logger, &counts));
}

async fn monitor(rpc: &Rpc, logger: &Logger, counts: &RefCell<SoakCounts>) {
    let mut backoff = Duration::from_secs(1);
    let mut last = None::<u64>;
    loop {
        let disconnect = {
            let heads = subscribe(WS_URL, "newHeads");
            tokio::pin!(heads);
            loop {
                let value = match time::timeout(WS_TIMEOUT, heads.next()).await {
                    Ok(Some(Ok(value))) => value,
                    Ok(Some(Err(error))) => break error,
                    Ok(None) => break anyhow::anyhow!("subscription ended"),
                    Err(_) => break anyhow::anyhow!("subscription idle for 10 seconds"),
                };
                let head = match parse_head(&value) {
                    Ok(head) => head,
                    Err(error) => {
                        counts.borrow_mut().invalid_headers += 1;
                        logger.log("doctor", "soak_head", json!({}), Some(&error.to_string()));
                        continue;
                    }
                };
                backoff = Duration::from_secs(1);
                if let Some(previous) = last {
                    counts.borrow_mut().missing_blocks +=
                        head.number.saturating_sub(previous.saturating_add(1));
                }
                last = Some(last.map_or(head.number, |previous| previous.max(head.number)));
                let input = json!({"blockHash": head.hash});
                let result = rpc.call("eth_getLogs", json!([input])).await;
                let error = result.err();
                if let Some(error) = &error {
                    let mut counts = counts.borrow_mut();
                    counts.log_errors += 1;
                    counts.limits += u64::from(matches!(error, RpcError::Rate | RpcError::Range));
                }
                logger.log(
                    "doctor",
                    "soak_get_logs",
                    input,
                    error.as_ref().map(ToString::to_string).as_deref(),
                );
            }
        };
        {
            let mut counts = counts.borrow_mut();
            counts.disconnects += 1;
            counts.limits += u64::from(matches!(
                disconnect.downcast_ref::<RpcError>(),
                Some(RpcError::Rate | RpcError::Range)
            ));
        }
        logger.log(
            "doctor",
            "soak_disconnect",
            json!({"retry_seconds": backoff.as_secs()}),
            Some(&disconnect.to_string()),
        );
        time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}
