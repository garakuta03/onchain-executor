use anyhow::{Context, Result, ensure};
use bot::{
    abi::Contracts,
    borrowers,
    config::{Config, DEFAULT_MCP_PORT, PUBLIC_RPC_NAMES, PUBLIC_RPC_URLS, REPO_ROOT, WS_URL},
    log::Logger,
    mcp,
    rpc::{Head, Rpc, subscribe},
    stats,
    store::{Protocol, Store},
};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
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
    /// Snapshot the running SQLite database.
    Backup,
    /// Refuse deployments with an unresolved send.
    CheckSends,
    /// Print the latest block timing row ID for deployment health checks.
    BlockRow,
    /// Export seven CSV files for an inclusive range of JST dates.
    ExportData {
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
        #[arg(long)]
        out: std::path::PathBuf,
    },
    /// Export send decisions for a JST calendar year as CSV.
    ExportSends {
        #[arg(long)]
        year: u16,
        #[arg(long)]
        out: Option<std::path::PathBuf>,
        #[arg(long)]
        live_only: bool,
        #[arg(long)]
        include_shadow: bool,
    },
    /// Export monthly send totals for a JST calendar year as CSV.
    ExportMonthly {
        #[arg(long)]
        year: u16,
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    /// Arm live sending for 1 to 72 hours.
    SendArm {
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=72))]
        hours: u64,
    },
    /// Immediately revoke live sending.
    SendDisarm,
    /// Clear the consecutive revert count. UTC gas losses remain.
    SendReset,
    /// Compare the unresolved nonce with the chain before releasing.
    SendRelease {
        #[arg(long)]
        confirm: bool,
    },
    /// Accept a forward nonce gap after checking external signer activity.
    SendRebaseline {
        #[arg(long)]
        signer: alloy::primitives::Address,
        #[arg(long)]
        confirm: bool,
    },
    /// Build or resume the Venus and Aave borrower lists.
    Backfill,
    /// Watch new BSC blocks and simulate liquidations.
    Run,
    /// 読み取り専用の監視画面を 127.0.0.1 で開く。
    Dashboard {
        #[arg(long, default_value_t = 8788)]
        port: u16,
    },
    /// Serve read-only bot statistics on loopback.
    Mcp {
        #[arg(long, default_value_t = DEFAULT_MCP_PORT)]
        port: u16,
    },
    /// Print daily liquidation and miss summaries.
    Report {
        /// First JST date (YYYY-MM-DD), inclusive.
        #[arg(long)]
        from: Option<String>,
        /// Last JST date (YYYY-MM-DD), inclusive. Defaults to today.
        #[arg(long)]
        to: Option<String>,
    },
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
    let state = Path::new(REPO_ROOT).join("state");
    use stats::export::{Report, export};
    let command = match command {
        Command::Backup => {
            println!("{}", bot::backup::backup(&state)?.display());
            return Ok(());
        }
        Command::CheckSends => {
            let store = Store::open_readonly(state.join("bot.sqlite"))?;
            ensure!(
                store.unresolved_send()?.is_none(),
                "pending or unknown send"
            );
            return Ok(());
        }
        Command::BlockRow => {
            println!(
                "{}",
                Store::open_readonly(state.join("bot.sqlite"))?.block_row()?
            );
            return Ok(());
        }
        Command::ExportData { from, to, out } => {
            return stats::export::data(&state.join("bot.sqlite"), &from, &to, &out);
        }
        Command::ExportSends {
            year,
            out,
            live_only,
            include_shadow,
        } => {
            return export(
                &state.join("bot.sqlite"),
                year,
                out.as_deref(),
                Report::Sends {
                    live_only,
                    include_shadow,
                },
            );
        }
        Command::ExportMonthly { year, out } => {
            return export(
                &state.join("bot.sqlite"),
                year,
                out.as_deref(),
                Report::Monthly,
            );
        }
        Command::SendArm { hours } => {
            println!("Armed until Unix ms {}", bot::send::arm(&state, hours)?);
            return Ok(());
        }
        Command::SendDisarm => return bot::send::disarm(&state),
        Command::Dashboard { port } => {
            return bot::dashboard::serve(state.join("bot.sqlite"), port).await;
        }
        Command::Mcp { port } => {
            let result = mcp::serve(state.join("bot.sqlite"), port).await;
            if let Err(error) = &result {
                Logger::new(&state.join("logs"), Vec::new()).log(
                    "mcp",
                    "serve",
                    json!({"port": port}),
                    Some(&error.to_string()),
                );
            }
            return result;
        }
        Command::Report { from, to } => return owner_report(&state, from, to),

        Command::SendReset => return Store::open(state.join("bot.sqlite"))?.reset_failures(),
        Command::SendRebaseline { signer, confirm } => {
            let store = Store::open(state.join("bot.sqlite"))?;
            return bot::send::rebaseline(&store, signer, confirm).await;
        }
        Command::SendRelease { confirm } => {
            let store = Store::open(state.join("bot.sqlite"))?;
            let (id, signer, nonce) = store.unresolved_send()?.context("no unresolved send")?;
            let chain = if store.is_live_send(id)? {
                return bot::send::release_live(&store, confirm).await;
            } else {
                let rpc = Rpc::public(
                    PUBLIC_RPC_URLS.map(String::from).to_vec(),
                    Logger::new(&state.join("logs"), vec![]),
                );
                let result = rpc
                    .call("eth_getTransactionCount", json!([signer, "latest"]))
                    .await
                    .map_err(|_| anyhow::anyhow!("public nonce lookup failed"))?;
                u64::from_str_radix(
                    result
                        .as_str()
                        .and_then(|s| s.strip_prefix("0x"))
                        .context("invalid chain nonce")?,
                    16,
                )?
            };
            println!("Send {id}, stored nonce {nonce}, chain nonce {chain}");
            ensure!(confirm, "review the nonces and pass --confirm to release");
            return store.release_send(id);
        }
        Command::Run => return bot::watch::run(Config::load_for_run()?).await,
        other => other,
    };
    let config = Config::load()?;
    let logger = Logger::new(
        &config.log_dir,
        config.archive_rpc_url.iter().cloned().collect(),
    );
    let run_soak = match command {
        Command::Backfill => return backfill(&config, &logger).await,
        Command::Doctor { soak } => soak,
        _ => unreachable!(),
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

fn owner_report(state: &Path, from: Option<String>, to: Option<String>) -> Result<()> {
    let to = to.unwrap_or_else(|| stats::jst_day(stats::now_ms()));
    let from = from.as_deref().unwrap_or(&to);
    let result = (|| {
        let store = Store::open_readonly(state.join("bot.sqlite"))?;
        let health = stats::health(&store, stats::now_ms())?;
        println!("Liquidation intake");
        println!(
            "  Cursor lag {} blocks | Pending {} | Oldest Pending age {} ms | Archive calls this UTC month {}",
            health
                .liquidation_cursor_lag_blocks
                .map_or("unavailable".into(), |n| n.to_string()),
            health.pending_liquidation_events,
            health
                .oldest_pending_liquidation_age_ms
                .map_or("unavailable".into(), |n| n.to_string()),
            health.month_to_date_archive_calls,
        );
        match health.nodereal_usage {
            Some(usage) => println!(
                "  NodeReal this UTC month | {} CU used | {} CU remaining | fetched at {} (Unix ms)",
                usage.used_cu, usage.remaining_cu, usage.fetched_at_ms
            ),
            None => println!("  NodeReal this UTC month | unavailable"),
        }
        let (daily, misses) = stats::report(&store, from, &to)?;
        println!("Daily summary ({from} through {to}, JST)");
        if daily.rows.is_empty() {
            println!("  No opportunities or liquidation events.");
        }
        for row in daily.rows {
            println!(
                "  {} {} | {} opportunities across {} borrowers, {} closed without liquidation, {} unknown outcomes | {} events, {} liquidated borrowers, {} transactions",
                row.day,
                row.protocol,
                row.opportunities,
                row.opportunity_borrowers,
                row.closed_without_liquidation,
                row.unknown_outcome,
                row.events,
                row.borrowers,
                row.transactions
            );
            println!(
                "    Simulated profit on liquidated opportunities USD {:.2} | Matched live USD {:.2} | Winner gas USD {:.2}",
                row.simulated_profit_on_liquidated_opportunities_usd,
                row.live_matched_profit_usd,
                row.live_winner_gas_profit_usd
            );
            println!(
                "    Profitable by simulation but never liquidated {} borrowers, USD {:.2}",
                row.profitable_never_liquidated_borrowers, row.profitable_never_liquidated_usd,
            );
            print_replays("    ", row.after_the_fact_profit_usd, &row.replays);
            for (class, count) in row.classes {
                println!("    {class} {count}");
            }
            for (class, count) in row.received_classes {
                println!("    Receipt deadline {class} {count}");
            }
        }
        println!(
            "  Gap coverage across all reasons {:.2}%",
            daily.coverage.union_ratio * 100.0
        );
        for (reason, ratio) in &daily.coverage.ratio_by_reason {
            println!(
                "    {reason} {:.2}% ({} gaps)",
                ratio * 100.0,
                daily.coverage.count_by_reason[reason]
            );
        }
        println!("Miss summary ({from} through {to}, JST)");
        if misses.reasons.is_empty() {
            println!("  No miss or failure reasons recorded.");
        }
        for (reason, count) in misses.reasons {
            println!("  {reason} {count}");
        }
        print_replays("  ", misses.after_the_fact_profit_usd, &misses.replays);
        for (label, latency) in [
            ("Receive", misses.receive_delay_ms),
            ("Judge", misses.judge_ms),
            ("Trial", misses.trial_ms),
        ] {
            if let (Some(median), Some(p95)) = (latency.median, latency.p95) {
                println!(
                    "  {label} latency median {median:.2} ms, p95 {p95:.2} ms ({} samples)",
                    latency.samples
                );
            } else {
                println!("  {label} latency unavailable (0 samples)");
            }
        }
        Ok::<_, anyhow::Error>(())
    })();
    let error = result.as_ref().err().map(ToString::to_string);
    Logger::new(&state.join("logs"), Vec::new()).log(
        "report",
        "summary",
        json!({"from": from, "to": to}),
        error.as_deref(),
    );
    result
}

fn print_replays(indent: &str, profit: f64, counts: &stats::ReplayCounts) {
    let amount = if counts.estimated == 0 {
        "unavailable".to_owned()
    } else {
        format!("USD {profit:.2}")
    };
    println!(
        "{indent}After-the-fact profit {amount} ({} estimated, {} pending, {} completed without an estimate)",
        counts.estimated, counts.pending, counts.completed_without_estimate
    );
}

async fn backfill(config: &Config, logger: &Logger) -> Result<()> {
    let url = config
        .archive_rpc_url
        .clone()
        .context("BSC_ARCHIVE_RPC_URL is missing")?;
    let db = config.state_dir.join("bot.sqlite");
    let rpc = Rpc::metered_archive(url, logger.clone(), Store::open(&db)?);
    let result = async {
        std::fs::create_dir_all(&config.state_dir)?;
        let store = Store::open(&db)?;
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
        Some(url) => match Store::open(config.state_dir.join("bot.sqlite")) {
            Ok(store) => chain_id(&Rpc::metered_archive(url.clone(), logger.clone(), store)).await,
            Err(error) => Err(error),
        },
        None => Err(anyhow::anyhow!("BSC_ARCHIVE_RPC_URL is missing")),
    };
    ok &= report(logger, "chain_id", "NodeReal", archive);

    for (name, rpc) in public {
        let result = async {
            Contracts::load(rpc, &config.out_dir)
                .await?
                .check_not_owner(rpc)
                .await?;
            Ok("Venus, Aave and VAI reverted with NotOwner".into())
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
    check_ntp("timedatectl").await
}

async fn check_ntp(program: &str) -> Result<String> {
    let output = time::timeout(
        WS_TIMEOUT,
        tokio::process::Command::new(program)
            .args(["show", "-p", "NTPSynchronized"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .context("timedatectl timed out")?;
    let output = match output {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok("timedatectl unavailable. Check NTP synchronization on the host.".into());
        }
        result => result?,
    };
    ensure!(output.status.success(), "timedatectl failed");
    ensure!(
        std::str::from_utf8(&output.stdout)?.trim() == "NTPSynchronized=yes",
        "NTP is unsynchronized"
    );
    Ok("synchronized".into())
}

#[tokio::test]
async fn doctor_reports_missing_ntp_tool_without_failing() -> Result<()> {
    assert!(
        check_ntp("/nonexistent/timedatectl")
            .await?
            .contains("host")
    );
    assert!(check_ntp("/bin/false").await.is_err());
    Ok(())
}
