use crate::{WS_TIMEOUT, WS_URL, parse_head};
use bot::{
    log::Logger,
    rpc::{Head, LAG_RETRY_DELAY, Rpc, RpcError, subscribe},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::{Value, json};
use std::{cell::RefCell, collections::BTreeMap, future::Future, time::Duration};
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};

#[derive(Default)]
struct SoakStats {
    last_block: Option<u64>,
    hour: Hour,
}

#[derive(Default)]
struct Hour {
    heads: u64,
    missing_blocks: u64,
    max_receive_lag_ms: Option<i128>,
    disconnects: u64,
    limits: u64,
    invalid_headers: u64,
    websocket_failure_categories: BTreeMap<&'static str, u64>,
    probes: BTreeMap<&'static str, BTreeMap<&'static str, ProbeStats>>,
}

#[derive(Default)]
struct ProbeStats {
    ok: u64,
    first_try_failures: u64,
    failures_after_retry: u64,
    failure_categories: BTreeMap<&'static str, u64>,
    latencies: Vec<Duration>,
    retry_latencies: Vec<Duration>,
}

impl SoakStats {
    fn head(&mut self, head: &Head) -> Option<(u64, u64)> {
        self.hour.heads += 1;
        let lag = i128::from(head.received_ms) - i128::from(head.block_time_ms);
        self.hour.max_receive_lag_ms =
            Some(self.hour.max_receive_lag_ms.map_or(lag, |max| max.max(lag)));
        let previous = self.last_block.unwrap_or(head.number);
        self.last_block = Some(previous.max(head.number));
        let first_missing = previous.saturating_add(1);
        if head.number > first_missing {
            self.hour.missing_blocks += head.number - first_missing;
            return Some((first_missing, head.number - 1));
        }
        None
    }

    fn disconnect(&mut self, error: Option<&RpcError>) {
        self.hour.disconnects += 1;
        self.hour.limits += u64::from(matches!(error, Some(RpcError::Rate | RpcError::Range)));
        let category = error.map_or("transport", RpcError::category);
        *self
            .hour
            .websocket_failure_categories
            .entry(category)
            .or_default() += 1;
    }

    fn probe(
        &mut self,
        endpoint: &'static str,
        method: &'static str,
        retry: bool,
        result: &Result<(), RpcError>,
        duration: Duration,
    ) {
        let stats = self
            .hour
            .probes
            .entry(endpoint)
            .or_default()
            .entry(method)
            .or_default();
        if retry {
            stats.retry_latencies.push(duration);
        } else {
            stats.latencies.push(duration);
        }
        match result {
            Ok(()) => stats.ok += 1,
            Err(error) => {
                *stats
                    .failure_categories
                    .entry(error.category())
                    .or_default() += 1;
                self.hour.limits += u64::from(matches!(error, RpcError::Rate | RpcError::Range));
                if retry {
                    stats.failures_after_retry += 1;
                } else {
                    stats.first_try_failures += 1;
                }
            }
        }
    }

    fn take_summary(&mut self) -> Value {
        let hour = std::mem::take(&mut self.hour);
        let mut get_logs_ok = 0;
        let mut get_logs_errors = 0;
        let mut probes = json!({});
        for (endpoint, methods) in hour.probes {
            for (method, mut stats) in methods {
                if method == "eth_getLogs" {
                    get_logs_ok += stats.ok;
                    get_logs_errors += stats.failures_after_retry;
                }
                probes[endpoint][method] = json!({
                    "ok": stats.ok,
                    "first_try_failures": stats.first_try_failures,
                    "failures_after_retry": stats.failures_after_retry,
                    "failure_categories": stats.failure_categories,
                    "median_latency_ms": median_ms(&mut stats.latencies),
                    "median_retry_latency_ms": median_ms(&mut stats.retry_latencies),
                });
            }
        }
        json!({
            "heads": hour.heads,
            "last_block": self.last_block,
            "max_receive_lag_ms": hour.max_receive_lag_ms,
            "disconnects": hour.disconnects,
            "missing_blocks": hour.missing_blocks,
            "limits": hour.limits,
            "get_logs_ok": get_logs_ok,
            "get_logs_errors": get_logs_errors,
            "invalid_headers": hour.invalid_headers,
            "websocket_failure_categories": hour.websocket_failure_categories,
            "probes": probes,
        })
    }
}

fn median_ms(samples: &mut [Duration]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable();
    let len = samples.len();
    let lower = samples[(len - 1) / 2].as_secs_f64();
    let upper = samples[len / 2].as_secs_f64();
    Some((lower + upper) * 500.0)
}

pub async fn run(public: &[(&'static str, Rpc)], logger: &Logger) {
    let stats = RefCell::new(SoakStats::default());
    let (send, receive) = mpsc::unbounded_channel();
    let hour = Duration::from_secs(3600);
    let summary = async {
        let mut hourly = time::interval_at(Instant::now() + hour, hour);
        loop {
            hourly.tick().await;
            let input = stats.borrow_mut().take_summary();
            println!("soak hourly summary {input}");
            logger.log("doctor", "soak_hourly", input, None);
        }
    };
    logger.log("doctor", "soak_start", json!({}), None);
    tokio::join!(
        summary,
        monitor(logger, &stats, send),
        probe_heads(public, receive, |endpoint, rpc, method, number, params| {
            probe(rpc, &stats, endpoint, method, number, params)
        })
    );
}

async fn monitor(logger: &Logger, stats: &RefCell<SoakStats>, send: mpsc::UnboundedSender<u64>) {
    let mut backoff = Duration::from_secs(1);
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
                        stats.borrow_mut().hour.invalid_headers += 1;
                        logger.log("doctor", "soak_head", json!({}), Some(&error.to_string()));
                        continue;
                    }
                };
                backoff = Duration::from_secs(1);
                if let Some((from, to)) = stats.borrow_mut().head(&head) {
                    logger.log(
                        "doctor",
                        "soak_gap",
                        json!({"from": from, "to": to}),
                        Some("missing blocks"),
                    );
                }
                if send.send(head.number).is_err() {
                    return;
                }
            }
        };
        let error = disconnect.downcast_ref::<RpcError>();
        stats.borrow_mut().disconnect(error);
        logger.log(
            "doctor",
            "soak_disconnect",
            json!({"retry_seconds": backoff.as_secs(), "category": error.map_or("transport", RpcError::category)}),
            Some(&format!("{disconnect:#}")),
        );
        time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

fn probe_requests(number: u64) -> [(&'static str, Value); 2] {
    let block = format!("0x{number:x}");
    [
        (
            "eth_getLogs",
            json!([{"fromBlock": block, "toBlock": block}]),
        ),
        // Read WBNB decimals to exercise historical eth_call at the same height.
        (
            "eth_call",
            json!([{"to": "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c", "data": "0x313ce567"}, block]),
        ),
    ]
}

async fn probe_heads<'a, T, F: Future<Output = ()>>(
    public: &'a [(&'static str, T)],
    mut receive: mpsc::UnboundedReceiver<u64>,
    run_probe: impl Fn(&'static str, &'a T, &'static str, u64, Value) -> F,
) {
    let mut pending = FuturesUnordered::new();
    loop {
        tokio::select! {
            number = receive.recv() => {
                let Some(number) = number else { break };
                let requests = probe_requests(number);
                for (endpoint, rpc) in public {
                    for (method, params) in requests.clone() {
                        pending.push(run_probe(endpoint, rpc, method, number, params));
                    }
                }
            }
            Some(()) = pending.next() => {}
        }
    }
    while pending.next().await.is_some() {}
}

async fn probe(
    rpc: &Rpc,
    stats: &RefCell<SoakStats>,
    endpoint: &'static str,
    method: &'static str,
    number: u64,
    params: Value,
) {
    retry_probe(async |retry| {
        let input = json!({"endpoint": endpoint, "block": number, "retry": retry});
        let (result, duration) = rpc.probe(method, &params, input).await;
        stats
            .borrow_mut()
            .probe(endpoint, method, retry, &result, duration);
        result.is_ok()
    })
    .await;
}

async fn retry_probe(mut attempt: impl AsyncFnMut(bool) -> bool) {
    if !attempt(false).await {
        time::sleep(LAG_RETRY_DELAY).await;
        attempt(true).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_stats_keep_height_across_hour_and_disconnect_and_report_gaps() {
        let mut stats = SoakStats::default();
        let head = |number, received_ms| Head {
            number,
            hash: Default::default(),
            block_time_ms: 100,
            received_ms,
        };
        assert_eq!(stats.head(&head(8, 120)), None);
        stats.disconnect(Some(&RpcError::Transport));
        let first = stats.take_summary();
        assert_eq!(first["heads"], 1);
        assert_eq!(first["last_block"], 8);
        assert_eq!(first["missing_blocks"], 0);
        assert_eq!(first["disconnects"], 1);
        assert_eq!(first["max_receive_lag_ms"], 20);

        assert_eq!(stats.head(&head(12, 155)), Some((9, 11)));
        assert_eq!(stats.head(&head(10, 90)), None);
        assert_eq!(stats.head(&head(13, 110)), None);
        let second = stats.take_summary();
        assert_eq!(second["heads"], 3);
        assert_eq!(second["last_block"], 13);
        assert_eq!(second["missing_blocks"], 3);
        assert_eq!(second["disconnects"], 0);
        assert_eq!(second["max_receive_lag_ms"], 55);
        assert_eq!(stats.take_summary()["last_block"], 13);
    }

    #[test]
    fn probe_stats_count_retries_categories_and_latency_by_endpoint_and_method() {
        let mut stats = SoakStats::default();
        let lag = Err(RpcError::Lagging);
        let rate = Err(RpcError::Rate);
        let ok = Ok(());
        for (endpoint, method, retry, result, ms) in [
            ("publicnode", "eth_getLogs", false, &lag, 10),
            ("publicnode", "eth_getLogs", true, &ok, 40),
            ("publicnode", "eth_getLogs", false, &rate, 30),
            ("publicnode", "eth_getLogs", true, &rate, 50),
            ("publicnode", "eth_call", false, &ok, 10),
            ("BlockRazor", "eth_getLogs", false, &ok, 20),
        ] {
            stats.probe(endpoint, method, retry, result, Duration::from_millis(ms));
        }
        let summary = stats.take_summary();
        assert_eq!(summary["get_logs_ok"], 2);
        let logs = &summary["probes"]["publicnode"]["eth_getLogs"];
        assert_eq!(logs["first_try_failures"], 2);
        assert_eq!(logs["failures_after_retry"], 1);
        assert_eq!(logs["median_latency_ms"], 20.0);
        assert_eq!(logs["median_retry_latency_ms"], 45.0);
        assert_eq!(logs["failure_categories"]["lagging"], 1);
        assert_eq!(logs["failure_categories"]["rate"], 2);
        assert_eq!(summary["probes"]["BlockRazor"]["eth_getLogs"]["ok"], 1);
        assert_eq!(summary["probes"]["publicnode"]["eth_call"]["ok"], 1);
    }

    #[tokio::test]
    async fn slow_probe_does_not_block_other_endpoints_or_the_next_head() {
        let public = [("BlockRazor", ()), ("48 Club", ()), ("publicnode", ())];
        let (heads, receive) = mpsc::unbounded_channel();
        let (started, mut calls) = mpsc::unbounded_channel();
        let release = tokio::sync::Notify::new();
        let worker = probe_heads(&public, receive, |endpoint, _, method, number, _| {
            let release = &release;
            let started = &started;
            async move {
                started.send((number, endpoint, method)).unwrap();
                if (number, endpoint, method) == (8, "BlockRazor", "eth_getLogs") {
                    release.notified().await;
                }
            }
        });
        let verify = async {
            heads.send(8).unwrap();
            heads.send(9).unwrap();
            drop(heads);
            let mut actual = Vec::new();
            for _ in 0..12 {
                actual.push(calls.recv().await.unwrap());
            }
            let mut expected = Vec::new();
            for number in [8, 9] {
                for (endpoint, _) in public {
                    for method in ["eth_getLogs", "eth_call"] {
                        expected.push((number, endpoint, method));
                    }
                }
            }
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected);
            release.notify_one();
        };
        time::timeout(Duration::from_secs(2), async {
            tokio::join!(worker, verify)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_failed_probe_gets_one_delayed_retry_and_a_success_gets_none() {
        let start = Instant::now();
        let mut attempts = Vec::new();
        retry_probe(async |retry| {
            attempts.push((retry, start.elapsed()));
            false
        })
        .await;
        assert_eq!(attempts.len(), 2);
        assert!(!attempts[0].0);
        assert!(attempts[1].0);
        assert!(attempts[1].1 - attempts[0].1 >= Duration::from_millis(200));

        let mut attempts = Vec::new();
        retry_probe(async |retry| {
            attempts.push(retry);
            true
        })
        .await;
        assert_eq!(attempts, [false]);
    }

    #[test]
    fn probes_pin_get_logs_and_eth_call_to_the_notified_block_number() {
        let [logs, call] = probe_requests(56);
        assert_eq!(
            logs,
            (
                "eth_getLogs",
                json!([{"fromBlock":"0x38", "toBlock":"0x38"}])
            )
        );
        assert_eq!(call.0, "eth_call");
        assert_eq!(call.1[1], "0x38");
    }
}
