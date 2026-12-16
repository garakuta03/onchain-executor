//! Block heads from two sources: the WebSocket subscription and HTTP polling.
//! Whichever delivers a height first wins; `Intake` handles them in one place.

use super::*;
use tokio::sync::mpsc;

/// Polling starts this long after the previous block's timestamp.
const POLL_AFTER_MS: u64 = 500;
const POLL_INTERVAL_MS: u64 = 40;
/// Past this age the next height is unknown, so ask for the latest block.
const POLL_LATEST_AFTER_MS: u64 = 2_000;
const POLL_LATEST_INTERVAL_MS: u64 = 500;
const POLL_TIMEOUT: Duration = Duration::from_secs(1);
const POLL_PAUSE: Duration = Duration::from_secs(60);
/// A WebSocket loss is covered while polling answered and heads arrived this recently.
const COVER_MS: u64 = 2_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Ws,
    Poll,
}

impl Source {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ws => "ws",
            Self::Poll => "poll",
        }
    }
}

enum Arrival {
    Head(Head, Source),
    PollAlive(u64),
    WsDown {
        detected_ms: u64,
        reason: String,
        retry_ms: u64,
    },
}

struct Intake {
    tracker: HeadTracker,
    sequence: u64,
    outage: Option<u64>,
    poll_alive_ms: Option<u64>,
    /// Number and block time of the last accepted head.
    last_block: Option<(u64, u64)>,
    started_ms: u64,
}

impl Intake {
    fn new(started_ms: u64) -> Self {
        Self {
            tracker: HeadTracker::default(),
            sequence: 0,
            outage: None,
            poll_alive_ms: None,
            last_block: None,
            started_ms,
        }
    }

    fn last_block(&self) -> Option<(u64, u64)> {
        self.last_block
    }

    fn accept(
        &mut self,
        runtime: &Runtime,
        arrival: Arrival,
        latest: &watch::Sender<Latest>,
        blocks: Option<&broadcast::Sender<u64>>,
    ) -> Result<()> {
        match arrival {
            Arrival::Head(head, source) => self.head(runtime, head, source, latest, blocks),
            Arrival::PollAlive(at) => {
                self.poll_alive_ms = Some(at);
                Ok(())
            }
            Arrival::WsDown {
                detected_ms,
                reason,
                retry_ms,
            } => self.ws_down(runtime, detected_ms, &reason, retry_ms),
        }
    }

    fn head(
        &mut self,
        runtime: &Runtime,
        head: Head,
        source: Source,
        latest: &watch::Sender<Latest>,
        blocks: Option<&broadcast::Sender<u64>>,
    ) -> Result<()> {
        let logger = &runtime.logger;
        // PUBLIC_RPC_URLS uses BlockRazor for polling and publicnode for WS.
        let endpoint = match source {
            Source::Poll => 0,
            Source::Ws => 2,
        };
        runtime.rpc.note_head(endpoint, head.number);
        if source == Source::Poll {
            self.poll_alive_ms = Some(head.received_ms);
        }
        let input = json!({
            "block": head.number, "hash": head.hash, "source": source.as_str(), "recv_delay_ms":
            i128::from(head.received_ms) - i128::from(head.block_time_ms),
        });
        let previous = self.tracker.last;
        match self.tracker.on_head(&head) {
            HeadEvent::Stale => {
                log(logger, "head_late", input, None);
                return Ok(());
            }
            HeadEvent::Gap { from, to } => {
                runtime.store.record_gap(
                    previous.unwrap().1,
                    head.received_ms,
                    from,
                    to,
                    "missing_heads",
                )?;
                log(
                    logger,
                    "missing_heads",
                    json!({"from": from, "to": to}),
                    None,
                );
            }
            _ => {}
        }
        if let Some(from) = self.outage.take() {
            runtime.store.record_gap(
                from,
                head.received_ms.max(from),
                None,
                None,
                "head_disconnect",
            )?;
        }
        self.sequence += 1;
        self.last_block = Some((head.number, head.block_time_ms));
        log(logger, "head", input, None);
        if self.sequence == 1 {
            runtime.start_head(&head)?;
        } else if self.sequence.is_multiple_of(4) && !runtime.warmed.get() {
            runtime.extend_warmup(head.number, head.received_ms)?;
        }
        if let Some(blocks) = blocks {
            let _ = blocks.send(head.number);
        }
        let received = head.received_ms;
        if let Some((old_sequence, old)) = latest.send_replace(Some((self.sequence, head)))
            && skipped_block(old_sequence, runtime.claimed.get())
        {
            runtime.record_skipped(&old, received)?;
        }
        Ok(())
    }

    fn ws_down(
        &mut self,
        runtime: &Runtime,
        detected: u64,
        reason: &str,
        retry_ms: u64,
    ) -> Result<()> {
        let recent = |at: u64| detected.saturating_sub(at) <= COVER_MS;
        let head_at = self.tracker.last.map(|(_, at)| at);
        let poll_at = self.poll_alive_ms;
        let covered = poll_at.is_some_and(recent) && head_at.is_some_and(recent);
        if !covered {
            let from = self
                .outage
                .unwrap_or_else(|| self.tracker.last.map_or(self.started_ms, |(_, at)| at));
            runtime.store.record_gap(
                from.min(detected),
                detected,
                None,
                None,
                "head_disconnect",
            )?;
            self.outage = Some(detected);
        }
        log(
            &runtime.logger,
            "head_disconnect",
            json!({"retry_ms": retry_ms, "covered": covered, "detected_ms": detected,
                "head_age_ms": head_at.map(|at| detected.saturating_sub(at)),
                "poll_age_ms": poll_at.map(|at| detected.saturating_sub(at))}),
            Some(reason),
        );
        Ok(())
    }
}

/// Which block to ask for next (`None` means the latest) and how long to wait first.
fn poll_plan(last: Option<(u64, u64)>, now_ms: u64) -> (Option<u64>, u64) {
    let Some((number, block_time_ms)) = last else {
        return (None, POLL_LATEST_INTERVAL_MS);
    };
    let age = now_ms.saturating_sub(block_time_ms);
    if age > POLL_LATEST_AFTER_MS {
        (None, POLL_LATEST_INTERVAL_MS)
    } else {
        let wait = POLL_AFTER_MS.saturating_sub(age).max(POLL_INTERVAL_MS);
        (Some(number + 1), wait)
    }
}

async fn poll_heads(
    rpc: &Rpc,
    logger: &Logger,
    arrivals: mpsc::UnboundedSender<Arrival>,
    accepted: watch::Receiver<Option<(u64, u64)>>,
) {
    let mut sent = None;
    let mut paused = false;
    loop {
        let last = *accepted.borrow();
        let (target, wait) = poll_plan(last, now_ms());
        time::sleep(Duration::from_millis(wait)).await;
        // The other source delivered it while this one was waiting.
        if *accepted.borrow() != last {
            continue;
        }
        let tag = target.map_or_else(|| "latest".to_owned(), |number| format!("{number:#x}"));
        let call = rpc.call_once("eth_getBlockByNumber", json!([tag, false]));
        let result = match time::timeout(POLL_TIMEOUT, call).await {
            Ok(Ok(value)) if value.is_null() => Ok(None),
            Ok(Ok(value)) => Head::parse(&value, now_ms())
                .map(Some)
                .map_err(|error| error.to_string()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("block poll timed out".to_owned()),
        };
        match result {
            Ok(head) => {
                if std::mem::take(&mut paused) {
                    log(logger, "head_poll", json!({"state": "resumed"}), None);
                }
                let _ = arrivals.send(Arrival::PollAlive(now_ms()));
                if let Some(head) = head
                    && sent != Some(head.number)
                {
                    sent = Some(head.number);
                    let _ = arrivals.send(Arrival::Head(head, Source::Poll));
                }
            }
            Err(error) => {
                paused = true;
                log(
                    logger,
                    "head_poll",
                    json!({"state": "paused", "ms": POLL_PAUSE.as_millis()}),
                    Some(&error),
                );
                time::sleep(POLL_PAUSE).await;
            }
        }
    }
}

/// Keep the subscription open. Silence and reconnects are judged on its own messages.
async fn ws_heads(runtime: &Runtime, arrivals: mpsc::UnboundedSender<Arrival>) {
    let logger = &runtime.logger;
    let mut backoff = Duration::from_secs(1);
    loop {
        let reason = {
            let stream = subscribe_observed(WS_URL, "newHeads", || {
                runtime.rpc.count_request("eth_subscribe")
            });
            tokio::pin!(stream);
            let mut deadline = Instant::now() + Duration::from_millis(STALL_MS);
            loop {
                let value = match time::timeout_at(deadline, stream.next()).await {
                    Ok(Some(Ok(value))) => value,
                    Ok(Some(Err(error))) => break error.to_string(),
                    Ok(None) => break "subscription ended".into(),
                    Err(_) => break "head silence for five seconds".into(),
                };
                let head = match Head::parse(&value, now_ms()) {
                    Ok(head) => head,
                    Err(error) => {
                        log(logger, "invalid_head", json!({}), Some(&error.to_string()));
                        continue;
                    }
                };
                deadline = Instant::now() + Duration::from_millis(STALL_MS);
                backoff = Duration::from_secs(1);
                let _ = arrivals.send(Arrival::Head(head, Source::Ws));
            }
        };
        let _ = arrivals.send(Arrival::WsDown {
            detected_ms: now_ms(),
            reason,
            retry_ms: backoff.as_millis() as u64,
        });
        time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

pub(super) async fn receive_heads(
    runtime: &Runtime,
    latest: watch::Sender<Latest>,
    blocks: Option<broadcast::Sender<u64>>,
) -> Result<()> {
    let (arrivals, mut received) = mpsc::unbounded_channel();
    let (accepted, seen) = watch::channel(None);
    let consume = async {
        let mut intake = Intake::new(now_ms());
        while let Some(arrival) = received.recv().await {
            intake.accept(runtime, arrival, &latest, blocks.as_ref())?;
            accepted.send_replace(intake.last_block());
        }
        Ok(())
    };
    let poll = async {
        match &runtime.head_rpc {
            Some(rpc) => poll_heads(rpc, &runtime.logger, arrivals.clone(), seen).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        result = consume => result,
        _ = ws_heads(runtime, arrivals.clone()) => Ok(()),
        _ = poll => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::B256;

    fn head(number: u64, received_ms: u64, hash: u8) -> Head {
        Head {
            number,
            hash: B256::with_last_byte(hash),
            block_time_ms: received_ms - 150,
            received_ms,
        }
    }

    fn setup() -> (
        Runtime,
        Intake,
        watch::Sender<Latest>,
        watch::Receiver<Latest>,
    ) {
        let logger = Logger::new(&std::env::temp_dir().join("head-intake"), Vec::new());
        let runtime = Runtime::new(Path::new(":memory:"), logger, None).unwrap();
        let (latest, seen) = watch::channel(None);
        (runtime, Intake::new(1), latest, seen)
    }

    fn disconnects(runtime: &Runtime) -> i64 {
        runtime
            .store
            .connection()
            .query_row(
                "SELECT COUNT(*) FROM gaps WHERE reason='head_disconnect'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn down(detected_ms: u64) -> Arrival {
        Arrival::WsDown {
            detected_ms,
            reason: "test".into(),
            retry_ms: 1000,
        }
    }

    #[test]
    fn poll_plan_waits_for_the_next_block_and_falls_back_to_latest() {
        assert_eq!(poll_plan(Some((10, 1_000)), 1_100), (Some(11), 400));
        assert_eq!(poll_plan(Some((10, 1_000)), 1_600), (Some(11), 40));
        assert_eq!(poll_plan(Some((10, 1_000)), 3_001), (None, 500));
        assert_eq!(poll_plan(None, 1_000), (None, 500));
    }

    #[test]
    fn first_source_wins_and_same_height_is_ignored() -> Result<()> {
        let (runtime, mut intake, latest, seen) = setup();
        let first = head(42, 10_000, 1);
        intake.accept(
            &runtime,
            Arrival::Head(first.clone(), Source::Poll),
            &latest,
            None,
        )?;
        intake.accept(
            &runtime,
            Arrival::Head(head(42, 10_040, 2), Source::Ws),
            &latest,
            None,
        )?;
        assert_eq!(*seen.borrow(), Some((1, first)));
        assert_eq!(intake.last_block(), Some((42, 9_850)));
        Ok(())
    }

    #[test]
    fn ws_loss_covered_by_polling_records_no_gap() -> Result<()> {
        let (runtime, mut intake, latest, _seen) = setup();
        for arrival in [
            Arrival::Head(head(42, 10_000, 1), Source::Ws),
            Arrival::Head(head(43, 10_450, 2), Source::Poll),
            down(10_550),
            Arrival::Head(head(44, 10_900, 3), Source::Poll),
        ] {
            intake.accept(&runtime, arrival, &latest, None)?;
        }
        assert_eq!(disconnects(&runtime), 0);
        Ok(())
    }

    #[test]
    fn a_polling_endpoint_without_new_blocks_covers_nothing() -> Result<()> {
        let (runtime, mut intake, latest, _seen) = setup();
        for arrival in [
            Arrival::Head(head(42, 10_000, 1), Source::Ws),
            Arrival::PollAlive(14_900),
            down(15_000),
        ] {
            intake.accept(&runtime, arrival, &latest, None)?;
        }
        assert_eq!(disconnects(&runtime), 1);
        Ok(())
    }

    #[test]
    fn ws_loss_without_polling_records_the_gap() -> Result<()> {
        let (runtime, mut intake, latest, _seen) = setup();
        for arrival in [
            Arrival::Head(head(42, 10_000, 1), Source::Ws),
            down(15_000),
            Arrival::Head(head(43, 16_000, 2), Source::Ws),
        ] {
            intake.accept(&runtime, arrival, &latest, None)?;
        }
        assert_eq!(disconnects(&runtime), 2);
        Ok(())
    }

    #[test]
    fn a_covered_loss_is_still_recorded_once_polling_stops_too() -> Result<()> {
        let (runtime, mut intake, latest, _seen) = setup();
        for arrival in [
            Arrival::Head(head(42, 10_000, 1), Source::Ws),
            Arrival::Head(head(43, 10_450, 2), Source::Poll),
            down(10_550),
            down(13_050),
        ] {
            intake.accept(&runtime, arrival, &latest, None)?;
        }
        assert_eq!(disconnects(&runtime), 1);
        let from: i64 = runtime.store.connection().query_row(
            "SELECT from_ms FROM gaps WHERE reason='head_disconnect'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(from, 10_450);
        Ok(())
    }

    #[test]
    fn head_and_disconnect_logs_carry_what_is_needed_to_trace_them() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("head-trace-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runtime = Runtime::new(Path::new(":memory:"), Logger::new(&dir, Vec::new()), None)?;
        let (latest, _seen) = watch::channel(None);
        let mut intake = Intake::new(1);
        for arrival in [
            Arrival::Head(head(42, 10_000, 1), Source::Poll),
            Arrival::Head(head(42, 10_040, 2), Source::Ws),
            down(10_550),
        ] {
            intake.accept(&runtime, arrival, &latest, None)?;
        }
        let mut lines = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "jsonl") {
                for line in std::fs::read_to_string(path)?.lines() {
                    lines.push(serde_json::from_str::<serde_json::Value>(line)?);
                }
            }
        }
        let input = |action: &str| {
            lines
                .iter()
                .find(|line| line["action"] == action)
                .map(|line| line["input"].clone())
                .unwrap()
        };
        assert_eq!(input("head")["hash"], json!(B256::with_last_byte(1)));
        assert_eq!(input("head_late")["hash"], json!(B256::with_last_byte(2)));
        assert_eq!(input("head_disconnect")["detected_ms"], 10_550);
        assert_eq!(input("head_disconnect")["head_age_ms"], 550);
        assert_eq!(input("head_disconnect")["poll_age_ms"], 550);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
}
