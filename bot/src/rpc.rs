use crate::log::{Logger, redact};
use alloy::primitives::{B256, Bytes};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, Stream, StreamExt, stream};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Error as WsError, Message, protocol::CloseFrame},
};

const ENDPOINT_COOLDOWN: Duration = Duration::from_secs(5);
pub const LAG_RETRY_DELAY: Duration = Duration::from_millis(200);

#[derive(Debug, PartialEq, Eq)]
pub enum RpcError {
    Transport,
    Lagging,
    Rate,
    Range,
    ArchiveBudget,
    HistoryUnavailable,
    Revert(Bytes),
    Other(String),
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Transport => "RPC transport failure",
            Self::Lagging => "RPC endpoint is lagging",
            Self::Rate => "RPC rate limit exceeded",
            Self::Range => "RPC range limit exceeded",
            Self::ArchiveBudget => "archive budget exhausted",
            Self::HistoryUnavailable => "RPC history unavailable",
            Self::Revert(_) => "RPC execution reverted",
            Self::Other(message) => message,
        })
    }
}

impl RpcError {
    pub fn category(&self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Lagging => "lagging",
            Self::Rate => "rate",
            Self::Range => "range",
            Self::ArchiveBudget => "archive_budget",
            Self::HistoryUnavailable => "history_unavailable",
            Self::Revert(_) => "revert",
            Self::Other(_) => "other",
        }
    }
}

impl std::error::Error for RpcError {}

#[cfg(test)]
type TestResponse =
    Box<dyn Fn(Value) -> futures_util::future::BoxFuture<'static, Value> + Send + Sync>;

#[derive(Default)]
struct Routing {
    cooldowns: BTreeMap<String, BTreeMap<usize, Instant>>,
    head: Option<AnnouncedHead>,
    // A missing height is evidence only for that height and newer reads.
    missing: BTreeMap<usize, (u64, Instant)>,
}

struct AnnouncedHead {
    block: u64,
    endpoint: usize,
    reads: usize,
}

fn pinned_block(method: &str, params: &Value) -> Option<u64> {
    let index = match method {
        "eth_call"
        | "eth_estimateGas"
        | "eth_getBalance"
        | "eth_getCode"
        | "eth_getTransactionCount" => 1,
        "eth_getStorageAt" => 2,
        "eth_getBlockByNumber" => 0,
        _ => return None,
    };
    let tag = params.get(index)?.as_str()?.strip_prefix("0x")?;
    u64::from_str_radix(tag, 16).ok()
}

pub struct Rpc {
    urls: Vec<String>,
    pub(crate) multicall_metadata: crate::borrowers::multicall::MetadataCache,
    pub(crate) multicall_slots: tokio::sync::Semaphore,
    #[cfg(test)]
    test_response: Option<TestResponse>,
    client: reqwest::Client,
    logger: Logger,
    usage: Mutex<BTreeMap<String, u64>>,
    routing: Arc<Mutex<Routing>>,
    archive: bool,
    archive_budget: Option<(Mutex<crate::store::Store>, bool)>,
    matcher_budget_denials: AtomicU64,
    empty_log_chunks: AtomicU64,
    next_batch_endpoint: AtomicU64,
}

impl Rpc {
    pub fn public(urls: Vec<String>, logger: Logger) -> Self {
        Self {
            urls,
            multicall_metadata: Default::default(),
            multicall_slots: tokio::sync::Semaphore::new(
                crate::borrowers::multicall::MAX_CONCURRENT,
            ),
            #[cfg(test)]
            test_response: None,
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("failed to initialize RPC HTTP client"),
            logger,
            usage: Mutex::new(BTreeMap::new()),
            routing: Default::default(),
            archive: false,
            archive_budget: None,
            matcher_budget_denials: AtomicU64::new(0),
            empty_log_chunks: AtomicU64::new(0),
            next_batch_endpoint: AtomicU64::new(0),
        }
    }

    // Keep worker connection pools and concurrency limits independent while
    // sharing availability, head affinity and rate limits for the same URLs.
    pub(crate) fn public_peer(&self) -> Self {
        Self {
            routing: self.routing.clone(),
            ..Self::public(self.urls.clone(), self.logger.clone())
        }
    }

    pub(crate) fn note_head(&self, endpoint: usize, block: u64) {
        let mut routing = self.routing.lock().unwrap();
        if routing
            .missing
            .get(&endpoint)
            .is_some_and(|&(height, _)| height <= block)
        {
            routing.missing.remove(&endpoint);
        }
        if routing.head.as_ref().is_none_or(|head| block > head.block) {
            routing.head = Some(AnnouncedHead {
                block,
                endpoint,
                reads: 0,
            });
        }
    }

    fn pinned_start(&self, block: u64, fallback: usize) -> usize {
        let mut routing = self.routing.lock().unwrap();
        let Some(head) = routing.head.as_mut().filter(|h| h.block == block) else {
            return fallback;
        };
        // Prefer the announcing node for the first price and health requests.
        // Then distribute even ordinary calls across the pool, including trials.
        head.reads += 1;
        (head.endpoint + head.reads.saturating_sub(2)) % self.urls.len()
    }

    #[cfg(test)]
    pub(crate) fn fake(
        logger: Logger,
        response: impl Fn(&Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        Self::fake_async(logger, move |request| {
            std::future::ready(response(&request))
        })
    }

    #[cfg(test)]
    pub(crate) fn fake_async<F>(
        logger: Logger,
        response: impl Fn(Value) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Value> + Send + 'static,
    {
        Self {
            test_response: Some(Box::new(move |request| Box::pin(response(request)))),
            ..Self::public(vec!["fake".into()], logger)
        }
    }

    #[cfg(test)]
    pub(crate) fn with_matcher_budget(mut self, store: crate::store::Store) -> Self {
        self.archive_budget = Some((Mutex::new(store), true));
        self
    }

    pub fn archive(url: String, logger: Logger) -> Self {
        Self {
            archive: true,
            ..Self::public(vec![url], logger)
        }
    }

    pub(crate) fn matcher_archive(url: String, logger: Logger, store: crate::store::Store) -> Self {
        Self {
            archive_budget: Some((Mutex::new(store), true)),
            ..Self::archive(url, logger)
        }
    }

    pub fn metered_archive(url: String, logger: Logger, store: crate::store::Store) -> Self {
        Self {
            archive_budget: Some((Mutex::new(store), false)),
            ..Self::archive(url, logger)
        }
    }

    pub(crate) fn matcher_budget_denials(&self) -> u64 {
        self.matcher_budget_denials.load(Ordering::Relaxed)
    }

    fn archive_heavy(&self, method: &str) -> bool {
        self.archive
            && matches!(
                method,
                "eth_callMany" | "eth_getLogs" | "eth_call" | "eth_estimateGas" | "eth_getCode"
            )
    }

    fn request_timeout(&self, method: &str) -> Duration {
        Duration::from_secs(if self.archive_heavy(method) { 60 } else { 10 })
    }

    pub(crate) fn record_multicall_timeout(&self, block: u64, count: usize) {
        self.logger.log(
            "borrowers",
            "multicall_timeout",
            json!({"block": block, "calls": count}),
            Some("multicall deadline elapsed"),
        );
    }

    pub(crate) fn record_multicall_split(
        &self,
        block: u64,
        heavy: bool,
        selectors: BTreeMap<String, usize>,
        error: &str,
    ) {
        self.logger.log(
            "borrowers",
            "multicall_split",
            json!({"block": block, "heavy": heavy, "selectors": selectors}),
            Some(&redact(error, &self.urls)),
        );
    }

    pub(crate) fn record_empty_log_chunk(&self, protocol: &str, from: u64, to: u64) {
        self.empty_log_chunks.fetch_add(1, Ordering::Relaxed);
        self.logger.log(
            "borrowers",
            "zero_event_chunk",
            json!({"protocol": protocol, "from_block": from, "to_block": to}),
            None,
        );
    }

    pub(crate) fn is_archive(&self) -> bool {
        self.archive
    }

    pub(crate) fn log_match(&self, action: &str, input: Value, error: Option<&str>) {
        self.logger.log("matcher", action, input, error);
    }

    pub(crate) fn log_trial(&self, input: Value, error: Option<&str>) {
        self.logger.log("trial", "liquidation", input, error);
    }

    pub(crate) fn redact_error(&self, message: &str) -> String {
        redact(message, &self.urls)
    }

    pub fn empty_log_chunks(&self) -> u64 {
        self.empty_log_chunks.load(Ordering::Relaxed)
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        self.call_timed(method, params)
            .await
            .map(|(value, _)| value)
    }

    pub async fn call_timed(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(Value, Duration), RpcError> {
        self.call_timed_from(method, params, 0).await
    }

    fn batch_start(&self) -> usize {
        if self.archive || self.urls.is_empty() {
            return 0;
        }
        (self.next_batch_endpoint.fetch_add(1, Ordering::Relaxed) % self.urls.len() as u64) as usize
    }

    /// One request to the first endpoint: no retry and no failover.
    pub(crate) async fn call_once(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let input = json!({"endpoint": 0, "block": params.get(0)});
        self.logged_attempt(0, method, &params, input).await.0
    }

    pub(crate) async fn call_heavy_batch(&self, params: Value) -> Result<Value, RpcError> {
        self.call_timed_from("eth_call", params, self.batch_start())
            .await
            .map(|(value, _)| value)
    }

    fn endpoint_order(&self, method: &str, start: usize, now: Instant) -> Vec<usize> {
        let order = (start..self.urls.len()).chain(0..start);
        let routing = self.routing.lock().unwrap();
        let Some(deadlines) = routing.cooldowns.get(method) else {
            return order.collect();
        };
        let ready: Vec<_> = order
            .clone()
            .filter(|i| deadlines.get(i).is_none_or(|&until| now >= until))
            .collect();
        if ready.is_empty() {
            order.collect()
        } else {
            ready
        }
    }

    async fn call_timed_from(
        &self,
        method: &str,
        params: Value,
        start: usize,
    ) -> Result<(Value, Duration), RpcError> {
        let mut elapsed = Duration::ZERO;
        let block = pinned_block(method, &params).filter(|_| !self.archive && self.urls.len() > 1);
        let start = block.map_or(start, |height| self.pinned_start(height, start));
        let value = call_with_failover(
            self.urls.len(),
            self.archive_heavy(method),
            || self.endpoint_order(method, start, Instant::now()),
            async |endpoint| {
                if let Some(height) = block
                    && self
                        .routing
                        .lock()
                        .unwrap()
                        .missing
                        .get(&endpoint)
                        .is_some_and(|&(missing, until)| {
                            height >= missing && Instant::now() < until
                        })
                {
                    // Preserve the normal single lag retry if all nodes are behind.
                    return Err(RpcError::Lagging);
                }
                let (result, duration) = self
                    .logged_attempt(endpoint, method, &params, json!({"endpoint": endpoint}))
                    .await;
                elapsed += duration;
                if let Some(height) = block
                    && matches!(result, Err(RpcError::Lagging))
                {
                    self.routing
                        .lock()
                        .unwrap()
                        .missing
                        .insert(endpoint, (height, Instant::now() + LAG_RETRY_DELAY));
                }
                result
            },
        )
        .await?;
        Ok((value, elapsed))
    }

    /// Record one HTTP request to the first endpoint, including any failure diagnostics.
    pub async fn probe(
        &self,
        method: &str,
        params: &Value,
        input: Value,
    ) -> (Result<(), RpcError>, Duration) {
        let (result, duration) = self.logged_attempt(0, method, params, input).await;
        (result.map(|_| ()), duration)
    }

    async fn logged_attempt(
        &self,
        endpoint: usize,
        method: &str,
        params: &Value,
        mut input: Value,
    ) -> (Result<Value, RpcError>, Duration) {
        let Some(url) = self.urls.get(endpoint) else {
            return (Err(RpcError::Transport), Duration::ZERO);
        };
        if let Some((budget, matcher)) = &self.archive_budget {
            let day = crate::log::utc_day(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    / 86_400,
            );
            let key = if *matcher {
                "matcher_archive".into()
            } else {
                format!("archive:{method}")
            };
            match budget.lock().unwrap().reserve_archive_call(
                &day,
                &key,
                crate::store::ARCHIVE_DAY_LIMIT,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    self.matcher_budget_denials.fetch_add(1, Ordering::Relaxed);
                    return (Err(RpcError::ArchiveBudget), Duration::ZERO);
                }
                Err(_) => {
                    self.matcher_budget_denials.fetch_add(1, Ordering::Relaxed);
                    return (
                        Err(RpcError::Other("archive budget unavailable".into())),
                        Duration::ZERO,
                    );
                }
            }
        }
        let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        self.count_request(method);
        let start = Instant::now();
        let result = self.attempt(url, method, &request).await;
        let elapsed = start.elapsed();
        if let Err(failure) = &result {
            if !self.archive && matches!(failure.error, RpcError::Rate | RpcError::Transport) {
                self.routing
                    .lock()
                    .unwrap()
                    .cooldowns
                    .entry(method.to_owned())
                    .or_default()
                    .insert(endpoint, Instant::now() + ENDPOINT_COOLDOWN);
            }
            input["http_status"] = json!(failure.http_status);
            input["rpc_code"] = json!(failure.rpc_code);
            input["category"] = json!(failure.error.category());
        }
        self.logger.log(
            "rpc",
            method,
            input,
            result
                .as_ref()
                .err()
                .map(|failure| failure.message.as_str()),
        );
        (result.map_err(|failure| failure.error), elapsed)
    }

    pub(crate) fn count_request(&self, method: &str) {
        *self
            .usage
            .lock()
            .unwrap()
            .entry(method.to_owned())
            .or_default() += 1;
    }

    pub fn usage(&self) -> Vec<(String, u64)> {
        self.usage
            .lock()
            .unwrap()
            .iter()
            .map(|(method, &count)| (method.clone(), count))
            .collect()
    }

    async fn attempt(
        &self,
        url: &str,
        method: &str,
        request: &Value,
    ) -> Result<Value, HttpFailure> {
        #[cfg(test)]
        assert_ne!(
            method, "eth_sendRawTransaction",
            "broadcast through read RPC"
        );
        #[cfg(test)]
        if let Some(response) = &self.test_response {
            return decode_response(200, response(request.clone()).await, &self.urls, method);
        }
        let response = self
            .client
            .post(url)
            .timeout(self.request_timeout(method))
            .json(request)
            .send()
            .await
            .map_err(|error| HttpFailure::transport(None, error, &self.urls))?;
        let status = response.status().as_u16();
        if status == 413 && matches!(method, "eth_getLogs" | "eth_call") {
            return decode_response(status, Value::Null, &self.urls, method);
        }
        let body = response
            .json::<Value>()
            .await
            .map_err(|error| HttpFailure::transport(Some(status), error, &self.urls))?;
        decode_response(status, body, &self.urls, method)
    }
}

async fn call_with_failover<T>(
    endpoints: usize,
    retry_transient: bool,
    order: impl Fn() -> Vec<usize>,
    mut attempt: impl AsyncFnMut(usize) -> Result<T, RpcError>,
) -> Result<T, RpcError> {
    let mut last_error = RpcError::Transport;
    let mut retry_lag = true;
    let mut transient_delays = [Duration::from_millis(200), Duration::from_millis(400)].into_iter();
    loop {
        let mut saw_lag = false;
        let mut history_unavailable = 0;
        // Refresh after a lag retry, but count history failures against all configured URLs.
        for endpoint in order() {
            match attempt(endpoint).await {
                Err(error @ (RpcError::Transport | RpcError::Rate | RpcError::Lagging)) => {
                    saw_lag |= error == RpcError::Lagging;
                    last_error = error;
                }
                Err(RpcError::HistoryUnavailable) => history_unavailable += 1,
                result => return result,
            }
        }
        if endpoints > 0 && history_unavailable == endpoints {
            return Err(RpcError::HistoryUnavailable);
        }
        let delay = if saw_lag && retry_lag {
            retry_lag = false;
            LAG_RETRY_DELAY
        } else if retry_transient
            && matches!(last_error, RpcError::Transport | RpcError::Rate)
            && let Some(delay) = transient_delays.next()
        {
            delay
        } else {
            break;
        };
        tokio::time::sleep(delay).await;
    }
    Err(last_error)
}

#[derive(Debug)]
struct HttpFailure {
    error: RpcError,
    http_status: Option<u16>,
    rpc_code: Option<i64>,
    message: String,
}

impl HttpFailure {
    fn transport(status: Option<u16>, error: reqwest::Error, urls: &[String]) -> Self {
        Self {
            error: if status == Some(429) {
                RpcError::Rate
            } else {
                RpcError::Transport
            },
            http_status: status,
            rpc_code: None,
            message: redact(&error.without_url().to_string(), urls),
        }
    }
}

fn decode_response(
    status: u16,
    mut body: Value,
    urls: &[String],
    method: &str,
) -> Result<Value, HttpFailure> {
    if status == 413 && matches!(method, "eth_getLogs" | "eth_call") {
        return Err(HttpFailure {
            error: RpcError::Range,
            http_status: Some(status),
            rpc_code: None,
            message: "HTTP response size limit (413)".into(),
        });
    }
    let success = (200..300).contains(&status);
    if let Some(error) = body.get("error").filter(|error| error.is_object()) {
        let category = match classify(error, urls, method) {
            _ if status == 429 => RpcError::Rate,
            RpcError::Other(_) if !success => RpcError::Transport,
            classified => classified,
        };
        return Err(HttpFailure {
            error: category,
            http_status: Some(status),
            rpc_code: error["code"].as_i64(),
            message: redact(
                error["message"]
                    .as_str()
                    .unwrap_or("invalid JSON-RPC error"),
                urls,
            ),
        });
    }
    if success
        && let Some(result) = body
            .as_object_mut()
            .and_then(|fields| fields.remove("result"))
    {
        return Ok(result);
    }
    Err(HttpFailure {
        error: if status == 429 {
            RpcError::Rate
        } else {
            RpcError::Transport
        },
        http_status: Some(status),
        rpc_code: None,
        message: "invalid JSON-RPC response".into(),
    })
}

fn classify(error: &Value, urls: &[String], method: &str) -> RpcError {
    let code = error["code"].as_i64();
    let message = error["message"]
        .as_str()
        .unwrap_or("invalid JSON-RPC error");
    let lower = message.to_ascii_lowercase();
    if code == Some(3) || lower.contains("revert") {
        let data = error["data"]
            .as_str()
            .or_else(|| error["data"]["data"].as_str());
        RpcError::Revert(data.and_then(|data| data.parse().ok()).unwrap_or_default())
    } else if method == "eth_getLogs"
        && [
            "archive requests require a personal token",
            "pruned history unavailable",
        ]
        .iter()
        .any(|text| lower.contains(text))
    {
        RpcError::HistoryUnavailable
    } else if code == Some(4444)
        || [
            "archive requests require a personal token",
            "pruned history unavailable",
            "header not found",
            "unknown block",
            "block not found",
            "block range extends beyond current head block",
        ]
        .iter()
        .any(|text| lower.contains(text))
    {
        RpcError::Lagging
    } else if method == "eth_getLogs"
        && lower.contains("max addresses or topics per search position")
    {
        // The filter is accepted by other endpoints. Try those before failing the range.
        RpcError::Transport
    } else if code == Some(429) || rate_message(message) {
        RpcError::Rate
    } else if [
        "too many results",
        "response size",
        "response limit",
        "response too large",
        "result size",
        "result limit",
        "result too large",
        "payload size",
        "payload limit",
        "payload too large",
    ]
    .iter()
    .any(|text| lower.contains(text))
        || (method == "eth_getLogs"
            && ([
                "block range",
                "blocks range",
                "query range",
                "query returned more than",
                "too many logs",
                "limit exceeded",
            ]
            .iter()
            .any(|text| lower.contains(text))
                || ((lower.contains("logs count") || lower.contains("log count"))
                    && lower.contains("exceeds the limit"))))
    {
        RpcError::Range
    } else if code == Some(-32005) {
        RpcError::Rate
    } else {
        RpcError::Other(redact(message, urls))
    }
}

fn rate_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    [
        "rate limit",
        "too many requests",
        "request limit",
        "compute units",
    ]
    .iter()
    .any(|text| lower.contains(text))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    pub number: u64,
    pub hash: B256,
    pub block_time_ms: u64,
    pub received_ms: u64,
}

impl Head {
    pub fn parse(header: &Value, received_ms: u64) -> Result<Self> {
        let field = |name| {
            header[name]
                .as_str()
                .with_context(|| format!("missing header {name}"))
        };
        let quantity = |name| {
            let hex = field(name)?
                .strip_prefix("0x")
                .context("invalid header quantity")?;
            u64::from_str_radix(hex, 16).with_context(|| format!("invalid header {name}"))
        };
        let millis = quantity("mixHash")?;
        ensure!(
            millis < 1000,
            "header mixHash must encode less than 1000 milliseconds"
        );
        let block_time_ms = quantity("timestamp")?
            .checked_mul(1000)
            .and_then(|ms| ms.checked_add(millis))
            .context("header timestamp overflow")?;
        Ok(Self {
            number: quantity("number")?,
            hash: field("hash")?.parse().context("invalid header hash")?,
            block_time_ms,
            received_ms,
        })
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Subscribe to `"newHeads"` or to logs using a JSON filter object.
pub fn subscribe(ws_url: &str, kind: impl Into<Value>) -> impl Stream<Item = Result<Value>> {
    subscribe_observed(ws_url, kind, || {})
}

pub(crate) fn subscribe_observed(
    ws_url: &str,
    kind: impl Into<Value>,
    on_request: impl Fn() + Copy,
) -> impl Stream<Item = Result<Value>> {
    stream::try_unfold(
        (ws_url, Some(kind.into()), None),
        move |(url, kind, connection)| async move {
            let (mut ws, id) = match connection {
                Some(connection) => connection,
                None => {
                    open_subscription(url, kind.context("missing subscription kind")?, on_request)
                        .await?
                }
            };
            loop {
                let mut reply = ws_json(&mut ws, url).await?;
                if reply["method"] == "eth_subscription" && reply["params"]["subscription"] == id {
                    let result = reply["params"]
                        .as_object_mut()
                        .and_then(|params| params.remove("result"))
                        .context("missing subscription result")?;
                    return Ok(Some((result, (url, None, Some((ws, id))))));
                }
            }
        },
    )
}

async fn open_subscription(
    url: &str,
    kind: Value,
    on_request: impl FnOnce(),
) -> Result<(Socket, Value)> {
    let params = match kind {
        Value::String(ref name) if name == "newHeads" => json!(["newHeads"]),
        Value::Object(_) => json!(["logs", kind]),
        _ => bail!("expected newHeads or a logs filter"),
    };
    let (mut ws, _) = connect_async(url)
        .await
        .map_err(|error| ws_error(error, url))?;
    let request = json!({"jsonrpc":"2.0", "id":1, "method":"eth_subscribe", "params":params});
    on_request();
    ws.send(Message::Text(request.to_string().into()))
        .await
        .map_err(|error| ws_error(error, url))?;
    loop {
        let reply = ws_json(&mut ws, url).await?;
        if reply["id"] == 1 {
            return reply["result"]
                .as_str()
                .map(|id| Value::String(id.to_owned()))
                .map(|id| (ws, id))
                .context("WebSocket subscription rejected");
        }
    }
}

async fn ws_json(ws: &mut Socket, url: &str) -> Result<Value> {
    while let Some(message) = ws.next().await {
        match message.map_err(|error| ws_error(error, url))? {
            Message::Text(text) => {
                let reply: Value = serde_json::from_str(&text).context("invalid WebSocket JSON")?;
                if let Some(error) = reply.get("error").filter(|error| error.is_object()) {
                    let secrets = [url.to_owned()];
                    let code = error["code"].as_i64();
                    let message = redact(
                        error["message"]
                            .as_str()
                            .unwrap_or("invalid JSON-RPC error"),
                        &secrets,
                    );
                    return Err(
                        anyhow::Error::new(classify(error, &secrets, "eth_subscribe")).context(
                            format!("WebSocket JSON-RPC error (code {code:?}) {message}"),
                        ),
                    );
                }
                return Ok(reply);
            }
            Message::Close(frame) => return Err(ws_close(frame, url)),
            Message::Ping(_) => ws.flush().await.map_err(|error| ws_error(error, url))?,
            _ => {}
        }
    }
    Err(anyhow::Error::new(RpcError::Transport).context("WebSocket ended without a close frame"))
}

fn ws_close(frame: Option<CloseFrame>, url: &str) -> anyhow::Error {
    let Some(frame) = frame else {
        return anyhow::Error::new(RpcError::Transport)
            .context("WebSocket closed without a code or reason");
    };
    let code = u16::from(frame.code);
    let reason = redact(&frame.reason, &[url.to_owned()]);
    let category = if matches!(code, 1013 | 4429) || rate_message(&frame.reason) {
        RpcError::Rate
    } else {
        RpcError::Transport
    };
    anyhow::Error::new(category).context(format!("WebSocket closed (code {code}) {reason}"))
}

fn ws_error(error: WsError, url: &str) -> anyhow::Error {
    let secrets = [url.to_owned()];
    let (category, message) = if let WsError::Http(response) = error {
        let status = response.status();
        let body = String::from_utf8_lossy(response.body().as_deref().unwrap_or_default());
        let category = if status.as_u16() == 429 || rate_message(&body) {
            RpcError::Rate
        } else {
            RpcError::Transport
        };
        (
            category,
            format!(
                "WebSocket handshake failed (HTTP {status}) {}",
                redact(&body, &secrets)
            ),
        )
    } else {
        (RpcError::Transport, redact(&error.to_string(), &secrets))
    };
    anyhow::Error::new(category).context(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn server(status: &'static str, body: Value) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(request).unwrap();
            let length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .unwrap()
                .1
                .trim()
                .parse()
                .unwrap();
            let mut request = vec![0; length];
            socket.read_exact(&mut request).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&request).unwrap()["method"],
                "eth_chainId"
            );
            let body = body.to_string();
            socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        });
        (url, task)
    }

    fn logger(test: &str) -> Logger {
        Logger::new(
            &std::env::temp_dir().join(format!("bot-rpc-{}-{test}", std::process::id())),
            vec![],
        )
    }

    #[tokio::test]
    async fn call_once_returns_null_without_retry() {
        let logger = crate::log::Logger::new(&std::env::temp_dir().join("call-once"), Vec::new());
        let rpc = super::Rpc::fake(
            logger,
            |_| serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": null}),
        );
        let result = rpc
            .call_once("eth_getBlockByNumber", serde_json::json!(["0x1", false]))
            .await;
        assert_eq!(result, Ok(serde_json::Value::Null));
        assert_eq!(rpc.usage(), vec![("eth_getBlockByNumber".to_owned(), 1)]);
    }

    fn logged_endpoints(dir: &std::path::Path) -> Vec<u64> {
        let path = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .unwrap();
        let contents = std::fs::read_to_string(path).unwrap();
        contents
            .lines()
            .map(|line| {
                let entry: Value = serde_json::from_str(line).unwrap();
                entry["input"]["endpoint"].as_u64().unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn first_pinned_reads_follow_announcer_then_share_load_and_fail_over() {
        let dir = std::env::temp_dir().join(format!("bot-rpc-head-{}", std::process::id()));
        let attempts = AtomicU64::new(0);
        let mut rpc = Rpc::fake(Logger::new(&dir, vec![]), move |_| {
            if attempts.fetch_add(1, Ordering::Relaxed) == 4 {
                json!({"error": {"message": "too many requests"}})
            } else {
                json!({"result": "0x"})
            }
        });
        rpc.urls = vec!["a".into(), "b".into(), "c".into()];
        let peer = rpc.public_peer();
        peer.note_head(0, 42);
        let params = json!([{}, "0x2a"]);
        for _ in 0..4 {
            rpc.call_timed_from("eth_call", params.clone(), 1)
                .await
                .unwrap();
        }
        peer.note_head(0, 43);
        rpc.call("eth_call", json!([{}, "0x2b"])).await.unwrap();
        rpc.call("eth_call", json!([{}, "0x2b"])).await.unwrap();
        assert_eq!(logged_endpoints(&dir), [0, 0, 1, 2, 0, 1, 1]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn lagging_endpoint_is_skipped_only_for_recent_missing_heights() {
        let attempts = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!("bot-rpc-pinned-{}", std::process::id()));
        let mut rpc = Rpc::fake(Logger::new(&dir, vec![]), move |_| {
            match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => json!({"error": {"message": "block not found: 0x2a"}}),
                _ => json!({"result": "0x"}),
            }
        });
        rpc.urls = vec!["a".into(), "b".into()];
        let params = json!([{}, "0x2a"]);
        rpc.call("eth_call", params.clone()).await.unwrap();
        rpc.call("eth_call", params).await.unwrap();
        rpc.call("eth_call", json!([{}, "0x29"])).await.unwrap();
        rpc.call("eth_call", json!([{}, "latest"])).await.unwrap();
        rpc.note_head(0, 42);
        rpc.call("eth_call", json!([{}, "0x2a"])).await.unwrap();
        assert_eq!(logged_endpoints(&dir), [0, 1, 1, 0, 0, 0]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn cooldown_skips_only_the_rejecting_method_and_preserves_history_quorum() {
        for message in [
            "too many requests",
            "max addresses or topics per search position",
        ] {
            let attempts = AtomicU64::new(0);
            let mut rpc = Rpc::fake(logger("cooldown"), move |_| {
                match attempts.fetch_add(1, Ordering::Relaxed) {
                    0 => json!({"error": {"message": message}}),
                    1 => json!({"result": []}),
                    _ => json!({"error": {"message": "pruned history unavailable"}}),
                }
            });
            rpc.urls = vec!["a".into(), "b".into()];
            rpc.call("eth_getLogs", json!([])).await.unwrap();
            assert_eq!(
                rpc.call("eth_getLogs", json!([])).await,
                Err(RpcError::Transport)
            );
            assert_eq!(rpc.usage(), [("eth_getLogs".into(), 3)]);
            let now = Instant::now();
            assert_eq!(rpc.endpoint_order("eth_getLogs", 0, now), [1]);
            assert_eq!(
                rpc.endpoint_order("eth_getLogs", 0, now + Duration::from_secs(5)),
                [0, 1]
            );
            assert_eq!(
                rpc.call("eth_call", json!([])).await,
                Err(RpcError::Lagging)
            );
            assert_eq!(rpc.usage()[0], ("eth_call".into(), 4));
        }
    }

    #[tokio::test]
    async fn cooldown_falls_back_to_all_when_every_endpoint_is_cooling() {
        let mut rpc = Rpc::fake(
            logger("all-cooling"),
            |_| json!({"error": {"code": 429, "message": "too many requests"}}),
        );
        rpc.urls = vec!["a".into(), "b".into()];
        for _ in 0..2 {
            assert_eq!(rpc.call("eth_call", json!([])).await, Err(RpcError::Rate));
        }
        assert_eq!(rpc.usage(), [("eth_call".into(), 4)]);
    }

    #[tokio::test]
    async fn heavy_batches_rotate_endpoints_and_keep_rate_failover() {
        let dir = std::env::temp_dir().join(format!("bot-rpc-heavy-{}", std::process::id()));
        let attempts = AtomicU64::new(0);
        let mut rpc = Rpc::fake(Logger::new(&dir, vec![]), move |_| {
            if attempts.fetch_add(1, Ordering::Relaxed) == 1 {
                json!({"error": {"code": 429, "message": "too many requests"}})
            } else {
                json!({"result": "0x"})
            }
        });
        rpc.urls = vec!["a".into(), "b".into(), "c".into()];
        for _ in 0..4 {
            assert_eq!(rpc.call_heavy_batch(json!([])).await.unwrap(), "0x");
        }
        let endpoints = logged_endpoints(&dir);
        assert_eq!(endpoints, [0, 1, 2, 2, 0]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn address_filter_limit_fails_over() {
        let body = json!({"error": {"code": -32000,
            "message": "exceed max addresses or topics per search position"}});
        let mut seen = Vec::new();
        let result = call_with_failover(
            2,
            false,
            || vec![0, 1],
            async |endpoint| {
                seen.push(endpoint);
                if endpoint == 0 {
                    decode_response(200, body.clone(), &[], "eth_getLogs")
                        .map_err(|error| error.error)
                } else {
                    Ok(json!([]))
                }
            },
        )
        .await;
        assert_eq!(result.unwrap(), json!([]));
        assert_eq!(seen, vec![0, 1]);
    }

    #[test]
    fn rpc_error_implements_standard_error() {
        for (error, expected) in [
            (RpcError::Transport, "RPC transport failure"),
            (RpcError::Rate, "RPC rate limit exceeded"),
            (RpcError::Range, "RPC range limit exceeded"),
            (
                RpcError::Revert(Bytes::from_static(&[0xff])),
                "RPC execution reverted",
            ),
            (
                RpcError::Other("request rejected".into()),
                "request rejected",
            ),
        ] {
            let error: &dyn std::error::Error = &error;
            assert_eq!(error.to_string(), expected);
        }
    }

    #[tokio::test]
    async fn fails_over_on_http_error_with_unclassified_json_body() {
        let (first, failed) = server("503 Service Unavailable", json!({
            "jsonrpc": "2.0", "id": 1, "error": {"code": -32603, "message": "service unavailable"}
        })).await;
        let (second, succeeded) = server(
            "200 OK",
            json!({"jsonrpc": "2.0", "id": 1, "result": "0x38"}),
        )
        .await;
        let rpc = Rpc::public(vec![first, second], logger("http-error"));
        assert_eq!(
            rpc.call("eth_chainId", json!([])).await.unwrap(),
            json!("0x38")
        );
        assert_eq!(rpc.usage(), vec![("eth_chainId".to_owned(), 2)]);
        failed.await.unwrap();
        succeeded.await.unwrap();
    }

    #[tokio::test]
    async fn echoed_url_key_is_redacted_from_error_and_log() {
        let key = "echoed-test-key";
        let (url, response) = server("200 OK", json!({
            "jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": format!("invalid credential {key}")}
        })).await;
        let dir = std::env::temp_dir().join(format!("bot-rpc-echo-{}", std::process::id()));
        let rpc = Rpc::archive(format!("{url}/v1/{key}"), Logger::new(&dir, vec![]));
        let error = rpc.call("eth_chainId", json!([])).await.unwrap_err();
        assert_eq!(
            error,
            RpcError::Other("invalid credential [redacted]".into())
        );
        assert!(!error.to_string().contains(key));
        let log = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .unwrap();
        let log = std::fs::read_to_string(log).unwrap();
        assert!(!log.contains(key));
        let entry: Value = serde_json::from_str(&log).unwrap();
        assert_eq!(entry["error"], "invalid credential [redacted]");
        assert_eq!(entry["ok"], false);
        response.await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn call_fails_over_to_next_url() {
        let (url, response) = server(
            "200 OK",
            json!({"jsonrpc": "2.0", "id": 1, "result": "0x38"}),
        )
        .await;
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_url = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let rpc = Rpc::public(vec![closed_url, url], logger("failover"));
        let v = rpc.call("eth_chainId", json!([])).await.unwrap();
        assert_eq!(v, json!("0x38"));
        assert_eq!(rpc.usage(), vec![("eth_chainId".to_owned(), 2)]);
        response.await.unwrap();
    }

    #[tokio::test]
    async fn revert_is_not_retried_on_other_endpoints() {
        let (first, response) = server(
            "200 OK",
            json!({"jsonrpc": "2.0", "id": 1, "error": {
                "code": 3, "message": "execution reverted", "data": "0xdeadbeef"
            }}),
        )
        .await;
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = Rpc::public(
            vec![first, format!("http://{}", second.local_addr().unwrap())],
            logger("revert"),
        );
        let err = rpc.call("eth_chainId", json!([])).await.unwrap_err();
        assert!(matches!(err, RpcError::Revert(data) if data.as_ref() == [0xde, 0xad, 0xbe, 0xef]));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), second.accept())
                .await
                .is_err()
        );
        response.await.unwrap();
    }
}

#[cfg(test)]
mod subscription_tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    const ZERO_HASH: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";

    #[test]
    fn head_time_adds_millis_from_mix_hash() {
        let h = Head::parse(&json!({"number":"0x1","hash": ZERO_HASH,
            "timestamp":"0x6b204279","mixHash":"0x00000000000000000000000000000000000000000000000000000000000002bc"}), 5).unwrap();
        assert_eq!(h.block_time_ms, 0x6b204279u64 * 1000 + 700);
        assert_eq!(h.received_ms, 5);
        assert_eq!(h.number, 1);
        assert_eq!(h.hash, alloy::primitives::B256::ZERO);
    }

    #[test]
    fn head_rejects_mix_hash_of_1000_or_more() {
        for mix_hash in [
            "0x00000000000000000000000000000000000000000000000000000000000003e8",
            "0x0000000000000000000000000000000000000000000000010000000000000000",
        ] {
            assert!(
                Head::parse(
                    &json!({"number":"0x1","hash": ZERO_HASH,
                "timestamp":"0x6b204279","mixHash":mix_hash}),
                    5
                )
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn subscriptions_yield_matching_notifications_then_one_error_on_close() {
        let filter = json!({"address":"0x0000000000000000000000000000000000001234"});
        for (kind, expected) in [
            (json!("newHeads"), json!(["newHeads"])),
            (filter.clone(), json!(["logs", filter])),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut ws = accept_async(listener.accept().await.unwrap().0)
                    .await
                    .unwrap();
                let request = ws.next().await.unwrap().unwrap();
                let request: Value = serde_json::from_str(request.to_text().unwrap()).unwrap();
                assert_eq!(request["method"], "eth_subscribe");
                assert_eq!(request["params"], expected);
                for reply in [
                    json!({"jsonrpc":"2.0","id":request["id"],"result":"0x1"}),
                    json!({"method":"eth_subscription","params":{"subscription":"0x2","result":false}}),
                    json!({"method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0x1"}}}),
                ] {
                    ws.send(Message::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                }
                ws.close(None).await.unwrap();
            });
            let stream = subscribe(&url, kind);
            tokio::pin!(stream);
            tokio::time::timeout(Duration::from_secs(2), async {
                assert_eq!(
                    stream.next().await.unwrap().unwrap(),
                    json!({"number":"0x1"})
                );
                assert!(stream.next().await.unwrap().is_err());
                assert!(stream.next().await.is_none());
                server.await.unwrap();
            })
            .await
            .unwrap();
        }
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;
    use tokio_tungstenite::tungstenite::{Error as WsError, http, protocol::CloseFrame};

    #[test]
    fn lag_failures_preserve_redacted_http_and_rpc_diagnostics() {
        let url = "https://example.invalid/v1/test-token";
        for (status, code, message) in [
            (
                403,
                -32602,
                "Archive requests require a personal token test-token",
            ),
            (200, 4444, "pruned history unavailable"),
            (200, -32000, "header not found"),
            (200, -32602, "block range extends beyond current head block"),
        ] {
            let body = json!({"error": {"code": code, "message": message}});
            let failure = decode_response(status, body, &[url.into()], "eth_getLogs").unwrap_err();
            let expected = if message.contains("personal token") || message.contains("pruned") {
                RpcError::HistoryUnavailable
            } else {
                RpcError::Lagging
            };
            assert_eq!(failure.error, expected);
            assert_eq!(failure.http_status, Some(status));
            assert_eq!(failure.rpc_code, Some(code));
            assert_eq!(failure.message, message.replace("test-token", "[redacted]"));
        }
        let body = json!({"error": {"code": -32602, "message": "block range too large"}});
        assert_eq!(
            decode_response(200, body, &[], "eth_getLogs")
                .unwrap_err()
                .error,
            RpcError::Range
        );
    }

    #[tokio::test]
    async fn lag_tries_each_endpoint_then_retries_once_after_delay() {
        let mut calls = Vec::new();
        let start = tokio::time::Instant::now();
        let result = call_with_failover(
            2,
            false,
            || vec![0, 1],
            |endpoint| {
                calls.push((endpoint, start.elapsed()));
                std::future::ready(if calls.len() == 3 {
                    Ok(json!("ready"))
                } else {
                    Err(RpcError::Lagging)
                })
            },
        )
        .await;
        assert_eq!(result, Ok(json!("ready")));
        assert_eq!(
            calls
                .iter()
                .map(|&(endpoint, _)| endpoint)
                .collect::<Vec<_>>(),
            [0, 1, 0]
        );
        assert!(calls[2].1 - calls[1].1 >= Duration::from_millis(200));

        let mut calls = 0;
        assert_eq!(
            call_with_failover(
                2,
                false,
                || vec![0, 1],
                |_| {
                    calls += 1;
                    std::future::ready(Err::<(), _>(RpcError::Lagging))
                }
            )
            .await,
            Err(RpcError::Lagging)
        );
        assert_eq!(calls, 4);
    }

    #[test]
    fn websocket_errors_preserve_diagnostics_and_classify_rate_limits() {
        let url = "wss://example.invalid/v1/test-token";
        let close = ws_close(
            Some(CloseFrame {
                code: 1013.into(),
                reason: "retry test-token".into(),
            }),
            url,
        );
        assert_eq!(close.downcast_ref::<RpcError>(), Some(&RpcError::Rate));
        let message = format!("{close:#}");
        assert!(message.contains("1013") && message.contains("retry [redacted]"));
        let close = ws_close(
            Some(CloseFrame {
                code: 1000.into(),
                reason: "finished".into(),
            }),
            url,
        );
        assert_eq!(close.downcast_ref::<RpcError>(), Some(&RpcError::Transport));
        assert!(close.to_string().contains("1000") && close.to_string().contains("finished"));

        let response = http::Response::builder()
            .status(429)
            .body(Some(b"too many requests, token test-token".to_vec()))
            .unwrap();
        let error = ws_error(WsError::Http(Box::new(response)), url);
        assert_eq!(error.downcast_ref::<RpcError>(), Some(&RpcError::Rate));
        let message = format!("{error:#}");
        assert!(message.contains("429") && message.contains("token [redacted]"));
        let error = ws_error(
            WsError::Io(std::io::Error::other("connection reset test-token")),
            url,
        );
        assert!(error.to_string().contains("connection reset [redacted]"));
    }
}

#[cfg(test)]
mod get_logs_tests {
    use super::*;

    #[test]
    fn result_caps_split_logs_and_rate_limits_take_priority() {
        for message in [
            "query returned more than 10000 results",
            "logs count exceeds the limit 50000",
            "Too many logs",
            "limit exceeded",
            "getLogs limit exceeded",
            "response size exceeded",
            "payload too large",
        ] {
            let body = json!({"error":{"code":-32005,"message":message}});
            assert_eq!(
                decode_response(200, body, &[], "eth_getLogs")
                    .unwrap_err()
                    .error,
                RpcError::Range
            );
        }
        let body = json!({"error":{"code":-32005,"message":"getLogs rate limit exceeded"}});
        assert_eq!(
            decode_response(200, body, &[], "eth_getLogs")
                .unwrap_err()
                .error,
            RpcError::Rate
        );
        assert_eq!(
            decode_response(413, Value::Null, &[], "eth_getLogs")
                .unwrap_err()
                .error,
            RpcError::Range
        );
        let body = json!({"error":{"code":-32005,"message":"limit exceeded"}});
        assert_eq!(
            decode_response(200, body, &[], "eth_call")
                .unwrap_err()
                .error,
            RpcError::Rate
        );
    }

    #[test]
    fn heavy_archive_calls_get_sixty_seconds() {
        let logger = Logger::new(std::path::Path::new("/tmp"), vec![]);
        let archive = Rpc::archive("https://example.invalid".into(), logger.clone());
        let public = Rpc::public(vec!["https://example.invalid".into()], logger);
        for method in [
            "eth_callMany",
            "eth_getLogs",
            "eth_call",
            "eth_estimateGas",
            "eth_getCode",
        ] {
            assert_eq!(
                archive.request_timeout(method),
                Duration::from_secs(60),
                "{method}"
            );
            assert_eq!(
                public.request_timeout(method),
                Duration::from_secs(10),
                "{method}"
            );
        }
        assert_eq!(
            archive.request_timeout("eth_blockNumber"),
            Duration::from_secs(10)
        );
    }

    #[tokio::test]
    async fn archive_retries_transport_and_rate_with_backoff() {
        use std::sync::Arc;

        let attempts = Arc::new(Mutex::new(Vec::new()));
        let received = attempts.clone();
        let mut rpc = Rpc::fake(
            Logger::new(std::path::Path::new("/tmp"), vec![]),
            move |_| {
                let mut attempts = received.lock().unwrap();
                attempts.push(Instant::now());
                match attempts.len() {
                    1 => json!({"unexpected":true}),
                    2 => json!({"error":{"code":429,"message":"rate limited"}}),
                    _ => json!({"result":[[{"value":"00"}]]}),
                }
            },
        );
        rpc.archive = true;
        assert_eq!(
            rpc.call("eth_callMany", json!([])).await.unwrap(),
            json!([[{"value":"00"}]])
        );
        let attempts = attempts.lock().unwrap();
        assert_eq!(attempts.len(), 3);
        assert!(attempts[1] - attempts[0] >= Duration::from_millis(200));
        assert!(attempts[2] - attempts[1] >= Duration::from_millis(400));
    }

    #[tokio::test]
    async fn archive_retry_limit_and_public_single_attempt() {
        let mut rpc = Rpc::fake(
            Logger::new(std::path::Path::new("/tmp"), vec![]),
            |_| json!({"error":{"code":429,"message":"rate limited"}}),
        );
        assert_eq!(
            rpc.call("eth_callMany", json!([])).await,
            Err(RpcError::Rate)
        );
        assert_eq!(rpc.usage(), vec![("eth_callMany".into(), 1)]);
        rpc.archive = true;
        assert_eq!(
            rpc.call("eth_callMany", json!([])).await,
            Err(RpcError::Rate)
        );
        assert_eq!(rpc.usage(), vec![("eth_callMany".into(), 4)]);
    }
}
