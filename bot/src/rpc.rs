use crate::log::{Logger, redact};
use alloy::primitives::Bytes;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt, sync::Mutex, time::Duration};

#[derive(Debug, PartialEq, Eq)]
pub enum RpcError {
    Transport,
    Rate,
    Range,
    Revert(Bytes),
    Other(String),
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Transport => "RPC transport failure",
            Self::Rate => "RPC rate limit exceeded",
            Self::Range => "RPC range limit exceeded",
            Self::Revert(_) => "RPC execution reverted",
            Self::Other(message) => message,
        })
    }
}

impl std::error::Error for RpcError {}

pub struct Rpc {
    urls: Vec<String>,
    client: reqwest::Client,
    logger: Logger,
    usage: Mutex<BTreeMap<String, u64>>,
}

impl Rpc {
    pub fn public(urls: Vec<String>, logger: Logger) -> Self {
        Self {
            urls,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("failed to initialize RPC HTTP client"),
            logger,
            usage: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn archive(url: String, logger: Logger) -> Self {
        Self::public(vec![url], logger)
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let mut last_error = RpcError::Transport;
        for (endpoint, url) in self.urls.iter().enumerate() {
            *self
                .usage
                .lock()
                .unwrap()
                .entry(method.to_owned())
                .or_default() += 1;
            let result = self.attempt(url, &request).await;
            let error = result.as_ref().err().map(|error| match error {
                RpcError::Transport => "transport",
                RpcError::Rate => "rate limit",
                RpcError::Range => "range limit",
                RpcError::Revert(_) => "execution reverted",
                RpcError::Other(message) => message.as_str(),
            });
            self.logger
                .log("rpc", method, json!({"endpoint": endpoint}), error);
            match result {
                Err(error @ (RpcError::Transport | RpcError::Rate)) => last_error = error,
                _ => return result,
            }
        }
        Err(last_error)
    }

    pub fn usage(&self) -> Vec<(String, u64)> {
        self.usage
            .lock()
            .unwrap()
            .iter()
            .map(|(method, &count)| (method.clone(), count))
            .collect()
    }

    async fn attempt(&self, url: &str, request: &Value) -> Result<Value, RpcError> {
        let response = self
            .client
            .post(url)
            .json(request)
            .send()
            .await
            .map_err(|_| RpcError::Transport)?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(RpcError::Rate);
        }
        let success = response.status().is_success();
        let mut body = response
            .json::<Value>()
            .await
            .map_err(|_| RpcError::Transport)?;
        if let Some(error) = body.get("error").filter(|error| error.is_object()) {
            return match classify(error, &self.urls) {
                RpcError::Other(_) if !success => Err(RpcError::Transport),
                error => Err(error),
            };
        }
        if success
            && let Some(result) = body
                .as_object_mut()
                .and_then(|fields| fields.remove("result"))
        {
            return Ok(result);
        }
        Err(RpcError::Transport)
    }
}

fn classify(error: &Value, urls: &[String]) -> RpcError {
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
    } else if code == Some(429)
        || [
            "rate limit",
            "too many requests",
            "request limit",
            "compute units",
        ]
        .iter()
        .any(|text| lower.contains(text))
    {
        RpcError::Rate
    } else if [
        "block range",
        "query range",
        "too many results",
        "response size",
        "result limit",
    ]
    .iter()
    .any(|text| lower.contains(text))
    {
        RpcError::Range
    } else if code == Some(-32005) {
        RpcError::Rate
    } else {
        RpcError::Other(redact(message, urls))
    }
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
