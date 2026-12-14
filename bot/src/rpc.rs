use crate::log::{Logger, redact};
use alloy::primitives::Bytes;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Mutex, time::Duration};

#[derive(Debug, PartialEq, Eq)]
pub enum RpcError {
    Transport,
    Rate,
    Range,
    Revert(Bytes),
    Other(String),
}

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
            return Err(classify(error, &self.urls));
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

    async fn server(body: Value) -> (String, tokio::task::JoinHandle<()>) {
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
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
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
    async fn call_fails_over_to_next_url() {
        let (url, response) = server(json!({"jsonrpc": "2.0", "id": 1, "result": "0x38"})).await;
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
        let (first, response) = server(json!({"jsonrpc": "2.0", "id": 1, "error": {
            "code": 3, "message": "execution reverted", "data": "0xdeadbeef"
        }}))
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
