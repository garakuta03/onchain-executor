//! Loopback-only, read-only MCP over Streamable HTTP.

use crate::{config::MCP_HOST, log::Logger, stats, store::Store};
use anyhow::Result;
use axum::Router;
use rmcp::{
    ErrorData, ServerHandler,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, ServerCapabilities, ServerConfig},
    schemars, tool, tool_handler, tool_router,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

pub fn bind_addr(port: u16) -> SocketAddr {
    (MCP_HOST, port).into()
}

pub async fn serve(store_path: impl AsRef<Path>, port: u16) -> Result<()> {
    let path = store_path.as_ref();
    drop(Store::open_readonly(path)?);
    let listener = tokio::net::TcpListener::bind(bind_addr(port)).await?;
    let addr = listener.local_addr()?;
    logger(path).log("mcp", "listen", json!({"port": addr.port()}), None);
    axum::serve(
        listener,
        Router::new().route_service("/mcp", service(path.into(), addr.port())),
    )
    .await?;
    Ok(())
}

fn logger(path: &Path) -> Logger {
    Logger::new(&path.with_file_name("logs"), Vec::new())
}

fn service(path: PathBuf, port: u16) -> StreamableHttpService<Reports, LocalSessionManager> {
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_allowed_hosts(["localhost", "127.0.0.1"])
        .with_allowed_origins([
            format!("http://localhost:{port}"),
            format!("http://127.0.0.1:{port}"),
        ]);
    let server = Reports {
        logger: logger(&path),
        path,
        tool_router: Reports::tool_router(),
    };
    StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    )
}

#[derive(Clone)]
struct Reports {
    path: PathBuf,
    logger: Logger,
    tool_router: ToolRouter<Self>,
}

#[derive(Deserialize, Serialize, schemars::JsonSchema)]
struct Dates {
    /// First JST date (YYYY-MM-DD), inclusive. Defaults to today or the supplied end date.
    from: Option<String>,
    /// Last JST date (YYYY-MM-DD), inclusive. Defaults to today.
    to: Option<String>,
}

impl Dates {
    fn range(&self) -> (String, String) {
        let to = self
            .to
            .clone()
            .unwrap_or_else(|| stats::jst_day(stats::now_ms()));
        (self.from.clone().unwrap_or_else(|| to.clone()), to)
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
struct Recent {
    /// Maximum number of records, from 0 to 1000. Defaults to 20.
    limit: Option<u32>,
}

#[tool_router]
impl Reports {
    #[tool(
        description = "Read recent send decisions and skip counts by reason within this result.",
        annotations(read_only_hint = true)
    )]
    async fn list_recent_sends(
        &self,
        Parameters(recent): Parameters<Recent>,
    ) -> Result<CallToolResult, ErrorData> {
        let limit = recent.limit.unwrap_or(20);
        if limit > 1000 {
            return Err(ErrorData::invalid_params(
                "limit must be at most 1000",
                None,
            ));
        }
        self.read("list_recent_sends", json!({"limit":limit}), move |store| {
            stats::recent_sends(store, limit)
        })
        .await
    }

    #[tool(
        description = "Read watcher health, gap coverage, liquidation cursor lag, Pending count and oldest age, UTC month-to-date archive calls, and NodeReal CU usage (null if unavailable).",
        annotations(read_only_hint = true)
    )]
    async fn get_bot_health(&self) -> Result<CallToolResult, ErrorData> {
        self.read("get_bot_health", json!({}), |store| {
            stats::health(store, stats::now_ms())
        })
        .await
    }

    #[tool(
        description = "Read JST daily protocol totals, including unresolved liquidations and per-borrower simulated profit for liquidated and never-liquidated opportunities.",
        annotations(read_only_hint = true)
    )]
    async fn get_daily_summary(
        &self,
        Parameters(dates): Parameters<Dates>,
    ) -> Result<CallToolResult, ErrorData> {
        self.read("get_daily_summary", json!(dates), move |store| {
            let (from, to) = dates.range();
            stats::daily_summary(store, &from, &to)
        })
        .await
    }

    #[tool(
        description = "Read recent opportunities, their live trials, and matching liquidations.",
        annotations(read_only_hint = true)
    )]
    async fn list_recent_opportunities(
        &self,
        Parameters(recent): Parameters<Recent>,
    ) -> Result<CallToolResult, ErrorData> {
        let limit = recent.limit.unwrap_or(20);
        if limit > 1000 {
            self.logger.log(
                "mcp",
                "list_recent_opportunities",
                json!({"limit": limit}),
                Some("limit must be at most 1000"),
            );
            return Err(ErrorData::invalid_params(
                "limit must be at most 1000",
                None,
            ));
        }
        self.read(
            "list_recent_opportunities",
            json!({"limit": limit}),
            move |store| stats::recent(store, limit),
        )
        .await
    }

    #[tool(
        description = "Read miss reasons, replay profit, and latency percentiles for a JST date range.",
        annotations(read_only_hint = true)
    )]
    async fn get_miss_summary(
        &self,
        Parameters(dates): Parameters<Dates>,
    ) -> Result<CallToolResult, ErrorData> {
        self.read("get_miss_summary", json!(dates), move |store| {
            let (from, to) = dates.range();
            stats::misses(store, &from, &to)
        })
        .await
    }

    async fn read<T: Serialize>(
        &self,
        action: &'static str,
        input: Value,
        read: impl FnOnce(&Store) -> Result<T> + Send + 'static,
    ) -> Result<CallToolResult, ErrorData> {
        let path = self.path.clone();
        let logger = self.logger.clone();
        tokio::task::spawn_blocking(move || {
            let result = (|| {
                let store = Store::open_readonly(path)?;
                let snapshot = store.connection().unchecked_transaction()?;
                let data = serde_json::to_value(read(&store)?)?;
                snapshot.commit()?;
                Ok::<_, anyhow::Error>(data)
            })();
            let error = result.as_ref().err().map(ToString::to_string);
            logger.log("mcp", action, input, error.as_deref());
            result
                .map(|data| CallToolResult::structured(json!({"data": data})))
                .map_err(|err| {
                    ErrorData::internal_error(crate::log::redact(&err.to_string(), &[]), None)
                })
        })
        .await
        .map_err(|_| ErrorData::internal_error("report query failed", None))?
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Reports {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn mcp_binds_loopback_only() {
        assert_eq!(bind_addr(8787).to_string(), "127.0.0.1:8787");
    }

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            Self(std::env::temp_dir().join(format!("bot-mcp-{}-{id}", std::process::id())))
        }

        fn db(&self) -> PathBuf {
            self.0.join("bot.sqlite")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    const ACCEPT: &str = "application/json, text/event-stream";

    fn initialize() -> Value {
        json!({"jsonrpc":"2.0","id":1,"method":"initialize",
            "params":{"protocolVersion":"2025-11-25","capabilities":{},
                      "clientInfo":{"name":"test","version":"1"}}})
    }

    fn request(body: &Value) -> axum::http::request::Builder {
        Request::post("/mcp")
            .header("Accept", ACCEPT)
            .header("Content-Type", "application/json")
            .header("Content-Length", body.to_string().len())
    }

    async fn post(
        service: &StreamableHttpService<Reports, LocalSessionManager>,
        body: Value,
    ) -> Value {
        let reply = service
            .handle(
                request(&body)
                    .header("Host", "127.0.0.1:8787")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await;
        assert_eq!(reply.status(), StatusCode::OK);
        serde_json::from_slice(&to_bytes(Body::new(reply.into_body()), 65536).await.unwrap())
            .unwrap()
    }

    #[tokio::test]
    async fn mcp_lists_exactly_five_tools_and_cannot_write() {
        let dir = TestDir::new();
        Store::open(dir.db()).unwrap();
        let service = service(dir.db(), 8787);
        let init = post(&service, initialize()).await;
        assert!(init["result"]["capabilities"]["tools"].is_object());
        let list = post(
            &service,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
        )
        .await;
        let mut names: Vec<_> = list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| {
                assert_eq!(tool["annotations"]["readOnlyHint"], true);
                tool["name"].as_str().unwrap()
            })
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "get_bot_health",
                "get_daily_summary",
                "get_miss_summary",
                "list_recent_opportunities",
                "list_recent_sends"
            ]
        );
        for name in names {
            let report = post(
                &service,
                json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
                "params":{"name":name,"arguments":{}}}),
            )
            .await;
            assert!(
                !report["result"]["structuredContent"]["data"].is_null(),
                "{report}"
            );
        }
        let denied = post(
            &service,
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call",
            "params":{"name":"execute_sql","arguments":{"sql":"DELETE FROM gaps"}}}),
        )
        .await;
        assert!(denied["error"].is_object() || denied["result"]["isError"] == true);
        assert!(
            Store::open_readonly(dir.db())
                .unwrap()
                .record_gap(0, 1, None, None, "test")
                .is_err()
        );
    }

    #[tokio::test]
    async fn mcp_rejects_foreign_host_or_origin() {
        let dir = TestDir::new();
        let service = service(dir.db(), 8787);
        let body = initialize();
        for (host, origin) in [
            ("foreign.invalid", "http://localhost:8787"),
            ("localhost:8787", "http://foreign.invalid"),
        ] {
            let reply = service
                .handle(
                    request(&body)
                        .header("Host", host)
                        .header("Origin", origin)
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await;
            assert_eq!(reply.status(), StatusCode::FORBIDDEN);
        }
        let reply = service
            .handle(
                request(&body)
                    .header("Host", "localhost:8787")
                    .header("Origin", "http://localhost:8787")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await;
        assert_eq!(reply.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn mcp_streamable_http_over_loopback() {
        let dir = TestDir::new();
        Store::open(dir.db()).unwrap();
        let listener = tokio::net::TcpListener::bind(bind_addr(0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route_service("/mcp", service(dir.db(), addr.port()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();
        let response: Value = client
            .post(format!("http://{addr}/mcp"))
            .header("Accept", ACCEPT)
            .json(&initialize())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(response["result"]["capabilities"]["tools"].is_object());
        server.abort();
    }
}
