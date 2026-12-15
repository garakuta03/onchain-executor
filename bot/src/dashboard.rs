//! Loopback-only, read-only dashboard. No bot configuration or RPC client.
use crate::{stats, store::Store};
use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Mutex};

fn bind_addr(port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
}

pub async fn serve(path: PathBuf, port: u16) -> Result<()> {
    let listener = TcpListener::bind(bind_addr(port)).await?;
    let port = listener.local_addr()?.port();
    axum::serve(listener, router(path, port)).await?;
    Ok(())
}

fn router(path: PathBuf, port: u16) -> Router {
    Router::new()
        .fallback(handle)
        .with_state((path, port, OverviewCache::default()))
}

const CACHE_TTL: Duration = Duration::from_secs(5);

struct CachedOverview {
    completed: Instant,
    body: Option<Bytes>,
}

#[derive(Clone, Default)]
struct OverviewCache(Arc<Mutex<Option<CachedOverview>>>);

impl OverviewCache {
    async fn get(&self, compute: impl FnOnce() -> Result<Bytes> + Send + 'static) -> Option<Bytes> {
        let mut entry = self.0.clone().lock_owned().await;
        if let Some(cached) = entry.as_ref()
            && cached.completed.elapsed() < CACHE_TTL
        {
            return cached.body.clone();
        }

        // Keep the lock even if the requesting client disconnects. Share failures
        // too so a busy or unavailable database gets at most one attempt per TTL.
        tokio::task::spawn_blocking(move || {
            let body = compute().ok();
            *entry = Some(CachedOverview {
                completed: Instant::now(),
                body: body.clone(),
            });
            body
        })
        .await
        .ok()
        .flatten()
    }
}

fn local(headers: &HeaderMap, port: u16) -> bool {
    let mut hosts = headers.get_all(header::HOST).iter();
    let Some(host) = hosts.next() else {
        return false;
    };
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let origin = origins.next();
    let allowed = ["localhost", "127.0.0.1"];
    hosts.next().is_none()
        && origins.next().is_none()
        && allowed
            .iter()
            .any(|name| host == *name || host == &format!("{name}:{port}"))
        && origin.is_none_or(|value| {
            allowed.iter().any(|name| {
                value == &format!("http://{name}:{port}")
                    || (port == 80 && value == &format!("http://{name}"))
            })
        })
}

async fn handle(
    State((path, port, cache)): State<(PathBuf, u16, OverviewCache)>,
    request: Request,
) -> Response {
    if !local(request.headers(), port) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if request.method() != Method::GET {
        return (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")]).into_response();
    }
    let response = match request.uri().path() {
        "/" => Html(include_str!("dashboard.html")).into_response(),
        "/api/overview" => {
            let body = cache
                .get(move || {
                    let store = Store::open_readonly(path)?;
                    let data = stats::overview(&store, stats::now_ms())?;
                    Ok(serde_json::to_vec(&data)?.into())
                })
                .await;
            match body {
                Some(json) => ([(header::CONTENT_TYPE, "application/json")], json).into_response(),
                None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            }
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    };
    ([
        (header::CACHE_CONTROL,"no-store"),
        (header::CONTENT_SECURITY_POLICY,"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),
        (header::X_CONTENT_TYPE_OPTIONS,"nosniff"),
    ], response).into_response()
}

#[cfg(test)]
mod tests;
