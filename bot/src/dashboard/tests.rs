use super::*;
use axum::body::{Body, to_bytes};
use axum::http::Request;

async fn request(path: &std::path::Path, builder: axum::http::request::Builder) -> Response {
    let request = builder.body(Body::empty()).unwrap();
    handle(
        State((
            path.to_owned(),
            Access {
                listener: Listener::Dashboard(8788),
                tailnet: None,
            },
            OverviewCache::default(),
        )),
        request,
    )
    .await
}

#[test]
fn latency_includes_missing_blocks_and_separates_rolling_hour() {
    let db = Store::open(":memory:").unwrap();
    let now = 90_000_100;
    db.connection()
        .execute_batch(
            "INSERT INTO block_timings VALUES
         (10,400,50,900,86400000),(11,400,51,0,86400100),
         (13,400,50,0,89999999),(14,400,50,0,90000000);",
        )
        .unwrap();
    let data = serde_json::to_value(stats::overview(&db, now).unwrap()).unwrap();
    assert_eq!(data["hours"].as_array().unwrap().len(), 24);
    assert_eq!(data["hours"][22]["blocks"], 4);
    assert_eq!(data["hours"][22]["ratio"], 0.5);
    assert_eq!(data["hours"][23]["ratio"], 1.0);
    assert_eq!(data["hour"]["ratio"], 0.5);
    assert_eq!(data["status"]["level"], "注意");
}

#[tokio::test]
async fn local_get_only_and_no_untrusted_database_text() {
    assert_eq!(bind_addr(8788).to_string(), "127.0.0.1:8788");
    let dir = std::env::temp_dir().join(format!("dashboard-{}", std::process::id()));
    let path = dir.join("bot.sqlite");
    Store::open(&path)
        .unwrap()
        .connection()
        .execute_batch(
            "
        INSERT INTO opportunities VALUES ('https://secret.invalid',zeroblob(32),1,1,1,NULL);
        INSERT INTO send_runtime VALUES(1,'api_key=secret');
        INSERT INTO gaps VALUES(1,2,NULL,NULL,'https://secret.invalid');",
        )
        .unwrap();

    let get = |url: &'static str| Request::get(url).header("Host", "127.0.0.1:8788");
    let api = "/api/overview";
    let page = request(&path, get("/")).await;
    assert_eq!(page.status(), StatusCode::OK);
    let html = to_bytes(page.into_body(), 65536).await.unwrap();
    let html = std::str::from_utf8(&html).unwrap();
    assert!(html.contains("日本時間") && html.contains(api));
    let response = request(&path, get(api).header("Origin", "http://localhost:8788")).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    let body = std::str::from_utf8(&bytes).unwrap();
    assert!(serde_json::from_str::<serde_json::Value>(body).unwrap()["hours"].is_array());
    for bad in ["https://", "secret", "api_key", &"0".repeat(64)] {
        assert!(!body.contains(bad));
    }
    for (builder, expected) in [
        (
            Request::post(api).header("Host", "localhost"),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Request::head("/").header("Host", "localhost"),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (get("/missing"), StatusCode::NOT_FOUND),
        (Request::get(api), StatusCode::FORBIDDEN),
        (
            Request::get(api).header("Host", "localhost.invalid"),
            StatusCode::FORBIDDEN,
        ),
        (get(api).header("Host", "localhost"), StatusCode::FORBIDDEN),
        (
            get(api).header("Origin", "http://localhost:1"),
            StatusCode::FORBIDDEN,
        ),
        (
            get(api).header("Origin", "http://foreign.invalid:8788"),
            StatusCode::FORBIDDEN,
        ),
    ] {
        assert_eq!(request(&path, builder).await.status(), expected);
    }
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        request(&path, get(api)).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(!path.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn overview_cache_shares_refresh_and_expires_after_five_seconds() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let cache = OverviewCache::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let fetch = || {
        let calls = calls.clone();
        cache.get(move || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from(n.to_string()))
        })
    };
    let (first, concurrent) = tokio::join!(fetch(), fetch());
    assert_eq!(first.unwrap(), "0");
    assert_eq!(concurrent.unwrap(), "0");
    assert_eq!(fetch().await.unwrap(), "0");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    cache.0.lock().await.as_mut().unwrap().completed -= Duration::from_secs(5);
    assert_eq!(fetch().await.unwrap(), "1");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
