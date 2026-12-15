use crate::{log::Logger, stats::now_ms, store::Store};
use anyhow::{Result, anyhow, ensure};
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use std::time::Duration;

#[derive(Serialize)]
pub struct Usage {
    pub used_cu: u64,
    pub remaining_cu: u64,
    pub fetched_at_ms: u64,
}

impl Store {
    pub(crate) fn save_nodereal_usage(&self, used: u64, at: u64) -> Result<()> {
        self.connection().execute(
            "INSERT OR REPLACE INTO nodereal_usage (month, used_cu, fetched_at_ms)
             VALUES (strftime('%Y-%m', ?2 / 1000, 'unixepoch'), ?1, ?2)",
            params![i64::try_from(used)?, i64::try_from(at)?],
        )?;
        Ok(())
    }

    pub(crate) fn nodereal_usage(&self, month: &str) -> Result<Option<Usage>> {
        // Read-only reports can run before the watcher migrates an older DB.
        if !self.connection().table_exists(None, "nodereal_usage")? {
            return Ok(None);
        }
        Ok(self
            .connection()
            .query_row(
                "SELECT used_cu, fetched_at_ms FROM nodereal_usage WHERE month = ?1",
                [month],
                |row| {
                    let used_cu = row.get::<_, i64>(0)? as u64;
                    Ok(Usage {
                        used_cu,
                        remaining_cu: 10_000_000u64.saturating_sub(used_cu),
                        fetched_at_ms: row.get::<_, i64>(1)? as u64,
                    })
                },
            )
            .optional()?)
    }
}

fn usage_url(store: &Store, key: &str, end: u64) -> Result<String> {
    let start: i64 = store.connection().query_row(
        "SELECT unixepoch(?1, 'unixepoch', 'start of month')",
        [i64::try_from(end)?],
        |row| row.get(0),
    )?;
    Ok(format!(
        "https://portal-api.nodereal.io/v1/{key}/cu-consumption?startTime={start}&endTime={end}"
    ))
}

fn consumption(body: &[u8]) -> Result<u64> {
    let value: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| anyhow!("invalid NodeReal response"))?;
    ensure!(value["code"] == 20000, "NodeReal rejected usage request");
    value["data"]["totalConsumption"]
        .as_u64()
        .ok_or_else(|| anyhow!("invalid NodeReal consumption"))
}

async fn fetch(url: String) -> Result<u64> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    // Neither the request URL nor server-provided errors may leave this function.
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|_| anyhow!("NodeReal request failed"))?;
    ensure!(
        response.status().is_success(),
        "NodeReal HTTP {}",
        response.status()
    );
    let body = response
        .bytes()
        .await
        .map_err(|_| anyhow!("NodeReal response read failed"))?;
    consumption(&body)
}

pub(crate) async fn poll(store: &Store, logger: &Logger, key: Option<&str>) -> Result<()> {
    let Some(key) = key else {
        return std::future::pending().await;
    };
    let mut ticks = tokio::time::interval(Duration::from_secs(3600));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let refresh = async {
            let at = now_ms();
            let url = usage_url(store, key, at / 1000)?;
            store.save_nodereal_usage(fetch(url).await?, at)
        };
        if let Err(error) = refresh.await {
            logger.log(
                "watch",
                "nodereal_usage",
                serde_json::json!({}),
                Some(&error.to_string()),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disconnected_server_does_not_expose_the_request_url() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = "0123456789abcdef0123456789abcdef";
        let url = format!(
            "http://{}/v1/{key}/cu-consumption",
            listener.local_addr().unwrap()
        );
        let disconnect = tokio::spawn(async move { drop(listener.accept().await.unwrap()) });
        let error = fetch(url).await.unwrap_err();
        tokio::time::timeout(Duration::from_secs(2), disconnect)
            .await
            .unwrap()
            .unwrap();
        assert!(!format!("{error:?}").contains(key));
    }

    #[test]
    fn utc_request_and_response_do_not_propagate_secrets() {
        let store = Store::open(":memory:").unwrap();
        let key = "0123456789abcdef0123456789abcdef";
        let url = usage_url(&store, key, 1_709_251_199).unwrap();
        assert_eq!(
            url,
            format!(
                "https://portal-api.nodereal.io/v1/{key}/cu-consumption?startTime=1706745600&endTime=1709251199"
            )
        );
        let body = br#"{"code":20000,"msg":"","data":{"totalConsumption":123,"records":[]}}"#;
        assert_eq!(consumption(body).unwrap(), 123);
        for body in [
            format!(r#"{{"code":40000,"msg":"{key}","data":{{"totalConsumption":123}}}}"#),
            key.to_owned(),
        ] {
            let error = consumption(body.as_bytes()).unwrap_err();
            assert!(!format!("{error:?}").contains(key));
        }
    }
}
