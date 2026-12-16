//! Best-effort Discord delivery. Only the worker owns the endpoint.
use reqwest::{Client, Url};
use serde_json::json;
use std::{collections::HashMap, fmt, io, time::Duration};
use tokio::{sync::broadcast, time::Instant};

const CAPACITY: usize = 32;
const WINDOW: Duration = Duration::from_secs(600);

pub(crate) struct Webhook(Url);

impl fmt::Debug for Webhook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Webhook([redacted])")
    }
}

impl Webhook {
    pub(crate) fn parse(value: String) -> io::Result<Self> {
        let prefixes = [
            "https://discord.com/api/webhooks/",
            "https://discordapp.com/api/webhooks/",
        ];
        if !value.contains(char::is_whitespace)
            && let Ok(url) = Url::parse(&value)
            && prefixes
                .iter()
                .any(|prefix| value.starts_with(prefix) && url.as_str().starts_with(prefix))
            && url.path().len() > "/api/webhooks/".len()
        {
            return Ok(Self(url));
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid WEBHOOK_URL",
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Sent,
    Success,
    Failed,
    Unknown,
    Failures,
    DailyLoss,
    Stop,
    ArmExpired,
    BalanceWarning,
    Reconciliation,
    Startup,
    Silence,
    Summary,
    Backup,
}

type Message = (Kind, String);

#[derive(Clone, Default, Debug)]
pub(crate) struct Notifier(Option<broadcast::Sender<Message>>);

impl Notifier {
    pub(crate) fn start(endpoint: Option<Webhook>) -> Self {
        let Some(endpoint) = endpoint else {
            return Self::default();
        };
        let (tx, rx) = broadcast::channel(CAPACITY);
        tokio::spawn(deliver(endpoint, rx));
        Self(Some(tx))
    }

    pub(crate) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn notify(&self, kind: Kind, text: &str) {
        if let Some(tx) = &self.0 {
            let _ = tx.send((kind, text.chars().take(2000).collect()));
        }
    }
}

fn due(last: &mut HashMap<Kind, Instant>, kind: Kind, now: Instant) -> bool {
    if last
        .get(&kind)
        .is_some_and(|t| now.duration_since(*t) < WINDOW)
    {
        return false;
    }
    last.insert(kind, now);
    true
}

fn payload(content: &str) -> serde_json::Value {
    json!({"content": content, "allowed_mentions": {"parse": []}})
}

async fn deliver(endpoint: Webhook, mut rx: broadcast::Receiver<Message>) {
    let Ok(client) = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(5))
        .build()
    else {
        return;
    };
    let mut last = HashMap::new();
    loop {
        let (kind, content) = match rx.recv().await {
            Ok(message) => message,
            // A lagging receiver resumes at the oldest retained message.
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return,
        };
        if due(&mut last, kind, Instant::now()) {
            // reqwest errors can contain the entire URL. Never format them.
            let _ = client
                .post(endpoint.0.clone())
                .json(&payload(&content))
                .send()
                .await;
        }
    }
}

#[cfg(test)]
impl Notifier {
    pub(crate) fn capture() -> (Self, broadcast::Receiver<Message>) {
        let (tx, rx) = broadcast::channel(CAPACITY);
        (Self(Some(tx)), rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, http::StatusCode, routing::post};
    use serde_json::Value;
    use tokio::{net::TcpListener, sync::mpsc, time::timeout};

    #[test]
    fn validates_both_hosts_without_connecting() {
        for host in ["discord.com", "discordapp.com"] {
            assert!(Webhook::parse(format!("https://{host}/api/webhooks/1/token")).is_ok());
        }
        for bad in [
            "",
            "http://discord.com/api/webhooks/1/token",
            "https://discord.com.example/api/webhooks/1/token",
            "https://discord.com@localhost/api/webhooks/1/token",
            "https://discord.com/api/webhooks/../other",
            "https://discord.com/api/webhooks/",
        ] {
            assert!(Webhook::parse(bad.to_owned()).is_err());
        }
        let off = Notifier::start(None);
        assert!(!off.enabled());
        off.notify(Kind::Startup, "test");
    }

    #[test]
    fn throttle_is_per_kind_and_includes_failed_attempts() {
        let mut last = HashMap::new();
        let now = Instant::now();
        assert!(due(&mut last, Kind::Failed, now));
        assert!(due(&mut last, Kind::Sent, now));
        assert!(!due(
            &mut last,
            Kind::Failed,
            now + Duration::from_secs(599)
        ));
        assert!(due(&mut last, Kind::Failed, now + Duration::from_secs(600)));
    }

    #[test]
    fn bounded_queue_keeps_newest_and_limits_unicode_payloads() {
        let (notifier, mut rx) = Notifier::capture();
        notifier.notify(Kind::Startup, "evicted");
        for _ in 0..CAPACITY {
            notifier.notify(Kind::Sent, &"あ".repeat(2001));
        }
        assert_eq!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(1))
        );
        let (kind, text) = rx.try_recv().unwrap();
        assert_eq!(kind, Kind::Sent);
        assert_eq!(
            payload(&text),
            json!({"content": "あ".repeat(2000), "allowed_mentions":{"parse":[]}})
        );
    }

    #[tokio::test]
    async fn overflow_drops_oldest_and_failures_do_not_retry_or_stall() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/hook", listener.local_addr().unwrap())).unwrap();
        let (tx, mut bodies) = mpsc::unbounded_channel();
        let app = Router::new().route(
            "/hook",
            post(move |Json(body): Json<Value>| async move {
                let status = match body["content"].as_str().unwrap() {
                    "limited" => StatusCode::TOO_MANY_REQUESTS,
                    "failed" => StatusCode::INTERNAL_SERVER_ERROR,
                    _ => StatusCode::NO_CONTENT,
                };
                tx.send(body).unwrap();
                status
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (notifier, rx) = Notifier::capture();
        notifier.notify(Kind::Stop, "evicted");
        notifier.notify(Kind::Failed, "limited");
        for _ in 0..CAPACITY - 3 {
            notifier.notify(Kind::Failed, "duplicate");
        }
        notifier.notify(Kind::Unknown, "failed");
        notifier.notify(Kind::Sent, &"あ".repeat(2001));
        drop(notifier);
        timeout(Duration::from_secs(3), deliver(Webhook(url), rx))
            .await
            .unwrap();
        for expected in ["limited".to_owned(), "failed".to_owned(), "あ".repeat(2000)] {
            assert_eq!(
                bodies.try_recv().unwrap(),
                json!({"content": expected, "allowed_mentions":{"parse":[]}})
            );
        }
        assert!(bodies.try_recv().is_err());
        server.abort();
    }

    #[tokio::test]
    async fn slow_webhook_times_out_without_blocking_producers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/hook", listener.local_addr().unwrap())).unwrap();
        let notifier = Notifier::start(Some(Webhook(url)));
        notifier.notify(Kind::Startup, "first");
        let (_stalled, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        notifier.notify(Kind::Sent, "next");
        let start = Instant::now();
        let (_next, _) = timeout(Duration::from_secs(7), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(start.elapsed() >= Duration::from_secs(4));
    }

    #[tokio::test]
    async fn secrets_stay_out_of_logs_and_errors() {
        const CHILD: &str = "BOT_WEBHOOK_TEST_CHILD";
        const SECRET: &str = "synthetic-secret-928374";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "notify::tests::secrets_stay_out_of_logs_and_errors",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(output.status.success());
            for stream in [output.stdout, output.stderr] {
                assert!(!String::from_utf8_lossy(&stream).contains(SECRET));
            }
            return;
        }
        let bad = Webhook::parse(format!("https://invalid.example/{SECRET}")).unwrap_err();
        let endpoint =
            Webhook::parse(format!("https://discord.com/api/webhooks/1/{SECRET}")).unwrap();
        let (notifier, rx) = Notifier::capture();
        let diagnostics = format!("{bad} {bad:?} {endpoint:?} {notifier:?}");
        assert!(!diagnostics.contains(SECRET));
        let dir = std::env::temp_dir().join(format!("notify-log-{}", std::process::id()));
        crate::log::Logger::new(&dir, vec![]).log("bot", "test", json!({}), Some(&diagnostics));
        let log = std::fs::read_dir(&dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert!(!std::fs::read_to_string(log).unwrap().contains(SECRET));
        std::fs::remove_dir_all(dir).unwrap();

        // Port zero cannot be a listening service. Exercise the transport error
        // path even in environments where opening a listener is forbidden.
        let url = Url::parse(&format!("http://127.0.0.1:0/{SECRET}")).unwrap();
        notifier.notify(Kind::Sent, "test");
        drop(notifier);
        deliver(Webhook(url), rx).await;
    }
}
