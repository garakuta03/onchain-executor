use flate2::{Compression, write::GzEncoder};
use reqwest::Url;
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::{SystemTime, UNIX_EPOCH},
};

const REDACTED: &str = "[redacted]";

pub fn redact(msg: &str, secrets: &[String]) -> String {
    scrub(msg, &secret_parts(secrets))
}

fn secret_parts(secrets: &[String]) -> Vec<String> {
    let mut parts = secrets.to_vec();
    for secret in secrets {
        if let Ok(url) = Url::parse(secret) {
            let raw_query_values = url.query().into_iter().flat_map(|query| {
                query
                    .split('&')
                    .filter_map(|pair| pair.split_once('=').map(|(_, value)| value))
            });
            for part in url.path().split('/').chain(raw_query_values).chain([
                url.username(),
                url.password().unwrap_or(""),
                url.fragment().unwrap_or(""),
            ]) {
                parts.push(part.to_owned());
                // The URL query decoder also handles percent-escaped UTF-8.
                let escaped_plus = part
                    .replace('+', "%2B")
                    .replace('&', "%26")
                    .replace('#', "%23");
                if let Ok(decoder) =
                    Url::parse(&format!("https://example.invalid/?v={escaped_plus}"))
                    && let Some((_, decoded)) = decoder.query_pairs().next()
                {
                    parts.push(decoded.into_owned());
                }
            }
            parts.extend(url.query_pairs().map(|(_, value)| value.into_owned()));
        }
    }
    parts.retain(|part| !part.is_empty());
    parts.sort_unstable();
    parts.dedup();
    parts.sort_by_key(|part| std::cmp::Reverse(part.len()));
    parts
}

const CREDENTIALS: &[&str] = &[
    "api-key",
    "api_key",
    "api key",
    "apikey",
    "authorization",
    "access-token",
    "access_token",
    "access token",
    "accesstoken",
];

fn word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn scrub(msg: &str, secrets: &[String]) -> String {
    let lower = msg.to_ascii_lowercase();
    let mut out = String::new();
    let mut i = 0;
    while i < msg.len() {
        let rest = &msg[i..];
        let lower_rest = &lower[i..];
        let boundary = !msg[..i].ends_with(word);
        if boundary
            && ["https://", "http://", "wss://", "ws://"]
                .iter()
                .any(|s| lower_rest.starts_with(s))
            && let Some((_, value)) = rest.split_once("://")
            && !value.is_empty()
            && !value.starts_with(url_delimiter)
        {
            let end = value.find(url_delimiter).unwrap_or(value.len());
            i += rest.len() - value.len() + end;
            out.push_str(REDACTED);
        } else if boundary && let Some((label, len)) = credential(rest, lower_rest) {
            out.push_str(label);
            out.push('=');
            out.push_str(REDACTED);
            i += len;
        } else if let Some(secret) = secrets.iter().find(|s| rest.starts_with(s.as_str())) {
            out.push_str(REDACTED);
            i += secret.len();
        } else {
            let c = rest.chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

fn url_delimiter(c: char) -> bool {
    c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>')
}

fn credential<'a>(text: &'a str, lower: &str) -> Option<(&'a str, usize)> {
    let name = CREDENTIALS.iter().find(|name| lower.starts_with(*name))?;
    let rest = &text[name.len()..];
    let rest = rest.strip_prefix(['"', '\'']).unwrap_or(rest).trim_start();
    let rest = rest.strip_prefix([':', '='])?.trim_start();
    let mut value = rest.strip_prefix(['"', '\'']).unwrap_or(rest);
    if value
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("bearer"))
        && value[6..].starts_with(char::is_whitespace)
    {
        value = value[6..].trim_start();
    }
    let len = value
        .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';' | '}'))
        .unwrap_or(value.len());
    (len > 0).then_some((&text[..name.len()], text.len() - value.len() + len))
}

pub(crate) fn sanitize(value: Value, secrets: &[String]) -> Value {
    match value {
        Value::String(s) => Value::String(scrub(&s, secrets)),
        Value::Array(items) => {
            Value::Array(items.into_iter().map(|v| sanitize(v, secrets)).collect())
        }
        Value::Object(items) => Value::Object(
            items
                .into_iter()
                .map(|(key, value)| {
                    let value = if CREDENTIALS.contains(&key.to_ascii_lowercase().as_str()) {
                        Value::String(REDACTED.into())
                    } else {
                        sanitize(value, secrets)
                    };
                    (scrub(&key, secrets), value)
                })
                .collect(),
        ),
        value => value,
    }
}

#[derive(Clone)]
pub struct Logger(Arc<LogState>, Option<Arc<Writer>>);

struct Entry {
    seconds: u64,
    actor: String,
    action: String,
    input: Value,
    error: Option<String>,
}

struct Writer {
    send: Option<mpsc::Sender<Entry>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.send.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct LogState {
    dir: PathBuf,
    secrets: Vec<String>,
    write: Mutex<()>,
}

impl Logger {
    pub fn new(dir: &Path, secrets: Vec<String>) -> Self {
        Self(
            Arc::new(LogState {
                dir: dir.into(),
                secrets: secret_parts(&secrets),
                write: Mutex::new(()),
            }),
            None,
        )
    }

    pub(crate) fn background(dir: &Path, secrets: Vec<String>) -> io::Result<Self> {
        let logger = Self::new(dir, secrets);
        let (send, receive) = mpsc::channel::<Entry>();
        let thread = {
            let logger = logger.clone();
            thread::Builder::new()
                .name("bot-jsonl".into())
                .spawn(move || {
                    for entry in receive {
                        if logger
                            .write_with_clock(
                                || entry.seconds,
                                &entry.actor,
                                &entry.action,
                                entry.input,
                                entry.error.as_deref(),
                            )
                            .is_err()
                        {
                            eprintln!("failed to write bot activity log");
                        }
                    }
                })?
        };
        Ok(Self(
            logger.0,
            Some(Arc::new(Writer {
                send: Some(send),
                thread: Some(thread),
            })),
        ))
    }

    pub fn log(&self, actor: &str, action: &str, input: Value, error: Option<&str>) {
        let clock = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        };
        if let Some(writer) = &self.1 {
            let entry = Entry {
                seconds: clock(),
                actor: actor.into(),
                action: action.into(),
                input,
                error: error.map(str::to_owned),
            };
            if writer.send.as_ref().unwrap().send(entry).is_err() {
                eprintln!("bot activity log writer stopped");
            }
            return;
        }
        if self
            .write_with_clock(clock, actor, action, input, error)
            .is_err()
        {
            eprintln!("failed to write bot activity log");
        }
    }

    #[cfg(test)]
    fn write_at(
        &self,
        seconds: u64,
        actor: &str,
        action: &str,
        input: Value,
        error: Option<&str>,
    ) -> io::Result<()> {
        self.write_with_clock(|| seconds, actor, action, input, error)
    }

    fn write_with_clock(
        &self,
        clock: impl FnOnce() -> u64,
        actor: &str,
        action: &str,
        input: Value,
        error: Option<&str>,
    ) -> io::Result<()> {
        let _write = self.0.write.lock().unwrap();
        let dir = &self.0.dir;
        fs::create_dir_all(dir)?;
        // Both processes take this lock when appending or archiving a day.
        let lock = private_file(&dir.join(".rotation.lock"), true)?;
        lock.lock()?;
        let seconds = clock();
        let day = utc_day(seconds / 86_400);
        if rotate(dir, &day).is_err() {
            eprintln!("failed to rotate bot activity logs");
        }
        let ts = format!(
            "{day}T{:02}:{:02}:{:02}Z",
            seconds / 3600 % 24,
            seconds / 60 % 60,
            seconds % 60
        );
        let secrets = &self.0.secrets;
        let entry = json!({
            "ts": ts,
            "actor": scrub(actor, secrets),
            "action": scrub(action, secrets),
            "input": sanitize(input, secrets),
            "ok": error.is_none(),
            "error": error.map(|message| scrub(message, secrets)),
        });
        let mut line = serde_json::to_vec(&entry)?;
        line.push(b'\n');
        private_file(&dir.join(format!("{day}.jsonl")), true)?.write_all(&line)
    }
}

fn rotate(dir: &Path, day: &str) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(date) = name.to_str().and_then(|name| name.strip_suffix(".jsonl"))
            && date.len() == 10
            && date < day
            && entry.file_type()?.is_file()
        {
            archive_day(&entry.path())?;
        }
    }
    Ok(())
}

fn archive_day(path: &Path) -> io::Result<()> {
    let temp = path.with_extension(format!("jsonl.gz.{}.tmp", std::process::id()));
    let result = (|| {
        let mut gzip = GzEncoder::new(private_file(&temp, false)?, Compression::default());
        io::copy(&mut File::open(path)?, &mut gzip)?;
        gzip.finish()?;

        let mut archive = private_file(&path.with_extension("jsonl.gz"), true)?;
        let original_length = archive.metadata()?.len();
        let mut member = File::open(&temp)?;
        let appended = (|| {
            io::copy(&mut member, &mut archive)?;
            archive.sync_all()?;
            fs::remove_file(path)
        })();
        if appended.is_err() {
            archive.set_len(original_length)?;
            archive.sync_all()?;
        }
        appended
    })();
    let _ = fs::remove_file(temp);
    result
}

fn private_file(path: &Path, append: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .append(append)
        .truncate(!append)
        .mode(0o600)
        .open(path)?;
    if file.metadata()?.permissions().mode() & 0o777 != 0o600 {
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

pub(crate) fn utc_day(days: u64) -> String {
    // Shift the Gregorian epoch to March so leap days end each year.
    let shifted = days + 719_468;
    let era = shifted / 146_097;
    let day_of_era = shifted % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = (march_month + 2) % 12 + 1;
    let year = era * 400 + year_of_era + u64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{fs, io::Read, os::unix::fs::PermissionsExt};

    #[test]
    fn background_logger_preserves_actions_and_redacts_on_drain() {
        let dir = std::env::temp_dir().join(format!("bot-log-worker-{}", std::process::id()));
        let log = Logger::background(&dir, vec!["sensitive-value".into()]).unwrap();
        let clone = log.clone();
        for index in 0..64 {
            clone.log(
                "rpc",
                "eth_call",
                json!({"sequence": index, "secret": "sensitive-value"}),
                None,
            );
        }
        drop(clone);
        drop(log);
        let day = utc_day(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
                / 86_400,
        );
        let lines = fs::read_to_string(dir.join(format!("{day}.jsonl"))).unwrap();
        assert_eq!(lines.lines().count(), 64);
        assert!(!lines.contains("sensitive-value"));
        let last: Value = serde_json::from_str(lines.lines().last().unwrap()).unwrap();
        assert_eq!(last["input"]["sequence"], 63);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn redact_removes_url_and_key_parts() {
        let secrets = vec!["https://x.example.io/v1/abc123".to_string()];
        let out = redact(
            "GET https://x.example.io/v1/abc123 failed for abc123",
            &secrets,
        );
        assert!(!out.contains("abc123"));
        assert!(!out.contains("https://"));
    }

    #[test]
    fn rotation_preserves_gzip_members_after_clock_moves_back() {
        let dir = std::env::temp_dir().join(format!("bot-clock-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let first = Logger::new(&dir, vec![]);
        let second = Logger::new(&dir, vec![]);
        for (logger, seconds, action) in [
            (&first, 1_735_689_599, "first"),
            (&second, 1_735_689_600, "next day"),
            (&first, 1_735_689_599, "second"),
            (&second, 1_735_689_600, "next day again"),
        ] {
            logger
                .write_at(seconds, "test", action, json!({}), None)
                .unwrap();
        }
        let mut entries = String::new();
        flate2::read::MultiGzDecoder::new(fs::File::open(dir.join("2024-12-31.jsonl.gz")).unwrap())
            .read_to_string(&mut entries)
            .unwrap();
        let actions: Vec<Value> = entries
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["action"].clone())
            .collect();
        assert_eq!(actions, [json!("first"), json!("second")]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rotation_failure_still_writes_current_line() {
        let dir = std::env::temp_dir().join(format!("bot-rotation-error-{}", std::process::id()));
        fs::create_dir_all(dir.join("2024-12-31.jsonl.gz")).unwrap();
        let logger = Logger::new(&dir, vec![]);
        logger
            .write_at(1_735_689_599, "test", "before", json!({}), None)
            .unwrap();
        logger
            .write_at(1_735_689_600, "test", "after", json!({}), None)
            .unwrap();
        assert!(dir.join("2024-12-31.jsonl").is_file());
        let line: Value =
            serde_json::from_slice(&fs::read(dir.join("2025-01-01.jsonl")).unwrap()).unwrap();
        assert_eq!(line["action"], "after");
        fs::remove_dir_all(dir.join("2024-12-31.jsonl.gz")).unwrap();
        logger
            .write_at(1_735_689_601, "test", "retry", json!({}), None)
            .unwrap();
        assert!(dir.join("2024-12-31.jsonl.gz").is_file());
        assert!(!dir.join("2024-12-31.jsonl").exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rotates_and_gzips_previous_day() {
        let dir = std::env::temp_dir().join(format!("bot-rotate-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let logger = Logger::new(&dir, vec![]);
        logger
            .write_at(1_735_689_599, "test", "before", json!({}), None)
            .unwrap();
        logger
            .write_at(1_735_689_600, "test", "after", json!({}), None)
            .unwrap();
        assert!(!dir.join("2024-12-31.jsonl").exists());
        let archive = fs::File::open(dir.join("2024-12-31.jsonl.gz")).unwrap();
        assert_eq!(
            archive.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        let mut previous = String::new();
        flate2::read::MultiGzDecoder::new(archive)
            .read_to_string(&mut previous)
            .unwrap();
        let previous: serde_json::Value = serde_json::from_str(&previous).unwrap();
        assert_eq!(previous["action"], "before");
        assert_eq!(previous["ts"], "2024-12-31T23:59:59Z");
        let current = dir.join("2025-01-01.jsonl");
        assert_eq!(
            fs::metadata(&current).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let current: serde_json::Value =
            serde_json::from_slice(&fs::read(current).unwrap()).unwrap();
        assert_eq!(current["action"], "after");
        fs::remove_dir_all(dir).unwrap();
    }
}
