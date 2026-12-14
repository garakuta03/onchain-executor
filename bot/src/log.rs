use flate2::{Compression, write::GzEncoder};
use reqwest::Url;
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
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

fn sanitize(value: Value, secrets: &[String]) -> Value {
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
pub struct Logger(Arc<LogState>);

struct LogState {
    dir: PathBuf,
    secrets: Vec<String>,
    day: Mutex<Option<String>>,
}

impl Logger {
    pub fn new(dir: &Path, secrets: Vec<String>) -> Self {
        Self(Arc::new(LogState {
            dir: dir.into(),
            secrets: secret_parts(&secrets),
            day: Mutex::new(None),
        }))
    }

    pub fn log(&self, actor: &str, action: &str, input: Value, error: Option<&str>) {
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if self.write_at(seconds, actor, action, input, error).is_err() {
            eprintln!("failed to write bot activity log");
        }
    }

    fn write_at(
        &self,
        seconds: u64,
        actor: &str,
        action: &str,
        input: Value,
        error: Option<&str>,
    ) -> io::Result<()> {
        let mut latest = self.0.day.lock().unwrap();
        let day = utc_day(seconds / 86_400);
        let dir = &self.0.dir;
        if latest.as_deref() != Some(&day) {
            fs::create_dir_all(dir)?;
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let name = entry.file_name();
                if let Some(date) = name.to_str().and_then(|name| name.strip_suffix(".jsonl"))
                    && date.len() == 10
                    && date < day.as_str()
                    && entry.file_type()?.is_file()
                {
                    let path = entry.path();
                    let temp = path.with_extension("jsonl.gz.tmp");
                    let mut gzip =
                        GzEncoder::new(private_file(&temp, false)?, Compression::default());
                    io::copy(&mut File::open(&path)?, &mut gzip)?;
                    gzip.finish()?.sync_all()?;
                    fs::rename(&temp, path.with_extension("jsonl.gz"))?;
                    fs::remove_file(path)?;
                }
            }
            *latest = Some(day.clone());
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

fn utc_day(days: u64) -> String {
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
        flate2::read::GzDecoder::new(archive)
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
