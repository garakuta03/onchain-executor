//! Settings shared by the bot's command entry points.

use std::{fs, io, path::PathBuf};

pub const REPO_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
pub const PUBLIC_RPC_URLS: [&str; 3] = [
    "https://bsc.blockrazor.xyz",
    "https://rpc-bsc.48.club",
    "https://bsc-rpc.publicnode.com",
];
pub const PUBLIC_RPC_NAMES: [&str; 3] = ["BlockRazor", "48 Club", "publicnode"];
pub const WS_URL: &str = "wss://bsc-rpc.publicnode.com";
pub const MCP_HOST: std::net::Ipv4Addr = std::net::Ipv4Addr::LOCALHOST;
pub const DEFAULT_MCP_PORT: u16 = 8787;

pub struct Config {
    pub nodereal_account_api_key: Option<String>,
    pub archive_rpc_url: Option<String>,
    pub state_dir: PathBuf,
    pub log_dir: PathBuf,
    pub out_dir: PathBuf,
}

impl Config {
    pub fn load() -> io::Result<Self> {
        let root = PathBuf::from(REPO_ROOT);
        let contents = match fs::read_to_string(root.join(".env")) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error),
        };
        let state_dir = root.join("state");
        Ok(Self {
            archive_rpc_url: archive_url(&contents)?,
            nodereal_account_api_key: account_key(&contents),
            log_dir: state_dir.join("logs"),
            state_dir,
            out_dir: root.join("out"),
        })
    }
}

fn setting<'a>(contents: &'a str, name: &str) -> io::Result<Option<&'a str>> {
    let Some(value) = contents.lines().rev().find_map(|line| {
        let line = line.trim();
        let (key, value) = line
            .strip_prefix("export ")
            .unwrap_or(line)
            .split_once('=')?;
        (key.trim() == name).then_some(value.trim())
    }) else {
        return Ok(None);
    };
    let value = match value.chars().next() {
        Some(quote @ ('\'' | '"')) => value[1..].split_once(quote).map(|(value, _)| value),
        _ => Some(
            value
                .split_once(" #")
                .map_or(value, |(value, _)| value.trim_end()),
        ),
    };
    match value {
        Some("") => Ok(None),
        Some(value) => Ok(Some(value)),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid {name} quoting"),
        )),
    }
}

fn account_key(contents: &str) -> Option<String> {
    let value = setting(contents, "NODEREAL_ACCOUNT_API_KEY").ok()??;
    let key = match value.split_once("/v1/") {
        Some((_, tail)) => tail.split(['/', '?', '#']).next()?,
        None => value,
    };
    (key.len() == 32 && key.bytes().all(|b| b.is_ascii_hexdigit())).then(|| key.to_owned())
}

fn archive_url(contents: &str) -> io::Result<Option<String>> {
    match setting(contents, "BSC_ARCHIVE_RPC_URL")? {
        None => Ok(None),
        Some(value)
            if reqwest::Url::parse(value).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https") && url.host().is_some()
            }) =>
        {
            Ok(Some(value.to_owned()))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "BSC_ARCHIVE_RPC_URL must be an HTTP or HTTPS URL",
        )),
    }
}

#[test]
fn account_key_accepts_bare_or_portal_url_and_rejects_invalid_values() {
    let key = "0123456789abcdef0123456789ABCDEF";
    for value in [
        key.to_owned(),
        format!("https://portal-api.nodereal.io/v1/{key}/cu-consumption?startTime=1&endTime=2"),
    ] {
        let contents = format!("export NODEREAL_ACCOUNT_API_KEY='{value}' # optional");
        assert_eq!(account_key(&contents).as_deref(), Some(key));
    }
    assert!(account_key("").is_none());
    assert!(account_key("NODEREAL_ACCOUNT_API_KEY=bad").is_none());
}
