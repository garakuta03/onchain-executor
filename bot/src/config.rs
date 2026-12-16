//! Settings shared by the bot's command entry points.

use crate::send::{Limits, SendMode};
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

// Each executable loads one immutable set before starting workers. The dashboard
// and MCP also need these two numbers, without loading live signing credentials.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Floors {
    pub debt: f64,
    pub gross: f64,
}

const DEFAULT_DEBT_USD: f64 = 20.;
static FLOORS: std::sync::OnceLock<Floors> = std::sync::OnceLock::new();

pub(crate) fn floors() -> Floors {
    FLOORS.get().copied().unwrap_or_else(|| Floors {
        debt: DEFAULT_DEBT_USD,
        gross: Limits::default().min_gross_usd,
    })
}

fn number(contents: &str, name: &str, default: f64) -> io::Result<f64> {
    let Some(value) = server_setting(contents, name)?.filter(|v| !v.is_empty()) else {
        return Ok(default);
    };
    value
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n >= 0.)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, format!("invalid {name}")))
}

fn parse_floors(contents: &str) -> io::Result<Floors> {
    let debt = number(contents, "MIN_DEBT_USD", DEFAULT_DEBT_USD)?;
    if debt <= 0. {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid MIN_DEBT_USD",
        ));
    }
    Ok(Floors {
        debt,
        gross: number(
            contents,
            "SEND_MIN_GROSS_USD",
            Limits::default().min_gross_usd,
        )?,
    })
}

pub(crate) fn init_floors(contents: &str) -> io::Result<()> {
    let parsed = parse_floors(contents)?;
    if *FLOORS.get_or_init(|| parsed) != parsed {
        return Err(io::Error::other(
            "restart required to change liquidation floors",
        ));
    }
    Ok(())
}

pub struct Config {
    /// Poll an HTTP endpoint for block heads next to the subscription.
    pub head_poll: bool,
    pub(crate) webhook: Option<crate::notify::Webhook>,
    pub(crate) live: Option<crate::send::LiveConfig>,
    pub send: (SendMode, Limits),
    pub nodereal_account_api_key: Option<String>,
    pub archive_rpc_url: Option<String>,
    pub state_dir: PathBuf,
    pub log_dir: PathBuf,
    pub out_dir: PathBuf,
}

impl Config {
    pub fn load() -> io::Result<Self> {
        Self::load_mode(false)
    }

    pub fn load_for_run() -> io::Result<Self> {
        Self::load_mode(true)
    }

    fn load_mode(run: bool) -> io::Result<Self> {
        let root = PathBuf::from(REPO_ROOT);
        let contents = env_file()?;
        let state_dir = root.join("state");
        let send = send_settings(&contents, run)?;
        let live = (send.0 == SendMode::Live)
            .then(|| crate::send::LiveConfig::parse(&contents))
            .transpose()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, format!("{err:#}")))?;
        let head_poll = run && head_poll(&contents)?;
        if run {
            init_floors(&contents)?;
        }
        Ok(Self {
            head_poll,
            live,
            webhook: server_setting(&contents, "WEBHOOK_URL")?
                .map(crate::notify::Webhook::parse)
                .transpose()?,
            send,
            archive_rpc_url: archive_url(&contents)?,
            nodereal_account_api_key: account_key(&contents),
            log_dir: state_dir.join("logs"),
            state_dir,
            out_dir: root.join("out"),
        })
    }
}

pub(crate) fn env_file() -> io::Result<String> {
    match fs::read_to_string(PathBuf::from(REPO_ROOT).join(".env")) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        result => result,
    }
}

// The read-only servers do not need RPC or send settings.
pub(crate) fn server_setting(contents: &str, name: &str) -> io::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(raw_setting(contents, name)?.map(str::to_owned)),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid {name}"),
        )),
    }
}

fn head_poll(contents: &str) -> io::Result<bool> {
    match server_setting(contents, "HEAD_POLL")?.as_deref() {
        None | Some("" | "on") => Ok(true),
        Some("off") => Ok(false),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid HEAD_POLL",
        )),
    }
}

pub(crate) fn tailnet_host(contents: &str) -> io::Result<Option<String>> {
    server_setting(contents, "TAILNET_HOST")?
        .map(validate_host)
        .transpose()
}

fn validate_host(name: String) -> io::Result<String> {
    if name.len() <= 253
        && name.contains('.')
        && name.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
    {
        Ok(name)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "TAILNET_HOST must be a bare lowercase DNS name with at least one dot",
        ))
    }
}

pub(crate) fn mcp_token(contents: &str) -> io::Result<Option<String>> {
    server_setting(contents, "MCP_TOKEN")?
        .map(validate_token)
        .transpose()
}

fn validate_token(token: String) -> io::Result<String> {
    if token.chars().count() < 32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MCP_TOKEN must contain at least 32 characters",
        ));
    }
    Ok(token)
}

#[test]
fn server_settings_are_strict() {
    assert!(validate_host("v133-18-154-115-vir.tail3beada.ts.net".into()).is_ok());
    for name in [
        "",
        "localhost",
        "A.test",
        "https://a.test",
        "a.test:443",
        "a.test/",
        "a b.test",
        "a_b.test",
        ".test",
        "a..test",
        "a.test.",
        "-a.test",
        "a-.test",
        &format!("{}.test", "a".repeat(64)),
    ] {
        assert!(validate_host(name.into()).is_err());
    }
    assert!(validate_token("a".repeat(32)).is_ok());
    for short in [String::new(), "a".repeat(31), "あ".repeat(12)] {
        let error = validate_token(short.clone()).unwrap_err();
        assert!(short.is_empty() || !error.to_string().contains(&short));
    }
}

fn setting<'a>(contents: &'a str, name: &str) -> io::Result<Option<&'a str>> {
    Ok(raw_setting(contents, name)?.filter(|value| !value.is_empty()))
}

fn raw_setting<'a>(contents: &'a str, name: &str) -> io::Result<Option<&'a str>> {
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

#[test]
fn maintenance_ignores_live_and_invalid_send_options() {
    assert_eq!(
        send_settings("SEND_MODE=live\nSEND_MAX_FAILURES=oops", false)
            .unwrap()
            .0,
        SendMode::Off
    );
}

#[test]
fn head_poll_is_strict() {
    for (contents, expected) in [
        ("", true),
        ("HEAD_POLL=", true),
        ("HEAD_POLL=on", true),
        ("HEAD_POLL=off", false),
    ] {
        assert_eq!(head_poll(contents).unwrap(), expected, "{contents}");
    }
    assert!(head_poll("HEAD_POLL=of").is_err());
}

#[test]
fn send_settings_are_strict() {
    let (mode, limits) = send_settings("SEND_MODE=live", true).unwrap();
    assert_eq!(mode, SendMode::Live);
    assert_eq!((limits.max_repay_usd, limits.max_gas_gwei), (2000., 3.));
    let (_, limits) = send_settings(
        "SEND_MODE=live\nSEND_MAX_REPAY_USD=950\nSEND_MAX_GAS_GWEI=1.5",
        true,
    )
    .unwrap();
    assert_eq!((limits.max_repay_usd, limits.max_gas_gwei), (950., 1.5));
    assert!(send_settings("SEND_MODE=fork", true).is_err());
    assert!(send_settings("SEND_MODE=live\nSEND_MAX_REPAY_USD=NaN", true).is_err());
    assert!(send_settings("SEND_MODE=live\nSEND_MAX_GAS_GWEI=-1", true).is_err());
    assert_eq!(send_settings("", false).unwrap().0, SendMode::Off);
    for s in [
        "SEND_MODE=fork",
        "SEND_MODE=typo",
        "SEND_MIN_GROSS_USD=NaN",
        "SEND_MAX_FAILURES=-1",
        "SEND_DAILY_LOSS_USD=inf",
    ] {
        assert!(send_settings(s, true).is_err())
    }
    let (mode, l) = send_settings(
        "SEND_MODE=shadow
         SEND_MIN_GROSS_USD=26
         SEND_MAX_GAS_PERCENT=9
         SEND_MAX_FAILURES=2
         SEND_DAILY_LOSS_USD=4",
        true,
    )
    .unwrap();
    assert_eq!(mode, SendMode::Shadow);
    assert_eq!(
        (
            l.min_gross_usd,
            l.max_gas_ratio,
            l.max_failures,
            l.daily_loss_usd
        ),
        (26., 0.09, 2, 4.)
    );
}

fn send_settings(contents: &str, run: bool) -> io::Result<(SendMode, Limits)> {
    if !run {
        return Ok((SendMode::Off, Limits::default()));
    }
    let invalid =
        |name: &str| io::Error::new(io::ErrorKind::InvalidData, format!("invalid {name}"));
    let mode = match server_setting(contents, "SEND_MODE")?.as_deref() {
        Some("live") => SendMode::Live,
        None | Some("" | "off") => SendMode::Off,
        Some("shadow") => SendMode::Shadow,
        _ => return Err(invalid("SEND_MODE")),
    };
    let mut l = Limits::default();
    if mode == SendMode::Live {
        l.max_repay_usd = number(contents, "SEND_MAX_REPAY_USD", l.max_repay_usd)?;
        l.max_gas_gwei = number(contents, "SEND_MAX_GAS_GWEI", l.max_gas_gwei)?;
    }
    l.min_gross_usd = parse_floors(contents)?.gross;
    l.max_gas_ratio = number(contents, "SEND_MAX_GAS_PERCENT", l.max_gas_ratio * 100.)? / 100.;
    l.daily_loss_usd = number(contents, "SEND_DAILY_LOSS_USD", l.daily_loss_usd)?;
    if let Some(n) = server_setting(contents, "SEND_MAX_FAILURES")?.filter(|v| !v.is_empty()) {
        l.max_failures = n.parse().map_err(|_| invalid("SEND_MAX_FAILURES"))?;
    }
    Ok((mode, l))
}

#[test]
fn debt_floor_is_positive_and_finite() {
    assert_eq!(
        parse_floors("").unwrap(),
        Floors {
            debt: 20.,
            gross: 1.
        }
    );
    assert_eq!(
        parse_floors("MIN_DEBT_USD=7.5\nSEND_MIN_GROSS_USD=2").unwrap(),
        Floors {
            debt: 7.5,
            gross: 2.
        }
    );
    for value in ["0", "-1", "NaN", "inf", "-inf", "abc"] {
        assert!(send_settings(&format!("MIN_DEBT_USD={value}"), true).is_err());
    }
}
