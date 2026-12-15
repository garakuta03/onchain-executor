use anyhow::{Result, ensure};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::Path,
};

pub fn arm(state: &Path, hours: u64) -> Result<u64> {
    ensure!((1..=72).contains(&hours), "hours must be 1..=72");
    fs::create_dir_all(state)?;
    let until = crate::stats::now_ms() + hours * 3_600_000;
    let tmp = state.join(format!(".ARMED-{}", std::process::id()));
    let mut file = fs::File::create_new(&tmp)?;
    writeln!(file, "{until}")?;
    file.sync_all()?;
    fs::rename(tmp, state.join("ARMED"))?;
    log(&state.join("logs"), "armed", Some(until));
    Ok(until)
}

pub fn disarm(state: &Path) -> Result<()> {
    match fs::remove_file(state.join("ARMED")) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        result => {
            result?;
            log(&state.join("logs"), "disarmed", None);
            Ok(())
        }
    }
}

pub(crate) fn expiry(path: &Path) -> Option<u64> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.is_file() || meta.len() > 21 {
        return None;
    }
    // Bound timestamps to the range supported by the dashboard's Date.
    fs::read_to_string(path)
        .ok()?
        .trim()
        .parse()
        .ok()
        .filter(|&t| t <= 8_640_000_000_000_000)
}

pub(crate) fn active(until: Option<u64>, now: u64) -> bool {
    until.is_some_and(|t| t > now && t - now <= 72 * 3_600_000)
}

pub(super) fn log(dir: &Path, status: &str, until: Option<u64>) {
    crate::log::Logger::new(dir, vec![]).log(
        "send",
        "live_arm",
        serde_json::json!({"mode":"live","status":status,"armed_until_ms":until}),
        None,
    );
}
