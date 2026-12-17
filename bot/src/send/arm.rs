use anyhow::Result;
use std::{fs, io::ErrorKind, path::Path};

// Live sending is on unless this file exists, so an operator's stop survives restarts.
const DISARMED: &str = "DISARMED";

/// Resume live sending after `disarm`.
pub fn arm(state: &Path) -> Result<()> {
    match fs::remove_file(state.join(DISARMED)) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e.into()),
        _ => {
            log(&state.join("logs"), "armed");
            Ok(())
        }
    }
}

/// Stop live sending until `arm`.
pub fn disarm(state: &Path) -> Result<()> {
    fs::create_dir_all(state)?;
    fs::File::create(state.join(DISARMED))?.sync_all()?;
    log(&state.join("logs"), "disarmed");
    Ok(())
}

// Anything but a confirmed absence counts as disarmed.
pub(crate) fn armed(state: &Path) -> bool {
    matches!(fs::symlink_metadata(state.join(DISARMED)), Err(e) if e.kind() == ErrorKind::NotFound)
}

fn log(dir: &Path, status: &str) {
    crate::log::Logger::new(dir, vec![]).log(
        "send",
        "live_arm",
        serde_json::json!({"mode":"live","status":status}),
        None,
    );
}
