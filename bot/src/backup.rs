//! Online snapshots of the WAL database.
use crate::{
    log::Logger,
    notify::{Kind, Notifier},
    store::Store,
};
use anyhow::{Result, ensure};
use std::{
    fs,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const DAY: Duration = Duration::from_secs(86400);

fn check(path: &Path) -> Result<()> {
    let copy = Store::open_readonly(path)?;
    let result: String = copy
        .connection()
        .query_row("PRAGMA quick_check", [], |r| r.get(0))?;
    ensure!(result == "ok", "backup failed quick_check");
    Ok(())
}

fn snapshots(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut copies = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(stamp) = name
            .to_str()
            .and_then(|s| s.strip_prefix("bot-"))
            .and_then(|s| s.strip_suffix(".sqlite"))
        else {
            continue;
        };
        if stamp.len() == 26
            && stamp.bytes().enumerate().all(|(i, b)| match i {
                8 => b == b'T',
                15 => b == b'.',
                25 => b == b'Z',
                _ => b.is_ascii_digit(),
            })
            && entry.file_type()?.is_file()
        {
            copies.push(entry.path());
        }
    }
    copies.sort_unstable();
    Ok(copies)
}

pub fn backup(state: &Path) -> Result<PathBuf> {
    let source = Store::open_readonly(state.join("bot.sqlite"))?;
    let dir = state.join("backups");
    fs::create_dir_all(&dir)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let date: String = source.connection().query_row(
        "SELECT strftime('%Y%m%dT%H%M%S', ?, 'unixepoch')",
        [i64::try_from(now.as_secs())?],
        |r| r.get(0),
    )?;
    let name = format!("bot-{date}.{:09}Z", now.subsec_nanos());
    let temp = dir.join(format!(".{name}.tmp"));
    let path = dir.join(format!("{name}.sqlite"));
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temp)?;
    // VACUUM INTO holds a read snapshot on this dedicated connection. In WAL
    // mode writers can append throughout the copy. Release it before checking.
    let result = (|| -> Result<()> {
        source.connection().execute(
            "VACUUM INTO ?",
            [temp
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("invalid backup path"))?],
        )?;
        drop(source);
        check(&temp)?;
        fs::File::open(&temp)?.sync_all()?;
        fs::rename(&temp, &path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result?;
    for old in snapshots(&dir)?.into_iter().rev().skip(7) {
        fs::remove_file(old)?;
    }
    Ok(path)
}

pub(crate) async fn daily(state: PathBuf, logger: Logger, notifier: Notifier) {
    loop {
        let state = state.clone();
        let result = tokio::task::spawn_blocking(move || backup_if_due(&state))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|r| r);
        let delay = match result {
            Ok(delay) => delay,
            Err(error) => {
                logger.log(
                    "backup",
                    "daily",
                    serde_json::json!({}),
                    Some(&error.to_string()),
                );
                notifier.notify(Kind::Backup, "SQLite backup failed. Check the bot logs.");
                Duration::from_secs(3600)
            }
        };
        tokio::time::sleep(delay).await;
    }
}

// Restarts and manual backups should not prematurely evict older snapshots.
fn backup_if_due(state: &Path) -> Result<Duration> {
    let dir = state.join("backups");
    fs::create_dir_all(&dir)?;
    if let Some(latest) = snapshots(&dir)?.last()
        && let Ok(age) = latest.metadata()?.modified()?.elapsed()
        && age < DAY
    {
        return Ok(DAY - age);
    }
    backup(state)?;
    Ok(DAY)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use std::os::unix::fs::PermissionsExt;

    fn state() -> PathBuf {
        std::env::temp_dir().join(format!(
            "backup-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn snapshot_includes_committed_wal_only_and_rotates() -> Result<()> {
        let state = state();
        fs::create_dir_all(&state)?;
        let writer = Connection::open(state.join("bot.sqlite"))?;
        writer.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(x); INSERT INTO t VALUES(1); BEGIN IMMEDIATE; INSERT INTO t VALUES(2)")?;
        assert_eq!(backup_if_due(&state)?, DAY);
        assert!(backup_if_due(&state)? > Duration::from_secs(86000));
        let first = snapshots(&state.join("backups"))?.pop().unwrap();
        assert_eq!(fs::metadata(&first)?.permissions().mode() & 0o777, 0o600);
        let copy = Store::open_readonly(&first)?;
        assert_eq!(
            copy.connection()
                .query_row("SELECT sum(x) FROM t", [], |r| r.get::<_, i64>(0))?,
            1
        );
        drop(copy);
        writer.execute_batch("COMMIT")?;
        let dir = state.join("backups");
        fs::write(dir.join("bot-manual.sqlite"), [])?;
        for _ in 0..7 {
            backup(&state)?;
        }
        assert!(!first.exists());
        assert!(dir.join("bot-manual.sqlite").exists());
        assert_eq!(fs::read_dir(dir)?.count(), 8);
        fs::remove_dir_all(state)?;
        Ok(())
    }

    #[test]
    fn failed_copy_leaves_no_snapshot() -> Result<()> {
        let state = state();
        fs::create_dir_all(&state)?;
        assert!(backup(&state).is_err());
        let db = state.join("bot.sqlite");
        fs::write(&db, b"invalid database")?;
        assert!(check(&db).is_err());
        assert!(backup(&state).is_err());
        assert_eq!(fs::read_dir(state.join("backups"))?.count(), 0);
        fs::remove_dir_all(state)?;
        Ok(())
    }
}
