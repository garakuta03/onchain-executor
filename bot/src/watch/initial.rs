use super::{Key, Protocol, Runtime, Schedule, Store, Tier, judge, log, now_ms};
use alloy::primitives::Address;
use anyhow::Result;
use rusqlite::{Connection, OpenFlags, Row, params};
use serde_json::json;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::Path,
    time::Duration,
    vec::IntoIter,
};
use tokio::{
    task,
    time::{self, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Reading {
    pub health: f64,
    pub debt_usd: f64,
}

impl Reading {
    fn valid(self) -> bool {
        self.health.is_finite()
            && self.health >= 0.0
            && self.debt_usd.is_finite()
            && judge::tier(self.health, self.debt_usd) == Tier::Near
    }
}

pub(super) struct Snapshot {
    rows: Vec<(Key, Reading)>,
    saved_ms: u64,
}

impl Snapshot {
    pub fn capture(runtime: &Runtime) -> Option<Self> {
        // Only copy the Near subset. The writer never borrows the live schedule.
        runtime.snapshot_ready.get().then(|| Self {
            rows: runtime
                .schedule
                .borrow()
                .near_readings
                .iter()
                .filter(|(_, reading)| reading.valid())
                .map(|(&key, &reading)| (key, reading))
                .collect(),
            saved_ms: now_ms(),
        })
    }

    pub fn replace(self, conn: &Connection) -> Result<()> {
        let saved_ms = i64::try_from(self.saved_ms)?;
        let tx = conn.unchecked_transaction()?;
        tx.execute("DELETE FROM watch_snapshot", [])?;
        {
            let mut insert = tx.prepare(
                "INSERT INTO watch_snapshot (protocol, borrower, health, debt_usd, saved_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for ((protocol, address), reading) in self.rows {
                insert.execute(params![
                    protocol.as_str(),
                    address.as_slice(),
                    reading.health,
                    reading.debt_usd,
                    saved_ms
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Writer {
    pending: Option<task::JoinHandle<Result<()>>>,
}

impl Writer {
    fn start(&mut self, db: &Path, snapshot: Snapshot) {
        let path = db.to_owned();
        self.pending = Some(task::spawn_blocking(move || {
            let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            snapshot.replace(&conn)
        }));
    }

    // Keep the handle here across cancellation. A detached blocking task could
    // otherwise commit an older snapshot after the final shutdown write.
    async fn finish(&mut self, runtime: &Runtime) {
        if let Some(task) = &mut self.pending {
            let result = task.await.unwrap_or_else(|e| Err(e.into()));
            self.pending = None;
            if let Err(error) = result {
                log(
                    &runtime.logger,
                    "watch_snapshot",
                    json!({}),
                    Some(&error.to_string()),
                );
            }
        }
    }

    pub async fn periodic(&mut self, runtime: &Runtime, db: &Path) -> Result<()> {
        loop {
            time::sleep(Duration::from_secs(300)).await;
            if let Some(snapshot) = Snapshot::capture(runtime) {
                self.start(db, snapshot);
                self.finish(runtime).await;
            }
        }
    }

    pub async fn shutdown(&mut self, runtime: &Runtime, db: &Path, clean: bool) {
        self.finish(runtime).await;
        if clean && let Some(snapshot) = Snapshot::capture(runtime) {
            self.start(db, snapshot);
            self.finish(runtime).await;
        }
    }
}

fn key(row: &Row<'_>) -> Option<Key> {
    let protocol = match row.get::<_, String>(0).ok()?.as_str() {
        "Venus" => Protocol::Venus,
        "Aave" => Protocol::Aave,
        _ => return None,
    };
    Some((protocol, Address::new(row.get(1).ok()?)))
}

pub(super) fn open_opportunities(store: &Store) -> Result<HashSet<Key>> {
    let mut stmt = store.connection().prepare(
        "SELECT protocol, borrower FROM opportunities WHERE closed_block IS NULL
         AND typeof(first_block) = 'integer' AND typeof(last_block) = 'integer'
         AND first_block >= 0 AND last_block >= first_block",
    )?;
    let mut rows = stmt.query([])?;
    let mut open = HashSet::new();
    while let Some(row) = rows.next()? {
        if let Some(key) = key(row) {
            open.insert(key);
        }
    }
    Ok(open)
}

fn snapshot_health(store: &Store) -> Result<HashMap<Key, f64>> {
    let mut stmt = store.connection().prepare(
        "SELECT protocol, borrower, health, debt_usd FROM watch_snapshot
         WHERE typeof(saved_ms) = 'integer' AND saved_ms >= 0",
    )?;
    let mut rows = stmt.query([])?;
    let mut health = HashMap::new();
    while let Some(row) = rows.next()? {
        if let (Some(key), Ok(h), Ok(debt_usd)) = (key(row), row.get(2), row.get(3))
            && (Reading {
                health: h,
                debt_usd,
            })
            .valid()
        {
            health.insert(key, h);
        }
    }
    Ok(health)
}

pub(super) struct Initial {
    pub keys: IntoIter<Key>,
    pending: VecDeque<Key>,
}

impl Initial {
    pub fn load(store: &Store, open: HashSet<Key>) -> Result<Self> {
        let venus = store.borrowers(Protocol::Venus)?;
        let mut aave = store.borrowers(Protocol::Aave)?.into_iter();
        let mut keys = Vec::with_capacity(venus.len() + aave.len());
        for address in venus {
            keys.push((Protocol::Venus, address));
            if let Some(address) = aave.next() {
                keys.push((Protocol::Aave, address));
            }
        }
        keys.extend(aave.map(|address| (Protocol::Aave, address)));

        // Only reorder actual borrowers. Open opportunities lead, with the
        // lowest known health first within each group. Stable ties interleave.
        let health = snapshot_health(store).unwrap_or_default();
        let mut priority = Vec::new();
        keys.retain(|key| {
            let eligible = open.contains(key);
            let h = health.get(key).copied();
            if eligible || h.is_some() {
                priority.push((!eligible, h.unwrap_or(f64::INFINITY), *key));
                false
            } else {
                true
            }
        });
        priority.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
        let pending: VecDeque<_> = priority.into_iter().map(|(_, _, key)| key).collect();
        keys.splice(..0, pending.iter().copied());
        Ok(Self {
            pending,
            keys: keys.into_iter(),
        })
    }

    pub fn prioritised(&self) -> usize {
        self.pending.len()
    }

    pub fn batch(&mut self, schedule: &Schedule, at: u64) -> Vec<Key> {
        schedule.background_batch(at, &mut self.keys)
    }

    pub fn update_progress(
        &mut self,
        runtime: &Runtime,
        schedule: &Schedule,
        prioritised: usize,
        started: Instant,
    ) {
        // Same condition as warmup: an account that keeps failing must not
        // prevent snapshots forever.
        if self.keys.len() == 0 {
            runtime.snapshot_ready.set(true);
        }
        if self.finished_priority(schedule) {
            log(
                &runtime.logger,
                "initial_priority_screened",
                json!({"prioritised": prioritised, "elapsed_ms": started.elapsed().as_millis()}),
                None,
            );
        }
    }

    fn finished_priority(&mut self, schedule: &Schedule) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        while let Some(key) = self.pending.front() {
            if !schedule.watch.contains_key(key) {
                return false;
            }
            self.pending.pop_front();
        }
        true
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::borrowers::Screen;
    use Protocol::{Aave, Venus};

    fn borrowers() -> Result<(Store, Vec<Key>)> {
        let store = Store::open(":memory:")?;
        let addresses = [1, 2, 3, 4].map(Address::with_last_byte);
        store.save_borrowers(Venus, &addresses[..3], "v", 1)?;
        store.save_borrowers(Aave, &addresses, "a", 1)?;
        let [a, b, c, d] = addresses;
        Ok((
            store,
            vec![
                (Venus, a),
                (Aave, a),
                (Venus, b),
                (Aave, b),
                (Venus, c),
                (Aave, c),
                (Aave, d),
            ],
        ))
    }

    fn reading(health: f64) -> Reading {
        Reading {
            health,
            debt_usd: 500.0,
        }
    }

    fn screen(health: f64, debt_usd: f64) -> Screen {
        Screen {
            health,
            debt_usd,
            assets: vec![],
        }
    }

    fn runtime() -> Result<Runtime> {
        Runtime::new(
            Path::new(":memory:"),
            crate::log::Logger::new(
                &std::env::temp_dir().join(format!("initial-screen-{}", std::process::id())),
                vec![],
            ),
            None,
        )
    }

    #[test]
    fn open_at_restart_then_health_then_interleaved_tail() -> Result<()> {
        let (store, keys) = borrowers()?;
        store.record_eligible(Venus, keys[0].1, 8, 0)?;
        store.record_eligible(Aave, keys[6].1, 2, 0)?;
        store.record_eligible(Aave, keys[5].1, 7, 0)?;
        store.close_opportunity(Aave, keys[5].1, 8)?;
        Snapshot {
            saved_ms: 10,
            rows: vec![
                (keys[0], reading(0.98)),
                (keys[1], reading(1.07)),
                (keys[4], reading(1.01)),
                (keys[3], reading(1.01)),
                ((Venus, Address::ZERO), reading(0.8)),
            ],
        }
        .replace(store.connection())?;
        let open = open_opportunities(&store)?;
        store.close_all_opportunities(12)?;
        let initial = Initial::load(&store, open)?;
        assert_eq!(initial.prioritised(), 5);
        assert_eq!(
            initial.keys.collect::<Vec<_>>(),
            [0, 6, 3, 4, 1, 2, 5].map(|i| keys[i])
        );
        assert!(open_opportunities(&store)?.is_empty());
        Ok(())
    }

    #[test]
    fn snapshot_only_contains_current_near_readings() -> Result<()> {
        let runtime = runtime()?;
        let key = |i| (Venus, Address::with_last_byte(i));
        {
            let mut schedule = runtime.schedule.borrow_mut();
            schedule.record(key(1), 1, 1, screen(0.85, 499.99));
            schedule.record(key(2), 1, 1, screen(1.10, 900.));
            schedule.record(key(3), 1, 1, screen(1.099, 500.));
            schedule.record(key(4), 1, 1, screen(0.99, 501.));
            schedule.record(key(5), 1, 1, screen(0.95, 800.));
            schedule.record(key(5), 2, 2, screen(1.12, 800.));
            schedule.record(key(6), 1, 1, screen(0.95, 800.));
            schedule.record(key(6), 2, 2, screen(0.95, 100.));
        }
        runtime.snapshot_ready.set(true);
        let snapshot = Snapshot::capture(&runtime).unwrap();
        let at = snapshot.saved_ms;
        snapshot.replace(runtime.store.connection())?;
        assert_eq!(
            snapshot_health(&runtime.store)?,
            HashMap::from([(key(3), 1.099), (key(4), 0.99)])
        );
        let (count, debt, saved): (i64, f64, i64) = runtime.store.connection().query_row(
            "SELECT count(*), sum(debt_usd), min(saved_ms) FROM watch_snapshot",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!((count, debt, saved), (2, 1001., i64::try_from(at)?));
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_waits_for_in_flight_write_and_skips_partial_screen() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("snapshot-writer-{}", std::process::id()));
        let path = dir.join("bot.sqlite");
        let runtime = Runtime::new(&path, crate::log::Logger::new(&dir, vec![]), None)?;
        let key = (Aave, Address::with_last_byte(2));
        let mut writer = Writer::default();
        let prior = || Snapshot {
            rows: vec![(key, reading(1.08))],
            saved_ms: 10,
        };
        prior().replace(runtime.store.connection())?;
        runtime
            .schedule
            .borrow_mut()
            .record(key, 1, 1, screen(1.01, 800.));
        writer.shutdown(&runtime, &path, true).await;
        assert_eq!(snapshot_health(&runtime.store)?[&key], 1.08);
        runtime.snapshot_ready.set(true);
        writer.start(&path, prior());
        writer.shutdown(&runtime, &path, true).await;
        assert_eq!(snapshot_health(&runtime.store)?[&key], 1.01);
        drop(runtime);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn replacement_rolls_back_on_insert_error_and_can_clear() -> Result<()> {
        let (store, keys) = borrowers()?;
        let replace = |rows| Snapshot { rows, saved_ms: 10 }.replace(store.connection());
        replace(vec![(keys[0], reading(1.01))])?;
        assert!(replace(vec![(keys[1], reading(1.02)); 2]).is_err());
        assert_eq!(snapshot_health(&store)?, HashMap::from([(keys[0], 1.01)]));
        replace(vec![(keys[1], reading(1.02))])?;
        assert_eq!(snapshot_health(&store)?, HashMap::from([(keys[1], 1.02)]));
        replace(vec![])?;
        assert!(snapshot_health(&store)?.is_empty());
        Ok(())
    }

    #[test]
    fn malformed_or_missing_hints_preserve_all_borrowers() -> Result<()> {
        let (store, keys) = borrowers()?;
        for sql in [
            "",
            "INSERT INTO watch_snapshot VALUES ('Aave', X'01', 1, 500, 1),
             ('Aave', CAST(zeroblob(19) || X'04' AS BLOB), 'bad', 500, 1),
             ('Venus', CAST(zeroblob(19) || X'02' AS BLOB), 0.9, 499, 1),
             ('Venus', CAST(zeroblob(19) || X'03' AS BLOB), 1.10, 500, 1)",
            "DROP TABLE watch_snapshot",
            "DROP TABLE opportunities",
        ] {
            store.connection().execute_batch(sql)?;
            let initial = Initial::load(&store, open_opportunities(&store).unwrap_or_default())?;
            assert_eq!(initial.prioritised(), 0);
            assert_eq!(initial.keys.collect::<Vec<_>>(), keys);
        }
        Ok(())
    }

    #[test]
    fn warmup_preserves_snapshot_until_every_key_has_been_tried() -> Result<()> {
        let runtime = runtime()?;
        let store = &runtime.store;
        let addresses: Vec<_> = (0..=255).map(Address::with_last_byte).collect();
        store.save_borrowers(Venus, &addresses, "v", 1)?;
        let failed = (Venus, addresses[250]);
        Snapshot {
            rows: vec![(failed, reading(1.02))],
            saved_ms: 10,
        }
        .replace(store.connection())?;
        let mut initial = Initial::load(store, HashSet::new())?;
        let mut schedule = runtime.schedule.borrow_mut();
        let mut seen = Vec::new();
        let started = Instant::now();
        while initial.keys.len() > 0 {
            for key in initial.batch(&schedule, 1) {
                seen.push(key);
                if key == failed {
                    schedule.schedule_far(key, 10);
                } else {
                    schedule.record(key, 1, 1, screen(1.2, 0.));
                }
            }
            initial.update_progress(&runtime, &schedule, 1, started);
            assert_eq!(initial.prioritised(), 1);
            assert_eq!(runtime.snapshot_ready.get(), initial.keys.len() == 0);
        }
        assert_eq!(snapshot_health(store)?, HashMap::from([(failed, 1.02)]));
        assert!(runtime.snapshot_ready.get());
        assert_eq!(seen[0], failed);
        seen.sort();
        assert_eq!(
            seen,
            addresses
                .into_iter()
                .map(|a| (Venus, a))
                .collect::<Vec<_>>()
        );
        assert_eq!(initial.batch(&schedule, 10), [failed]);
        schedule.record(failed, 10, 2, screen(1.2, 0.));
        initial.update_progress(&runtime, &schedule, 1, started);
        assert_eq!(initial.prioritised(), 0);
        assert!(!initial.finished_priority(&schedule));
        drop(schedule);
        // Saving no longer waits for the retry, so a permanently failing
        // account cannot block snapshots.
        assert!(Snapshot::capture(&runtime).unwrap().rows.is_empty());
        Ok(())
    }
}
