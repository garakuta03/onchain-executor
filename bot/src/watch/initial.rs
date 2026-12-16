use super::{Key, Protocol, Runtime, Schedule, Store, Tier, judge, log};
use alloy::primitives::Address;
use anyhow::Result;
use rusqlite::Row;
use serde_json::json;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    vec::IntoIter,
};
use tokio::time::Instant;

pub(super) struct Hints {
    open: HashSet<Key>,
    health: HashMap<Key, (f64, f64)>,
}

impl Hints {
    pub fn capture(store: &Store) -> Self {
        Self {
            open: open_opportunities(store).unwrap_or_default(),
            health: near_health(store).unwrap_or_default(),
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

fn open_opportunities(store: &Store) -> Result<HashSet<Key>> {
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

fn near_health(store: &Store) -> Result<HashMap<Key, (f64, f64)>> {
    let mut stmt = store.connection().prepare(
        "SELECT protocol, borrower, health, debt_usd FROM near_accounts
         WHERE typeof(checked_ms) = 'integer' AND checked_ms >= 0",
    )?;
    let mut rows = stmt.query([])?;
    let mut health = HashMap::new();
    while let Some(row) = rows.next()? {
        if let (Some(key), Ok(h), Ok(debt)) = (key(row), row.get::<_, f64>(2), row.get::<_, f64>(3))
            && h.is_finite()
            && h >= 0.0
            && debt.is_finite()
            && judge::tier(h, debt) == Tier::Near
        {
            health.insert(key, (h, debt));
        }
    }
    Ok(health)
}

pub(super) struct Initial {
    pub keys: IntoIter<Key>,
    pending: VecDeque<Key>,
}

impl Initial {
    pub fn load(store: &Store, hints: Hints) -> Result<Self> {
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
        // largest debt then lowest health in each group. Stable ties interleave.
        let Hints { open, health } = hints;
        let mut priority = Vec::new();
        keys.retain(|key| {
            let eligible = open.contains(key);
            let h = health.get(key).copied();
            if eligible || h.is_some() {
                let (health, debt) = h.unwrap_or((f64::INFINITY, 0.));
                priority.push((!eligible, debt, health, *key));
                false
            } else {
                true
            }
        });
        priority.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| b.1.total_cmp(&a.1))
                .then_with(|| a.2.total_cmp(&b.2))
        });
        let pending: VecDeque<_> = priority.into_iter().map(|(_, _, _, key)| key).collect();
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
    use crate::{borrowers::Screen, store::NearRow};
    use Protocol::{Aave, Venus};
    use std::path::Path;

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

    fn near((protocol, borrower): Key, health: f64) -> NearRow {
        NearRow {
            protocol,
            borrower,
            health,
            debt_usd: 500.0,
            assets: vec![],
            debt_assets: Vec::new(),
            checked_ms: 10,
        }
    }

    fn screen(health: f64, debt_usd: f64) -> Screen {
        Screen {
            health,
            debt_usd,
            assets: vec![],
            debt_assets: Vec::new(),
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
        store.replace_near(
            &[
                near(keys[0], 0.98),
                near(keys[1], 1.07),
                near(keys[4], 1.01),
                near(keys[3], 1.01),
                near((Venus, Address::ZERO), 0.8),
            ],
            10,
            false,
        )?;
        let hints = Hints::capture(&store);
        store.close_all_opportunities(12)?;
        store.replace_near(&[near(keys[2], 0.95)], 20, true)?;
        let initial = Initial::load(&store, hints)?;
        assert_eq!(initial.prioritised(), 5);
        assert_eq!(
            initial.keys.collect::<Vec<_>>(),
            [0, 6, 3, 4, 1, 2, 5].map(|i| keys[i])
        );
        assert!(open_opportunities(&store)?.is_empty());
        Ok(())
    }

    #[test]
    fn larger_near_borrowers_lead_warmup() -> Result<()> {
        let (store, keys) = borrowers()?;
        let mut small = near(keys[0], 0.99);
        small.debt_usd = 25.;
        store.replace_near(&[small, near(keys[1], 1.01)], 10, true)?;
        let mut initial = Initial::load(&store, Hints::capture(&store))?;
        assert_eq!(initial.keys.next(), Some(keys[1]));
        Ok(())
    }

    #[test]
    fn warming_hints_only_reorder_known_borrowers_by_health() -> Result<()> {
        let (store, keys) = borrowers()?;
        store.replace_near(
            &[
                near(keys[5], 1.02),
                near(keys[4], 0.99),
                near(keys[2], -1.0),
            ],
            10,
            true,
        )?;
        let initial = Initial::load(&store, Hints::capture(&store))?;
        assert_eq!(initial.prioritised(), 2);
        assert_eq!(
            initial.keys.collect::<Vec<_>>(),
            [4, 5, 0, 1, 2, 3, 6].map(|i| keys[i])
        );
        Ok(())
    }

    #[test]
    fn replacement_rolls_back_on_insert_error_and_can_clear() -> Result<()> {
        let (store, keys) = borrowers()?;
        let replace = |rows: Vec<NearRow>| store.replace_near(&rows, 10, false);
        replace(vec![near(keys[0], 1.01)])?;
        assert!(replace(vec![near(keys[1], 1.02); 2]).is_err());
        assert_eq!(
            near_health(&store)?,
            HashMap::from([(keys[0], (1.01, 500.))])
        );
        replace(vec![near(keys[1], 1.02)])?;
        assert_eq!(
            near_health(&store)?,
            HashMap::from([(keys[1], (1.02, 500.))])
        );
        replace(vec![])?;
        assert!(near_health(&store)?.is_empty());
        Ok(())
    }

    #[test]
    fn malformed_or_missing_hints_preserve_all_borrowers() -> Result<()> {
        let (store, keys) = borrowers()?;
        for sql in [
            "",
            "INSERT INTO near_accounts VALUES ('Aave', X'01', 1, 500, X'', 1),
             ('Aave', CAST(zeroblob(19) || X'04' AS BLOB), 'bad', 500, X'', 1),
             ('Venus', CAST(zeroblob(19) || X'02' AS BLOB), 0.9, 19, X'', 1),
             ('Venus', CAST(zeroblob(19) || X'03' AS BLOB), 1.10, 500, X'', 1)",
            "DROP TABLE near_accounts",
            "DROP TABLE opportunities",
        ] {
            store.connection().execute_batch(sql)?;
            let initial = Initial::load(&store, Hints::capture(&store))?;
            assert_eq!(initial.prioritised(), 0);
            assert_eq!(initial.keys.collect::<Vec<_>>(), keys);
        }
        Ok(())
    }

    #[test]
    fn failed_priority_account_retries_after_initial_pass() -> Result<()> {
        let runtime = runtime()?;
        let store = &runtime.store;
        let addresses: Vec<_> = (0..=255).map(Address::with_last_byte).collect();
        store.save_borrowers(Venus, &addresses, "v", 1)?;
        let failed = (Venus, addresses[250]);
        store.replace_near(&[near(failed, 1.02)], 10, false)?;
        let mut initial = Initial::load(store, Hints::capture(store))?;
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
        }
        assert_eq!(near_health(store)?, HashMap::from([(failed, (1.02, 500.))]));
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
        Ok(())
    }
}
