use crate::store::Protocol;
use alloy::primitives::{Address, U256};
use std::{
    collections::{HashMap, HashSet},
    hash::{DefaultHasher, Hasher},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    Near,
    Far,
    Ignored,
}

#[derive(Debug)]
pub struct WatchEntry {
    pub tier: Tier,
    pub last_checked_ms: u64,
    pub assets: Vec<Address>,
    pub unknown: bool,
}

pub type WatchList = HashMap<(Protocol, Address), WatchEntry>;

impl WatchEntry {
    pub fn record_health(&mut self, now_ms: u64, reading: Option<(f64, f64)>) {
        self.last_checked_ms = now_ms;
        self.unknown = reading.is_none();
        if let Some((health, debt_usd)) = reading {
            self.tier = tier(health, debt_usd);
        }
    }
}

pub fn venus_health(liquidity: U256, shortfall: U256, debt_usd_1e18: U256) -> Option<f64> {
    (!debt_usd_1e18.is_zero())
        .then(|| venus_health_with_debt(liquidity, shortfall, f64::from(debt_usd_1e18)))
}

pub(crate) fn venus_health_with_debt(liquidity: U256, shortfall: U256, debt_usd_1e18: f64) -> f64 {
    let difference = if liquidity >= shortfall {
        f64::from(liquidity - shortfall)
    } else {
        -f64::from(shortfall - liquidity)
    };
    1.0 + difference / debt_usd_1e18
}

pub fn aave_health(health_factor: U256) -> f64 {
    if health_factor == U256::MAX {
        f64::INFINITY
    } else {
        f64::from(health_factor) / 1e18
    }
}

pub fn tier(health: f64, debt_usd: f64) -> Tier {
    if !debt_usd.is_finite() || debt_usd < crate::config::floors().debt {
        Tier::Ignored
    } else if health < 1.10 {
        Tier::Near
    } else {
        Tier::Far
    }
}

pub fn moved_assets(prev: &HashMap<Address, U256>, now: &HashMap<Address, U256>) -> Vec<Address> {
    let divisor = U256::from(1000);
    prev.iter()
        .filter_map(|(&asset, &before)| {
            let after = *now.get(&asset)?;
            let delta = before.abs_diff(after);
            let required = before.div_ceil(divisor);
            (!delta.is_zero() && delta >= required).then_some(asset)
        })
        .collect()
}

/// Seeds new assets and retains each established baseline until a price
/// crosses the move threshold. Omit unsuccessful reads from `now`.
pub fn update_price_baseline(
    baseline: &mut HashMap<Address, U256>,
    now: &HashMap<Address, U256>,
) -> Vec<Address> {
    let moved = moved_assets(baseline, now);
    for &asset in &moved {
        baseline.insert(asset, now[&asset]);
    }
    for (&asset, &price) in now {
        baseline.entry(asset).or_insert(price);
    }
    moved
}

pub(crate) fn far_jitter(address: Address) -> u64 {
    let mut hash = DefaultHasher::new();
    hash.write(address.as_slice());
    hash.finish() % 30_000
}

/// Retain Ignored entries and their assets so price moves can re-evaluate
/// them. A new Borrow event should mark its borrower unknown for a refresh.
pub fn due<'a>(
    now_ms: u64,
    watch: impl IntoIterator<Item = (&'a (Protocol, Address), &'a WatchEntry)>,
    moved: &[Address],
) -> Vec<(Protocol, Address)> {
    let moved: HashSet<_> = moved.iter().copied().collect();
    let mut urgent = Vec::new();
    let mut other = Vec::new();
    for (&key, entry) in watch {
        if entry.unknown || entry.tier == Tier::Near {
            urgent.push(key);
        } else if entry.assets.iter().any(|asset| moved.contains(asset))
            || (entry.tier == Tier::Far
                && now_ms.saturating_sub(entry.last_checked_ms) >= 300_000 + far_jitter(key.1))
        {
            other.push(key);
        }
    }
    urgent.extend(other);
    urgent
}

#[cfg(test)]
mod tests;
