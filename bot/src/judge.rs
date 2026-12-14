use crate::store::Protocol;
use alloy::primitives::{Address, U256};
use std::collections::{HashMap, HashSet};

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
    pub fn record_health(&mut self, reading: Option<(f64, f64)>) {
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
    if debt_usd < 500.0 {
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

pub fn due(now_ms: u64, watch: &WatchList, moved: &[Address]) -> Vec<(Protocol, Address)> {
    let moved: HashSet<_> = moved.iter().copied().collect();
    watch
        .iter()
        .filter_map(|(&key, entry)| {
            let due = entry.unknown
                || match entry.tier {
                    Tier::Near => true,
                    Tier::Far => {
                        now_ms.saturating_sub(entry.last_checked_ms) >= 300_000
                            || entry.assets.iter().any(|asset| moved.contains(asset))
                    }
                    Tier::Ignored => false,
                };
            due.then_some(key)
        })
        .collect()
}

#[cfg(test)]
mod tests;
