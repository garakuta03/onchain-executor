mod arm;
pub(crate) use arm::{active, expiry};
pub use arm::{arm, disarm};
mod gate;
mod records;
mod sender;
#[cfg(test)]
mod tests;
use crate::store::{Protocol, Store};
use alloy::primitives::{Address, Bytes, U256};
use anyhow::Result;
pub use gate::*;
pub(crate) use records::context;
use records::{record, release, reset, stuck};
use rusqlite::params;
pub(crate) use sender::LiveConfig;
pub use sender::{Sender, Submitted, rebaseline, release_live};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendMode {
    Off,
    Shadow,
    Fork,
    Live,
}
impl SendMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::Fork => "fork",
            Self::Live => "live",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Shadow,
    Skipped,
    Pending,
    Success,
    Reverted,
    Unknown,
    Released,
}
#[derive(Clone, Debug)]
pub struct Candidate {
    pub protocol: Protocol,
    pub borrower: Address,
    pub state_block: u64,
    pub debt: Address,
    pub collateral: Address,
    pub repay: U256,
    pub path: Bytes,
    pub profit: U256,
    pub gross_usd: f64,
    pub gas_usd: f64,
    pub gas_used: u64,
    pub gas_price: u128,
}

impl Store {
    pub fn is_live_send(&self, id: i64) -> Result<bool> {
        Ok(self
            .connection()
            .query_row("SELECT mode='live' FROM sends WHERE id=?", [id], |r| {
                r.get(0)
            })?)
    }
    pub fn reset_failures(&self) -> Result<()> {
        reset(self.connection())
    }
    pub fn unresolved_send(&self) -> Result<Option<(i64, Address, u64)>> {
        stuck(self.connection())
    }
    pub fn release_send(&self, id: i64) -> Result<()> {
        release(self.connection(), id)
    }
}

impl From<&crate::store::TrialRecord> for Candidate {
    fn from(r: &crate::store::TrialRecord) -> Self {
        let gross_usd = r.profit_usd.unwrap_or(f64::NAN);
        Self {
            protocol: r.protocol,
            borrower: r.borrower,
            state_block: r.state_block,
            debt: r.debt,
            collateral: r.collateral,
            repay: r.repay,
            path: r.path.clone(),
            profit: r.profit.unwrap_or_default(),
            gross_usd,
            gas_usd: gross_usd - r.net_usd.unwrap_or(f64::NAN),
            gas_used: if r.gas_estimated { r.gas_used } else { 0 },
            gas_price: r.gas_price,
        }
    }
}
