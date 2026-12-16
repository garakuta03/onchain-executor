use super::Candidate;
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct Limits {
    pub max_repay_usd: f64,
    pub max_gas_gwei: f64,
    pub min_gross_usd: f64,
    pub max_gas_ratio: f64,
    pub daily_loss_usd: f64,
    pub max_failures: u32,
    pub max_block_lag: u64,
    pub cooldown_ms: u64,
    pub receipt_timeout_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_repay_usd: 2000.,
            max_gas_gwei: 3.,
            min_gross_usd: 1.,
            max_gas_ratio: 0.5,
            daily_loss_usd: 5.,
            max_failures: 3,
            max_block_lag: 2,
            cooldown_ms: 60000,
            receipt_timeout_ms: 30000,
        }
    }
}
#[derive(Default, Debug, Copy, Clone)]
pub struct Context {
    pub head_block: u64,
    pub stop_file: bool,
    pub in_flight: bool,
    pub failed_gas_usd: f64,
    pub consecutive_failures: u32,
    pub last_send_ms: Option<u64>,
    pub now_ms: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Skip {
    NotArmed,
    Disabled,
    Simulation,
    RepayCap,
    GasCap,
    Gross,
    Gas,
    DailyLoss,
    Failures,
    InFlight,
    Lag,
    Cooldown,
    Stop,
    Unavailable,
}
impl Skip {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotArmed => "not armed",
            Self::Disabled => "reconciliation",
            Self::Simulation => "simulation_failed",
            Self::RepayCap => "repay_cap",
            Self::GasCap => "gas_cap",
            Self::Gross => "min_gross",
            Self::Gas => "gas_ratio",
            Self::DailyLoss => "daily_loss",
            Self::Failures => "consecutive_failures",
            Self::InFlight => "in_flight",
            Self::Lag => "block_lag",
            Self::Cooldown => "cooldown",
            Self::Stop => "stop_file",
            Self::Unavailable => "unavailable",
        }
    }
}
pub fn gate(l: &Limits, c: &Candidate, x: &Context) -> Result<(), Skip> {
    if x.stop_file {
        return Err(Skip::Stop);
    }
    if x.in_flight {
        return Err(Skip::InFlight);
    }
    if [
        c.gross_usd,
        c.gas_usd,
        x.failed_gas_usd,
        l.min_gross_usd,
        l.max_gas_ratio,
        l.daily_loss_usd,
    ]
    .iter()
    .any(|v| !v.is_finite() || *v < 0.)
        || c.gross_usd == 0.
        || c.gas_usd == 0.
        || c.gas_used == 0
        || c.gas_price == 0
        || c.profit.is_zero()
        || c.repay.is_zero()
        || x.head_block < c.state_block
    {
        return Err(Skip::Unavailable);
    }
    if c.gross_usd < l.min_gross_usd {
        return Err(Skip::Gross);
    }
    let gas_limit = super::sender::gas_limit(c.gas_used).map_err(|_| Skip::Unavailable)?;
    if c.gas_usd > c.gross_usd * l.max_gas_ratio
        || c.gas_usd * gas_limit as f64 >= c.gross_usd * c.gas_used as f64
    {
        return Err(Skip::Gas);
    }
    if x.failed_gas_usd + c.gas_usd * 1.2 > l.daily_loss_usd {
        return Err(Skip::DailyLoss);
    }
    if x.consecutive_failures >= l.max_failures {
        return Err(Skip::Failures);
    }
    if x.head_block - c.state_block >= l.max_block_lag {
        return Err(Skip::Lag);
    }
    if x.last_send_ms
        .is_some_and(|t| x.now_ms.saturating_sub(t) < l.cooldown_ms)
    {
        return Err(Skip::Cooldown);
    }
    Ok(())
}

// The liquidation contract pays profit in the debt token. Both amounts
// therefore use the same USD price and token decimals.
pub(super) fn live_caps(l: &Limits, c: &Candidate) -> Result<(), Skip> {
    use alloy::primitives::{U256, U512};
    let (n, d) = super::sender::scaled_amount(c.profit, l.max_repay_usd, c.gross_usd)
        .map_err(|_| Skip::Unavailable)?;
    if U512::from(c.repay) > n / d {
        return Err(Skip::RepayCap);
    }
    let (n, d) = super::sender::scaled_amount(U256::from(1_000_000_000), l.max_gas_gwei, 1.)
        .map_err(|_| Skip::Unavailable)?;
    if U512::from(c.gas_price) > n / d {
        return Err(Skip::GasCap);
    }
    Ok(())
}
