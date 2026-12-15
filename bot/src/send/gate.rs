use super::Candidate;
#[derive(Debug, Clone, Copy)]
pub struct Limits {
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
            min_gross_usd: 25.,
            max_gas_ratio: 0.1,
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
    if c.gas_usd > c.gross_usd * l.max_gas_ratio {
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
