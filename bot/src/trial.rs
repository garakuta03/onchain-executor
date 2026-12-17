use crate::{
    abi::{
        AAVE_POOL, AaveAddressesProvider, AaveDataProvider, AaveOracle, AavePool, AaveV3Liquidator,
        COMPTROLLER, Contracts, DUMMY_OWNER, SIM_ADDRESS, TokenMetadata, VBNB, VaiLiquidator,
        VenusLiquidator, WBNB,
    },
    borrowers::{
        Account, Position, load_accounts,
        multicall::{Call3, MULTICALL3, aggregate3Call},
    },
    rpc::{Rpc, RpcError},
    store::{Protocol, TrialRecord},
};
use alloy::{
    primitives::{Address, Bytes, U256, address},
    sol,
    sol_types::{Revert, SolCall, SolError},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, future::join_all, stream};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    time::{SystemTime, UNIX_EPOCH},
};

const QUOTER: Address = address!("0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997");
pub(crate) const USDT: Address = address!("0x55d398326f99059ff775485246999027b3197955");
pub(crate) const VAI: Address = address!("0x4BD17003473389A42DAF6a0a729f6Fdb328BbBd7");
const FEES: [u32; 4] = [100, 500, 2500, 10000];
const WAD: U256 = U256::from_limbs([1_000_000_000_000_000_000, 0, 0, 0]);
const AAVE_USD: u64 = 100_000_000;

sol! {
    interface MarketToken {
        function underlying() external view returns (address);
        function borrowBalanceStored(address borrower) external view returns (uint256);
    }
    function closeFactorMantissa() external view returns (uint256);
    function quoteExactInput(bytes path, uint256 amountIn) external returns (
        uint256 amountOut, uint160[] sqrtPriceX96AfterList,
        uint32[] initializedTicksCrossedList, uint256 gasEstimate
    );
    error ProfitTooLow(uint256 profit, uint256 minProfit);
    error VenusError(uint256 code);
    error NotFlashPool();
    error BadInitiator();
    error ZeroAddress();
}

pub fn aave_close_limit(
    health_factor: U256,
    reserve_debt: U256,
    total_debt_base: U256,
    debt_price: U256,
    debt_unit: U256,
    collateral_base: U256,
) -> U256 {
    let minimum = U256::from(2_000 * AAVE_USD);
    if debt_price.is_zero() || debt_unit.is_zero() {
        return U256::ZERO;
    }
    if health_factor <= WAD * U256::from(95) / U256::from(100)
        || reserve_debt * debt_price / debt_unit < minimum
        || collateral_base < minimum
    {
        return reserve_debt;
    }
    let half = total_debt_base.div_ceil(U256::from(2));
    reserve_debt.min(half * debt_unit / debt_price)
}

pub fn aave_avoid_dust(
    repay: U256,
    reserve_debt: U256,
    limit: U256,
    debt_price: U256,
    debt_unit: U256,
) -> U256 {
    if repay >= reserve_debt || debt_price.is_zero() || debt_unit.is_zero() {
        return repay;
    }
    let minimum = (U256::from(1_000 * AAVE_USD) * debt_unit).div_ceil(debt_price);
    if reserve_debt - repay >= minimum {
        return repay;
    }
    if limit == reserve_debt {
        return reserve_debt;
    }
    reserve_debt.saturating_sub(minimum).min(limit)
}

pub fn repay_sizes(limit: U256) -> [U256; 3] {
    [limit, limit / U256::from(2), limit / U256::from(4)]
}

pub fn pairs(position: &Position) -> Vec<(Address, Address)> {
    let top_two = |assets: &[(Address, U256, f64)], exclude_vai: bool| {
        let mut assets = assets.to_vec();
        assets.retain(|asset| !exclude_vai || asset.0 != VAI);
        assets.sort_by(|a, b| b.2.total_cmp(&a.2));
        assets
            .into_iter()
            .take(2)
            .map(|asset| asset.0)
            .collect::<Vec<_>>()
    };
    let collateral = top_two(&position.collaterals, false);
    top_two(&position.debts, true)
        .into_iter()
        .flat_map(|debt| collateral.iter().map(move |&asset| (debt, asset)))
        .collect()
}

/// VAI pairs are tried by a separate record-only job, so they can never delay
/// or displace the trials that may be sent.
pub fn vai_pairs(position: &Position) -> Vec<(Address, Address)> {
    if !position.debts.iter().any(|asset| asset.0 == VAI) {
        return Vec::new();
    }
    let mut collateral = position.collaterals.clone();
    collateral.sort_by(|a, b| b.2.total_cmp(&a.2));
    collateral
        .into_iter()
        .take(2)
        .map(|asset| (VAI, asset.0))
        .collect()
}

pub fn candidate_paths(collateral: Address, debt: Address) -> Vec<Bytes> {
    if collateral == debt {
        return Vec::new();
    }
    let mut paths = Vec::new();
    for fee in FEES {
        let mut path = collateral.to_vec();
        path.extend_from_slice(&fee.to_be_bytes()[1..]);
        path.extend_from_slice(debt.as_slice());
        paths.push(path.into());
    }
    for intermediate in [WBNB, USDT] {
        if intermediate == collateral || intermediate == debt {
            continue;
        }
        for first_fee in FEES {
            for second_fee in FEES {
                let mut path = collateral.to_vec();
                path.extend_from_slice(&first_fee.to_be_bytes()[1..]);
                path.extend_from_slice(intermediate.as_slice());
                path.extend_from_slice(&second_fee.to_be_bytes()[1..]);
                path.extend_from_slice(debt.as_slice());
                paths.push(path.into());
            }
        }
    }
    paths
}

pub fn net_usd(
    profit: U256,
    debt_price_usd: f64,
    debt_decimals: u8,
    gas_used: u64,
    gas_price: u128,
    bnb_usd: f64,
) -> f64 {
    profit_usd(profit, debt_price_usd, debt_decimals)
        - gas_used as f64 * gas_price as f64 / 1e18 * bnb_usd
}

fn profit_usd(profit: U256, debt_price_usd: f64, debt_decimals: u8) -> f64 {
    f64::from(profit) / 10f64.powi(i32::from(debt_decimals)) * debt_price_usd
}

#[derive(Clone, Copy, Debug)]
pub enum At {
    Block(u64),
    /// Live trials keep their state pinned to the triggering head.
    LiveBlock(u64),
    MidBlock {
        block: u64,
        tx_index: u64,
    },
}

impl At {
    pub(crate) fn block(self) -> u64 {
        match self {
            Self::Block(block) | Self::LiveBlock(block) | Self::MidBlock { block, .. } => block,
        }
    }
}

/// Reuse across trials on the same network. Prices and balances are read per trial.
#[derive(Default)]
pub struct TrialCache {
    oracle: Option<Address>,
    reserves: Option<Vec<Address>>,
    underlying: HashMap<Address, Address>,
    decimals: HashMap<Address, u8>,
    paths: HashMap<(Address, Address, usize), Bytes>,
    /// The live repay cap. Larger repay limits are shrunk to fit under it, so
    /// every simulated size can actually be sent.
    pub(crate) repay_cap_usd: Option<f64>,
    pub(crate) excluded_debts: HashSet<Address>,
    /// Try only the VAI pairs. A cache never switches between the two.
    pub(crate) vai: bool,
}

pub struct FixedInputs {
    pub repay: U256,
    pub debt: Address,
    pub collateral: Address,
    pub path: Bytes,
    pub gas_price: u128,
}

pub fn best(records: &[TrialRecord]) -> Option<&TrialRecord> {
    records
        .iter()
        .filter(|r| r.error.is_none() && r.net_usd.is_some_and(f64::is_finite))
        .max_by(|a, b| a.net_usd.unwrap().total_cmp(&b.net_usd.unwrap()))
}

#[derive(Clone, Copy)]
pub(crate) struct State<'a> {
    pub(crate) rpc: &'a Rpc,
    pub(crate) at: At,
}

#[derive(Debug)]
struct Quote {
    path: Bytes,
    complete: bool,
}

impl State<'_> {
    fn block_params(&self, tx: &Value, overrides: &Value) -> Value {
        let mut params = vec![tx.clone(), json!(format!("{:#x}", self.at.block()))];
        if !overrides.is_null() {
            params.push(overrides.clone());
        }
        json!(params)
    }

    async fn call(&self, mut tx: Value, overrides: &Value) -> Result<Bytes> {
        let value = match self.at {
            At::Block(_) | At::LiveBlock(_) => {
                self.rpc
                    .call("eth_call", self.block_params(&tx, overrides))
                    .await?
            }
            At::MidBlock { block, tx_index } => {
                tx["from"] = json!(DUMMY_OWNER);
                tx["gas"] = json!("0xe4e1c0");
                let empty = json!({});
                let overrides = if overrides.is_null() {
                    &empty
                } else {
                    overrides
                };
                let reply = self
                    .rpc
                    .call(
                        "eth_callMany",
                        json!([
                            [{"transactions":[tx]}],
                            {"blockNumber":format!("{block:#x}"),"transactionIndex":tx_index},
                            overrides
                        ]),
                    )
                    .await?;
                let result = &reply[0][0];
                if let Some(error) = result.get("error") {
                    let text = error
                        .as_str()
                        .or_else(|| error["message"].as_str())
                        .unwrap_or_default();
                    let data = error["data"]
                        .as_str()
                        .or_else(|| error["data"]["data"].as_str())
                        .or_else(|| text.split_whitespace().find(|part| part.starts_with("0x")))
                        .or_else(|| {
                            (text.len() >= 8 && text.bytes().all(|byte| byte.is_ascii_hexdigit()))
                                .then_some(text)
                        });
                    if let Some(bytes) = data.and_then(|data| parse_bytes(data).ok()) {
                        return Err(RpcError::Revert(bytes).into());
                    }
                    if text.to_ascii_lowercase().contains("revert") {
                        return Err(anyhow::Error::new(RpcError::Revert(Bytes::new()))
                            .context(self.rpc.redact_error(text)));
                    }
                    ensure!(
                        !text.is_empty(),
                        "eth_callMany returned a transaction error"
                    );
                    bail!("eth_callMany: {}", self.rpc.redact_error(text));
                }
                result["value"].clone()
            }
        };
        parse_bytes(value.as_str().context("missing call result bytes")?)
    }

    pub(crate) async fn read<C: SolCall>(&self, to: Address, call: C) -> Result<C::Return> {
        let bytes = self
            .call(
                json!({"to":to,"data":Bytes::from(call.abi_encode())}),
                &Value::Null,
            )
            .await?;
        C::abi_decode_returns_validate(&bytes).with_context(|| C::SIGNATURE)
    }

    pub(crate) async fn underlying(&self, protocol: Protocol, asset: Address) -> Result<Address> {
        match protocol {
            Protocol::Aave => Ok(asset),
            Protocol::Venus if asset == VBNB => Ok(WBNB),
            // VAI is not flash loanable: VaiLiquidator borrows USDT and buys it.
            Protocol::Venus if asset == VAI => Ok(USDT),
            Protocol::Venus => self.read(asset, MarketToken::underlyingCall {}).await,
        }
    }

    pub(crate) async fn oracle(&self) -> Result<Address> {
        let provider = self
            .read(AAVE_POOL, AavePool::ADDRESSES_PROVIDERCall {})
            .await?;
        self.read(provider, AaveAddressesProvider::getPriceOracleCall {})
            .await
    }

    pub(crate) async fn aggregate(
        &self,
        calls: Vec<Call3>,
    ) -> Result<Vec<crate::borrowers::multicall::CallResult>> {
        let count = calls.len();
        let results = self.read(MULTICALL3, aggregate3Call { calls }).await?;
        ensure!(results.len() == count, "multicall result count mismatch");
        Ok(results)
    }

    pub(crate) async fn aggregate_heavy(
        &self,
        calls: Vec<Call3>,
    ) -> Result<Vec<crate::borrowers::multicall::CallResult>> {
        if matches!(self.at, At::MidBlock { .. }) {
            return self.aggregate(calls).await;
        }
        let count = calls.len();
        let data = Bytes::from(aggregate3Call { calls }.abi_encode());
        let value = self
            .rpc
            .call_heavy_batch(
                self.block_params(&json!({"to": MULTICALL3, "data": data}), &Value::Null),
            )
            .await?;
        let bytes = parse_bytes(value.as_str().context("missing call result bytes")?)?;
        let results = aggregate3Call::abi_decode_returns_validate(&bytes)?;
        ensure!(results.len() == count, "multicall result count mismatch");
        Ok(results)
    }

    async fn quote(&self, collateral: Address, debt: Address, amount_in: U256) -> Result<Quote> {
        let paths = candidate_paths(collateral, debt);
        let mut groups = paths.chunks(10).collect::<Vec<_>>();
        let mut best = None;
        let mut dropped = None;
        while !groups.is_empty() {
            let replies = join_all(groups.iter().map(|paths| {
                self.aggregate(
                    paths
                        .iter()
                        .map(|path| {
                            subcall(
                                QUOTER,
                                quoteExactInputCall {
                                    path: path.clone(),
                                    amountIn: amount_in,
                                },
                            )
                        })
                        .collect(),
                )
            }))
            .await;
            let mut retry = Vec::new();
            for (paths, reply) in groups.into_iter().zip(replies) {
                match reply {
                    Ok(results) => {
                        for (path, result) in paths.iter().zip(results) {
                            if !result.success {
                                continue;
                            }
                            match decode_subcall::<quoteExactInputCall>(&result) {
                                Ok(out)
                                    if best
                                        .as_ref()
                                        .is_none_or(|&(amount, _)| out.amountOut > amount) =>
                                {
                                    best = Some((out.amountOut, path));
                                }
                                Ok(_) => {}
                                Err(error) => {
                                    dropped.get_or_insert(error);
                                }
                            }
                        }
                    }
                    Err(err)
                        if matches!(
                            err.downcast_ref::<RpcError>(),
                            Some(RpcError::Lagging | RpcError::Rate)
                        ) =>
                    {
                        return Err(err);
                    }
                    Err(_) if paths.len() > 1 => {
                        let (first, second) = paths.split_at(paths.len() / 2);
                        retry.extend([first, second]);
                    }
                    Err(error) => {
                        dropped.get_or_insert(error);
                    }
                }
            }
            groups = retry;
        }
        match best {
            Some((_, path)) => Ok(Quote {
                path: path.clone(),
                complete: dropped.is_none(),
            }),
            None => {
                Err(dropped.unwrap_or_else(|| anyhow::anyhow!("no candidate swap path quoted")))
            }
        }
    }
}

fn subcall(target: Address, call: impl SolCall) -> Call3 {
    Call3 {
        target,
        allowFailure: true,
        callData: call.abi_encode().into(),
    }
}

fn decode_subcall<C: SolCall>(
    result: &crate::borrowers::multicall::CallResult,
) -> Result<C::Return> {
    ensure!(result.success, "{} multicall subcall failed", C::SIGNATURE);
    Ok(C::abi_decode_returns_validate(&result.returnData)?)
}

fn lagging(error: &anyhow::Error) -> bool {
    error.downcast_ref::<RpcError>() == Some(&RpcError::Lagging)
}

type AccountData = <AavePool::getUserAccountDataCall as SolCall>::Return;

struct Snapshot {
    prices: HashMap<Address, U256>,
    balances: HashMap<Address, U256>,
    aave: Option<AccountData>,
    venus_factor: U256,
}

impl Snapshot {
    fn price(&self, asset: Address) -> Result<U256> {
        self.prices
            .get(&asset)
            .copied()
            .filter(|price| !price.is_zero())
            .with_context(|| format!("missing price for {asset}"))
    }
}

#[derive(Clone, Copy)]
struct Pricing {
    debt: f64,
    bnb: f64,
    decimals: u8,
}

fn parse_bytes(text: &str) -> Result<Bytes> {
    Ok(Bytes::from(alloy::hex::decode(text)?))
}

fn quantity(value: Value) -> Result<u128> {
    let digits = value
        .as_str()
        .and_then(|value| value.strip_prefix("0x"))
        .context("invalid RPC quantity")?;
    Ok(u128::from_str_radix(digits, 16)?)
}

fn revert_reason(data: &Bytes) -> String {
    if let Ok(error) = Revert::abi_decode(data) {
        return error.reason;
    }
    for (selector, name) in [
        (ProfitTooLow::SELECTOR, "ProfitTooLow"),
        (VenusError::SELECTOR, "VenusError"),
        (crate::abi::NotOwner::SELECTOR, "NotOwner"),
        (NotFlashPool::SELECTOR, "NotFlashPool"),
        (BadInitiator::SELECTOR, "BadInitiator"),
        (ZeroAddress::SELECTOR, "ZeroAddress"),
    ] {
        if data.starts_with(&selector) {
            return format!("{name} ({data})");
        }
    }
    format!("execution reverted ({data})")
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

struct Attempt<'a> {
    state: State<'a>,
    account: &'a Account,
    contracts: &'a Contracts,
    head_received_ms: u64,
    started_ms: u64,
}

impl Attempt<'_> {
    fn record(
        &self,
        debt: Address,
        collateral: Address,
        repay: U256,
        gas_price: u128,
    ) -> TrialRecord {
        TrialRecord {
            path: Default::default(),
            protocol: self.account.protocol,
            borrower: self.account.borrower,
            state_block: self.state.at.block(),
            head_received_ms: self.head_received_ms,
            started_ms: self.started_ms,
            finished_ms: 0,
            debt,
            collateral,
            repay,
            profit: None,
            profit_usd: None,
            gas_used: match self.account.protocol {
                Protocol::Venus => 2_756_699,
                Protocol::Aave => 727_147,
            },
            gas_estimated: false,
            gas_price,
            net_usd: None,
            error: None,
            partial_quote: false,
        }
    }

    fn finish(&self, mut rec: TrialRecord, result: Result<()>) -> TrialRecord {
        if let Err(err) = result {
            rec.error = Some(match err.downcast_ref::<RpcError>() {
                Some(RpcError::Revert(data)) if !data.is_empty() => {
                    self.state.rpc.redact_error(&revert_reason(data))
                }
                _ => self.state.rpc.redact_error(&format!("{err:#}")),
            });
        }
        if rec.finished_ms == 0 {
            rec.finished_ms = now_ms();
        }
        self.state.rpc.log_trial(json!({
            "protocol":rec.protocol.as_str(),"borrower":rec.borrower,"state_block":rec.state_block,
            "debt":rec.debt,"collateral":rec.collateral,"repay":rec.repay,
            "net_usd":rec.net_usd,"gas_estimated":rec.gas_estimated
        }), rec.error.as_deref());
        rec
    }

    async fn simulate(
        &self,
        rec: &mut TrialRecord,
        path: Bytes,
        pricing: Option<Pricing>,
    ) -> Result<()> {
        rec.path = path.clone();
        let (data, code) = match rec.protocol {
            Protocol::Venus if rec.debt == VAI => (
                VaiLiquidator::liquidateCall {
                    borrower: rec.borrower,
                    vaiAmount: rec.repay,
                    vCollateral: rec.collateral,
                    minProfit: U256::ZERO,
                    path,
                }
                .abi_encode(),
                &self.contracts.vai_code,
            ),
            Protocol::Venus => (
                VenusLiquidator::liquidateCall {
                    vDebt: rec.debt,
                    borrower: rec.borrower,
                    repayAmount: rec.repay,
                    vCollateral: rec.collateral,
                    minProfit: U256::ZERO,
                    path,
                }
                .abi_encode(),
                &self.contracts.venus_code,
            ),
            Protocol::Aave => (
                AaveV3Liquidator::liquidateCall {
                    collateralAsset: rec.collateral,
                    debtAsset: rec.debt,
                    borrower: rec.borrower,
                    repayAmount: rec.repay,
                    minProfit: U256::ZERO,
                    path,
                }
                .abi_encode(),
                &self.contracts.aave_code,
            ),
        };
        let tx = json!({"from":DUMMY_OWNER,"to":SIM_ADDRESS,"data":Bytes::from(data)});
        let overrides = json!({(SIM_ADDRESS.to_string()):{"code":code}});
        let estimate = async {
            if matches!(self.state.at, At::Block(_) | At::LiveBlock(_)) {
                let value = self
                    .state
                    .rpc
                    .call("eth_estimateGas", self.state.block_params(&tx, &overrides))
                    .await
                    .ok()?;
                return u64::try_from(quantity(value).ok()?)
                    .ok()
                    .filter(|&gas| gas != 0);
            }
            None
        };
        let (bytes, gas) = tokio::join!(self.state.call(tx.clone(), &overrides), estimate);
        let profit = AaveV3Liquidator::liquidateCall::abi_decode_returns_validate(&bytes?)?;
        rec.profit = Some(profit);
        if let Some(gas) = gas {
            rec.gas_used = gas;
            rec.gas_estimated = true;
        }
        if let Some(pricing) = pricing {
            Self::apply_pricing(rec, pricing);
        }
        Ok(())
    }

    fn apply_pricing(rec: &mut TrialRecord, pricing: Pricing) {
        let profit = rec.profit.expect("simulation succeeded");
        rec.profit_usd = Some(profit_usd(profit, pricing.debt, pricing.decimals));
        rec.net_usd = Some(net_usd(
            profit,
            pricing.debt,
            pricing.decimals,
            rec.gas_used,
            rec.gas_price,
            pricing.bnb,
        ));
    }

    async fn fixed(&self, input: &FixedInputs, cache: &mut TrialCache) -> Result<Vec<TrialRecord>> {
        let mut rec = self.record(input.debt, input.collateral, input.repay, input.gas_price);
        let result = async {
            ensure!(!input.repay.is_zero(), "zero repay amount");
            let debt = if rec.protocol == Protocol::Aave {
                rec.debt
            } else if let Some(&asset) = cache.underlying.get(&rec.debt) {
                asset
            } else {
                let asset = self.state.underlying(rec.protocol, rec.debt).await?;
                cache.underlying.insert(rec.debt, asset);
                asset
            };
            if rec.protocol == Protocol::Venus {
                self.reserves(cache).await?;
                ensure!(
                    cache
                        .reserves
                        .as_ref()
                        .is_some_and(|list| list.contains(&debt)),
                    "DebtNotOnAave ({debt})"
                );
            }
            self.simulate(&mut rec, input.path.clone(), None).await?;
            self.snapshot(cache, &[debt], &[], false)
                .await?
                .pricing(cache, debt)
                .map(|pricing| Self::apply_pricing(&mut rec, pricing))
        }
        .await;
        if result.as_ref().is_err_and(lagging) {
            return Err(result.unwrap_err());
        }
        Ok(vec![self.finish(rec, result)])
    }

    async fn reserves(&self, cache: &mut TrialCache) -> Result<()> {
        if cache.reserves.is_none() {
            cache.reserves = Some(
                self.state
                    .read(AAVE_POOL, AavePool::getReservesListCall {})
                    .await?,
            );
        }
        Ok(())
    }

    async fn snapshot(
        &self,
        cache: &mut TrialCache,
        assets: &[Address],
        markets: &[Address],
        automatic: bool,
    ) -> Result<Snapshot> {
        let state = &self.state;
        let protocol = self.account.protocol;
        let borrower = self.account.borrower;
        let oracle = match cache.oracle {
            Some(oracle) => oracle,
            None => {
                let oracle = state.oracle().await?;
                cache.oracle = Some(oracle);
                oracle
            }
        };
        let mut calls = Vec::new();
        let mut price_assets = vec![WBNB];
        for &asset in assets {
            if !price_assets.contains(&asset) {
                price_assets.push(asset);
            }
        }
        calls.extend(
            price_assets
                .iter()
                .map(|&asset| subcall(oracle, AaveOracle::getAssetPriceCall { asset })),
        );
        let missing = assets
            .iter()
            .copied()
            .filter(|asset| !cache.decimals.contains_key(asset))
            .collect::<Vec<_>>();
        calls.extend(
            missing
                .iter()
                .map(|&asset| subcall(asset, TokenMetadata::decimalsCall {})),
        );
        let mid_aave =
            automatic && protocol == Protocol::Aave && matches!(state.at, At::MidBlock { .. });
        if automatic {
            match protocol {
                Protocol::Venus => {
                    calls.push(subcall(COMPTROLLER, closeFactorMantissaCall {}));
                    calls.extend(markets.iter().filter(|&&debt| debt != VAI).map(|&debt| {
                        subcall(debt, MarketToken::borrowBalanceStoredCall { borrower })
                    }));
                }
                Protocol::Aave => {
                    calls.push(subcall(
                        AAVE_POOL,
                        AavePool::getUserAccountDataCall { user: borrower },
                    ));
                    if mid_aave {
                        let provider = state
                            .read(AAVE_POOL, AavePool::ADDRESSES_PROVIDERCall {})
                            .await?;
                        let data = state
                            .read(provider, AaveAddressesProvider::getPoolDataProviderCall {})
                            .await?;
                        calls.extend(markets.iter().map(|&asset| {
                            subcall(
                                data,
                                AaveDataProvider::getUserReserveDataCall {
                                    asset,
                                    user: borrower,
                                },
                            )
                        }));
                    }
                }
            }
        }
        let replies = state.aggregate(calls).await?;
        let mut replies = replies.iter();
        let mut snapshot = Snapshot {
            prices: HashMap::new(),
            balances: HashMap::new(),
            aave: None,
            venus_factor: U256::ZERO,
        };
        for asset in price_assets {
            if let Ok(price) =
                decode_subcall::<AaveOracle::getAssetPriceCall>(replies.next().unwrap())
            {
                snapshot.prices.insert(asset, price);
            }
        }
        for asset in missing {
            if let Ok(decimals) =
                decode_subcall::<TokenMetadata::decimalsCall>(replies.next().unwrap())
            {
                cache.decimals.insert(asset, decimals);
            }
        }
        if automatic {
            match protocol {
                Protocol::Venus => {
                    snapshot.venus_factor =
                        decode_subcall::<closeFactorMantissaCall>(replies.next().unwrap())?;
                    // VAI has no borrowBalanceStored: the account read already holds it.
                    if markets.contains(&VAI) {
                        snapshot
                            .balances
                            .insert(VAI, holding(&self.account.position.debts, VAI)?.1);
                    }
                    for &market in markets.iter().filter(|&&market| market != VAI) {
                        if let Ok(balance) = decode_subcall::<MarketToken::borrowBalanceStoredCall>(
                            replies.next().unwrap(),
                        ) {
                            snapshot.balances.insert(market, balance);
                        }
                    }
                }
                Protocol::Aave => {
                    snapshot.aave = Some(decode_subcall::<AavePool::getUserAccountDataCall>(
                        replies.next().unwrap(),
                    )?);
                    for &market in markets {
                        let balance = if mid_aave {
                            decode_subcall::<AaveDataProvider::getUserReserveDataCall>(
                                replies.next().unwrap(),
                            )
                            .map(|data| data.currentStableDebt + data.currentVariableDebt)
                            .ok()
                        } else {
                            Some(holding(&self.account.position.debts, market)?.1)
                        };
                        if let Some(balance) = balance {
                            snapshot.balances.insert(market, balance);
                        }
                    }
                }
            }
        }
        Ok(snapshot)
    }

    fn sizes(
        &self,
        snapshot: &Snapshot,
        cache: &TrialCache,
        debt: Address,
        debt_asset: Address,
        collateral: Address,
    ) -> Result<[U256; 3]> {
        let balance = *snapshot
            .balances
            .get(&debt)
            .context("missing debt balance")?;
        // Just under the cap, so the gate's own rounding cannot reject it.
        let cap = match cache.repay_cap_usd {
            Some(usd) => {
                U256::from((usd * AAVE_USD as f64) as u128) * cache.unit(debt_asset)?
                    / snapshot.price(debt_asset)?
                    * U256::from(999)
                    / U256::from(1000)
            }
            None => U256::MAX,
        };
        let Some(data) = &snapshot.aave else {
            let limit = balance * snapshot.venus_factor / WAD;
            return Ok(repay_sizes(limit.min(cap)));
        };
        let unit = cache.unit(debt)?;
        let price = snapshot.price(debt)?;
        let collateral_base = holding(&self.account.position.collaterals, collateral)?.1
            * snapshot.price(collateral)?
            / cache.unit(collateral)?;
        let limit = aave_close_limit(
            data.healthFactor,
            balance,
            data.totalDebtBase,
            price,
            unit,
            collateral_base,
        );
        Ok(repay_sizes(limit.min(cap)).map(|repay| {
            if repay.is_zero() {
                repay
            } else {
                aave_avoid_dust(repay, balance, limit, price, unit)
            }
        }))
    }

    async fn auto(&self, cache: &mut TrialCache) -> Result<Vec<(TrialRecord, Result<()>)>> {
        let mut pairs = if cache.vai {
            vai_pairs(&self.account.position)
        } else {
            pairs(&self.account.position)
        };
        pairs.retain(|(debt, _)| !cache.excluded_debts.contains(debt));
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let protocol = self.account.protocol;
        let state = &self.state;
        let mut markets = Vec::new();
        for &(debt, collateral) in &pairs {
            for market in [debt, collateral] {
                if !markets.contains(&market) {
                    markets.push(market);
                }
            }
        }
        let mut underlying_errors = HashMap::new();
        if protocol == Protocol::Venus {
            let missing = markets
                .iter()
                .copied()
                .filter(|market| !cache.underlying.contains_key(market));
            for (market, result) in
                join_all(missing.map(|market| async move {
                    (market, state.underlying(protocol, market).await)
                }))
                .await
            {
                match result {
                    Ok(asset) => {
                        cache.underlying.insert(market, asset);
                    }
                    Err(error) => {
                        underlying_errors.insert(market, error);
                    }
                }
            }
            self.reserves(cache).await?;
        }
        let underlying = markets
            .iter()
            .filter_map(|market| cache.underlying.get(market).map(|asset| (*market, *asset)))
            .collect::<HashMap<_, _>>();
        let asset = |market| match protocol {
            Protocol::Aave => Some(market),
            Protocol::Venus => underlying.get(&market).copied(),
        };
        let mut assets = markets
            .iter()
            .filter_map(|&market| asset(market))
            .collect::<Vec<_>>();
        assets.sort_unstable();
        assets.dedup();
        let mut debts = pairs.iter().map(|pair| pair.0).collect::<Vec<_>>();
        debts.dedup();
        let (gas, snapshot) = tokio::join!(
            state.rpc.call("eth_gasPrice", json!([])),
            self.snapshot(cache, &assets, &debts, true),
        );
        let gas_price = quantity(gas?)?;
        let snapshot = snapshot?;
        let mut records = Vec::new();
        let mut work = Vec::new();
        let mut missing_paths = HashMap::new();
        for (debt, collateral) in pairs {
            let setup = (|| {
                let debt_asset = asset(debt).context("missing debt underlying")?;
                if protocol == Protocol::Venus {
                    ensure!(
                        cache
                            .reserves
                            .as_ref()
                            .is_some_and(|list| list.contains(&debt_asset)),
                        "DebtNotOnAave ({debt_asset})"
                    );
                }
                let collateral_asset =
                    asset(collateral).context("missing collateral underlying")?;
                let pricing = snapshot.pricing(cache, debt_asset)?;
                let sizes = self.sizes(&snapshot, cache, debt, debt_asset, collateral)?;
                ensure!(!sizes[0].is_zero(), "zero repay limit");
                Ok::<_, anyhow::Error>((debt_asset, collateral_asset, pricing, sizes))
            })();
            let (debt_asset, collateral_asset, pricing, sizes) = match setup {
                Ok(setup) => setup,
                Err(error) => {
                    let error = if [debt, collateral]
                        .iter()
                        .any(|market| underlying_errors.get(market).is_some_and(lagging))
                    {
                        RpcError::Lagging.into()
                    } else {
                        error
                    };
                    records.push((
                        self.record(debt, collateral, U256::ZERO, gas_price),
                        Err(error),
                    ));
                    continue;
                }
            };
            let mut tried = Vec::new();
            for repay in sizes {
                if repay.is_zero() || tried.contains(&repay) {
                    continue;
                }
                tried.push(repay);
                let rec = self.record(debt, collateral, repay, gas_price);
                let key = if collateral_asset == debt_asset {
                    None
                } else {
                    match self.quote_amount(debt, collateral, repay) {
                        Ok(amount) => {
                            let key = (collateral_asset, debt_asset, amount.to_string().len());
                            if !cache.paths.contains_key(&key) {
                                missing_paths.entry(key).or_insert(amount);
                            }
                            Some(key)
                        }
                        Err(error) => {
                            records.push((rec, Err(error)));
                            continue;
                        }
                    }
                };
                work.push((rec, pricing, key));
            }
        }
        let mut quote_errors = HashMap::new();
        let mut partial_paths = HashMap::new();
        let quotes = stream::iter(missing_paths)
            .map(|(key @ (collateral, debt, _), amount)| async move {
                (key, state.quote(collateral, debt, amount).await)
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        for (key, result) in quotes {
            match result {
                Ok(quote) if quote.complete => {
                    cache.paths.insert(key, quote.path);
                }
                Ok(quote) => {
                    partial_paths.insert(key, quote.path);
                }
                Err(error) => {
                    quote_errors.insert(key, error);
                }
            }
        }
        let paths = &cache.paths;
        let errors = &quote_errors;
        let partial = &partial_paths;
        let mut computed = stream::iter(work.into_iter().enumerate())
            .map(|(index, (mut rec, pricing, key))| async move {
                rec.partial_quote = key.is_some_and(|key| partial.contains_key(&key));
                let result = match key {
                    None => self.simulate(&mut rec, Bytes::new(), Some(pricing)).await,
                    Some(key) => match paths.get(&key).or_else(|| partial.get(&key)) {
                        Some(path) => self.simulate(&mut rec, path.clone(), Some(pricing)).await,
                        None if errors.get(&key).is_some_and(lagging) => {
                            Err(RpcError::Lagging.into())
                        }
                        None => Err(anyhow::anyhow!("{:#}", errors[&key])),
                    },
                };
                rec.finished_ms = now_ms();
                (index, key, rec, result)
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        computed.sort_unstable_by_key(|(index, ..)| *index);
        for (_, key, rec, result) in computed {
            if let Some(key) = key
                && result.as_ref().is_err_and(|error| {
                    matches!(error.downcast_ref::<RpcError>(), Some(RpcError::Revert(_)))
                })
            {
                cache.paths.remove(&key);
            }
            records.push((rec, result));
        }
        Ok(records)
    }

    fn quote_amount(&self, debt: Address, collateral: Address, repay: U256) -> Result<U256> {
        let (_, debt_amount, debt_usd) = holding(&self.account.position.debts, debt)?;
        let (_, collateral_amount, collateral_usd) =
            holding(&self.account.position.collaterals, collateral)?;
        let amount = f64::from(repay)
            * (debt_usd / f64::from(debt_amount))
            * (f64::from(collateral_amount) / collateral_usd)
            * 1.05;
        ensure!(amount.is_finite() && amount >= 1.0, "invalid quote amount");
        Ok(U256::from(amount))
    }
}

impl TrialCache {
    pub(crate) fn vai() -> Self {
        Self {
            vai: true,
            ..Self::default()
        }
    }

    fn unit(&self, asset: Address) -> Result<U256> {
        let decimals = *self
            .decimals
            .get(&asset)
            .context("missing token decimals")?;
        U256::from(10)
            .checked_pow(U256::from(decimals))
            .context("invalid token decimals")
    }
}

impl Snapshot {
    fn pricing(&self, cache: &TrialCache, asset: Address) -> Result<Pricing> {
        Ok(Pricing {
            debt: f64::from(self.price(asset)?) / AAVE_USD as f64,
            bnb: f64::from(self.price(WBNB)?) / AAVE_USD as f64,
            decimals: *cache
                .decimals
                .get(&asset)
                .context("missing token decimals")?,
        })
    }
}

async fn run(
    attempt: &Attempt<'_>,
    fixed: Option<&FixedInputs>,
    cache: &mut TrialCache,
) -> Result<(Vec<TrialRecord>, bool)> {
    if let Some(input) = fixed {
        return attempt
            .fixed(input, cache)
            .await
            .map(|records| (records, false));
    }
    let mut lag = false;
    let mut records = Vec::new();
    for (record, result) in attempt.auto(cache).await? {
        lag |= result.as_ref().is_err_and(lagging);
        records.push(attempt.finish(record, result));
    }
    Ok((records, lag))
}

fn holding(assets: &[(Address, U256, f64)], asset: Address) -> Result<(Address, U256, f64)> {
    assets
        .iter()
        .copied()
        .find(|entry| entry.0 == asset)
        .context("missing position holding")
}

pub async fn trial(
    rpc: &Rpc,
    contracts: &Contracts,
    account: &Account,
    at: At,
    fixed: Option<FixedInputs>,
    head_received_ms: u64,
    cache: &mut TrialCache,
) -> Vec<TrialRecord> {
    let mut attempt = Attempt {
        state: State { rpc, at },
        account,
        contracts,
        head_received_ms,
        started_ms: now_ms(),
    };
    let retry = async |attempt: &mut Attempt<'_>| {
        // Resolve latest once and pin all reads and simulations to that block.
        let latest = rpc
            .call("eth_getBlockByNumber", json!(["latest", false]))
            .await?;
        let block = u64::try_from(quantity(latest["number"].clone())?)?;
        attempt.state.at = At::Block(block);
        Ok::<_, anyhow::Error>(block)
    };
    let result = run(&attempt, fixed.as_ref(), cache).await;
    let should_retry = matches!(at, At::Block(_))
        && !rpc.is_archive()
        && match &result {
            Ok((_, lag)) => *lag,
            Err(error) => lagging(error),
        };
    let mut completed = Vec::new();
    let result = if should_retry {
        if let Ok((records, _)) = result {
            completed = records;
        }
        match retry(&mut attempt).await {
            Ok(block) if fixed.is_none() => {
                match load_accounts(rpc, account.protocol, &[account.borrower], block)
                    .await
                    .pop()
                {
                    Some(Ok(account)) => {
                        run(
                            &Attempt {
                                account: &account,
                                ..attempt
                            },
                            fixed.as_ref(),
                            cache,
                        )
                        .await
                    }
                    Some(Err((_, error))) => Err(anyhow::anyhow!(error)),
                    None => Err(anyhow::anyhow!("missing latest account")),
                }
            }
            Ok(_) => run(&attempt, fixed.as_ref(), cache).await,
            Err(err) => Err(err),
        }
    } else {
        result
    };
    completed.extend(result.map(|(records, _)| records).unwrap_or_else(|err| {
        let mut rec = match fixed {
            Some(input) => {
                attempt.record(input.debt, input.collateral, input.repay, input.gas_price)
            }
            None => attempt.record(Address::ZERO, Address::ZERO, U256::ZERO, 0),
        };
        // A second lag failure is a trial error, just like other RPC failures.
        rec.error = Some(rpc.redact_error(&format!("{err:#}")));
        vec![attempt.finish(rec, Ok(()))]
    }));
    completed
}

#[cfg(test)]
mod tests;
