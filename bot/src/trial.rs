use crate::{
    abi::{
        AAVE_POOL, AaveAddressesProvider, AaveOracle, AavePool, AaveV3Liquidator, COMPTROLLER,
        Contracts, DUMMY_OWNER, SIM_ADDRESS, TokenMetadata, VBNB, VenusLiquidator, WBNB,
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
use futures_util::future::join_all;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    time::{SystemTime, UNIX_EPOCH},
};

const QUOTER: Address = address!("0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997");
const USDT: Address = address!("0x55d398326f99059ff775485246999027b3197955");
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
    let top_two = |assets: &[(Address, U256, f64)]| {
        let mut assets = assets.to_vec();
        assets.sort_by(|a, b| b.2.total_cmp(&a.2));
        assets
            .into_iter()
            .take(2)
            .map(|asset| asset.0)
            .collect::<Vec<_>>()
    };
    let collateral = top_two(&position.collaterals);
    top_two(&position.debts)
        .into_iter()
        .flat_map(|debt| collateral.iter().map(move |&asset| (debt, asset)))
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
    MidBlock { block: u64, tx_index: u64 },
}

impl At {
    fn block(self) -> u64 {
        match self {
            Self::Block(block) | Self::MidBlock { block, .. } => block,
        }
    }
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
struct State<'a> {
    rpc: &'a Rpc,
    at: At,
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
            At::Block(_) => {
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

    async fn read<C: SolCall>(&self, to: Address, call: C) -> Result<C::Return> {
        let bytes = self
            .call(
                json!({"to":to,"data":Bytes::from(call.abi_encode())}),
                &Value::Null,
            )
            .await?;
        C::abi_decode_returns_validate(&bytes).with_context(|| C::SIGNATURE)
    }

    async fn underlying(&self, protocol: Protocol, asset: Address) -> Result<Address> {
        match protocol {
            Protocol::Aave => Ok(asset),
            Protocol::Venus if asset == VBNB => Ok(WBNB),
            Protocol::Venus => self.read(asset, MarketToken::underlyingCall {}).await,
        }
    }

    async fn oracle(&self) -> Result<Address> {
        let provider = self
            .read(AAVE_POOL, AavePool::ADDRESSES_PROVIDERCall {})
            .await?;
        self.read(provider, AaveAddressesProvider::getPriceOracleCall {})
            .await
    }

    async fn price(&self, oracle: Address, asset: Address) -> Result<U256> {
        let price = self
            .read(oracle, AaveOracle::getAssetPriceCall { asset })
            .await?;
        ensure!(!price.is_zero(), "missing price for {asset}");
        Ok(price)
    }

    async fn quote(&self, collateral: Address, debt: Address, amount_in: U256) -> Result<Bytes> {
        let paths = candidate_paths(collateral, debt);
        let groups = join_all(paths.chunks(10).map(|paths| async move {
            let calls = paths
                .iter()
                .map(|path| Call3 {
                    target: QUOTER,
                    allowFailure: true,
                    callData: quoteExactInputCall {
                        path: path.clone(),
                        amountIn: amount_in,
                    }
                    .abi_encode()
                    .into(),
                })
                .collect();
            let results = self.read(MULTICALL3, aggregate3Call { calls }).await?;
            ensure!(
                results.len() == paths.len(),
                "quote multicall result count mismatch"
            );
            Ok::<_, anyhow::Error>(
                results
                    .into_iter()
                    .zip(paths)
                    .filter(|(result, _)| result.success),
            )
        }))
        .await;
        let mut best = None;
        for group in groups {
            for (result, path) in group? {
                let amount =
                    quoteExactInputCall::abi_decode_returns_validate(&result.returnData)?.amountOut;
                if best.as_ref().is_none_or(|&(out, _)| amount > out) {
                    best = Some((amount, path));
                }
            }
        }
        best.map(|(_, path)| path.clone())
            .context("no candidate swap path quoted")
    }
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
        }
    }

    fn finish(&self, mut rec: TrialRecord, result: Result<()>) -> Result<TrialRecord> {
        if let Err(err) = result {
            rec.error = Some(match err.downcast_ref::<RpcError>() {
                Some(RpcError::Lagging) => return Err(err),
                Some(RpcError::Revert(data)) => self.state.rpc.redact_error(&revert_reason(data)),
                _ => self.state.rpc.redact_error(&format!("{err:#}")),
            });
        }
        rec.finished_ms = now_ms();
        self.state.rpc.log_trial(json!({
            "protocol":rec.protocol.as_str(),"borrower":rec.borrower,"state_block":rec.state_block,
            "debt":rec.debt,"collateral":rec.collateral,"repay":rec.repay,
            "net_usd":rec.net_usd,"gas_estimated":rec.gas_estimated
        }), rec.error.as_deref());
        Ok(rec)
    }

    async fn simulate(
        &self,
        rec: &mut TrialRecord,
        debt_asset: Address,
        path: Bytes,
    ) -> Result<()> {
        let (data, code) = match rec.protocol {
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
        let bytes = self.state.call(tx.clone(), &overrides).await?;
        let profit = AaveV3Liquidator::liquidateCall::abi_decode_returns_validate(&bytes)?;
        rec.profit = Some(profit);
        if let At::Block(_) = self.state.at
            && let Ok(value) = self
                .state
                .rpc
                .call("eth_estimateGas", self.state.block_params(&tx, &overrides))
                .await
            && let Ok(gas) = quantity(value).and_then(|gas| Ok(u64::try_from(gas)?))
            && gas != 0
        {
            rec.gas_used = gas;
            rec.gas_estimated = true;
        }

        let oracle = self.state.oracle().await?;
        let (price, bnb, decimals) = tokio::try_join!(
            self.state.price(oracle, debt_asset),
            self.state.price(oracle, WBNB),
            self.state.read(debt_asset, TokenMetadata::decimalsCall {}),
        )?;
        let price = f64::from(price) / AAVE_USD as f64;
        let bnb = f64::from(bnb) / AAVE_USD as f64;
        rec.profit_usd = Some(profit_usd(profit, price, decimals));
        rec.net_usd = Some(net_usd(
            profit,
            price,
            decimals,
            rec.gas_used,
            rec.gas_price,
            bnb,
        ));
        Ok(())
    }

    async fn require_flash_reserve(&self, debt: Address) -> Result<()> {
        let reserves = self
            .state
            .read(AAVE_POOL, AavePool::getReservesListCall {})
            .await?;
        ensure!(reserves.contains(&debt), "DebtNotOnAave ({debt})");
        Ok(())
    }

    async fn fixed(&self, input: &FixedInputs) -> Result<Vec<TrialRecord>> {
        let mut rec = self.record(input.debt, input.collateral, input.repay, input.gas_price);
        let result = async {
            ensure!(!input.repay.is_zero(), "zero repay amount");
            let debt = self.state.underlying(rec.protocol, rec.debt).await?;
            if rec.protocol == Protocol::Venus {
                self.require_flash_reserve(debt).await?;
            }
            self.simulate(&mut rec, debt, input.path.clone()).await
        }
        .await;
        Ok(vec![self.finish(rec, result)?])
    }

    async fn sizes(&self, debt: Address, collateral: Address) -> Result<[U256; 3]> {
        let state = &self.state;
        match self.account.protocol {
            Protocol::Venus => {
                let (balance, factor) = tokio::try_join!(
                    state.read(
                        debt,
                        MarketToken::borrowBalanceStoredCall {
                            borrower: self.account.borrower
                        }
                    ),
                    state.read(COMPTROLLER, closeFactorMantissaCall {}),
                )?;
                Ok(repay_sizes(balance * factor / WAD))
            }
            Protocol::Aave => {
                let oracle = state.oracle().await?;
                let (data, price, collateral_price, decimals, collateral_decimals) = tokio::try_join!(
                    state.read(
                        AAVE_POOL,
                        AavePool::getUserAccountDataCall {
                            user: self.account.borrower
                        }
                    ),
                    state.price(oracle, debt),
                    state.price(oracle, collateral),
                    state.read(debt, TokenMetadata::decimalsCall {}),
                    state.read(collateral, TokenMetadata::decimalsCall {}),
                )?;
                let unit = U256::from(10)
                    .checked_pow(U256::from(decimals))
                    .context("invalid debt decimals")?;
                let collateral_unit = U256::from(10)
                    .checked_pow(U256::from(collateral_decimals))
                    .context("invalid collateral decimals")?;
                let balance = holding(&self.account.position.debts, debt)?.1;
                let collateral_base = holding(&self.account.position.collaterals, collateral)?.1
                    * collateral_price
                    / collateral_unit;
                let limit = aave_close_limit(
                    data.healthFactor,
                    balance,
                    data.totalDebtBase,
                    price,
                    unit,
                    collateral_base,
                );
                Ok(repay_sizes(limit).map(|repay| {
                    if repay.is_zero() {
                        repay
                    } else {
                        aave_avoid_dust(repay, balance, limit, price, unit)
                    }
                }))
            }
        }
    }

    async fn auto(&self) -> Result<Vec<TrialRecord>> {
        let pairs = pairs(&self.account.position);
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let gas_price = quantity(self.state.rpc.call("eth_gasPrice", json!([])).await?)?;
        let mut paths = HashMap::new();
        let mut records = Vec::new();
        for (debt, collateral) in pairs {
            let setup = async {
                let debt_asset = self.state.underlying(self.account.protocol, debt).await?;
                if self.account.protocol == Protocol::Venus {
                    self.require_flash_reserve(debt_asset).await?;
                }
                let collateral_asset = self
                    .state
                    .underlying(self.account.protocol, collateral)
                    .await?;
                let sizes = self.sizes(debt, collateral).await?;
                Ok::<_, anyhow::Error>((debt_asset, collateral_asset, sizes))
            }
            .await;
            let (debt_asset, collateral_asset, sizes) = match setup {
                Ok(setup) => setup,
                Err(err) => {
                    records.push(self.finish(
                        self.record(debt, collateral, U256::ZERO, gas_price),
                        Err(err),
                    )?);
                    continue;
                }
            };
            let mut tried = Vec::new();
            for repay in sizes {
                if repay.is_zero() || tried.contains(&repay) {
                    continue;
                }
                tried.push(repay);
                let mut rec = self.record(debt, collateral, repay, gas_price);
                let result = async {
                    let path = if collateral_asset == debt_asset {
                        Bytes::new()
                    } else {
                        let (_, debt_amount, debt_usd) =
                            holding(&self.account.position.debts, debt)?;
                        let (_, collateral_amount, collateral_usd) =
                            holding(&self.account.position.collaterals, collateral)?;
                        let amount_in = f64::from(repay) / f64::from(debt_amount) * debt_usd * 1.05
                            / collateral_usd
                            * f64::from(collateral_amount);
                        ensure!(
                            amount_in.is_finite() && amount_in >= 1.0,
                            "invalid quote amount"
                        );
                        let amount_in = U256::from(amount_in);
                        let key = (collateral_asset, debt_asset, amount_in.to_string().len());
                        if let Some(path) = paths.get(&key) {
                            Bytes::clone(path)
                        } else {
                            let path = self
                                .state
                                .quote(collateral_asset, debt_asset, amount_in)
                                .await?;
                            paths.insert(key, path.clone());
                            path
                        }
                    };
                    self.simulate(&mut rec, debt_asset, path).await
                }
                .await;
                records.push(self.finish(rec, result)?);
            }
            if tried.is_empty() {
                records.push(self.finish(
                    self.record(debt, collateral, U256::ZERO, gas_price),
                    Err(anyhow::anyhow!("zero repay limit")),
                )?);
            }
        }
        Ok(records)
    }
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
) -> Vec<TrialRecord> {
    let mut attempt = Attempt {
        state: State { rpc, at },
        account,
        contracts,
        head_received_ms,
        started_ms: now_ms(),
    };
    let run = async |attempt: &Attempt<'_>| match &fixed {
        Some(input) => attempt.fixed(input).await,
        None => attempt.auto().await,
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
    let result = run(&attempt).await;
    let result = match result {
        Err(err)
            if err.downcast_ref::<RpcError>() == Some(&RpcError::Lagging)
                && matches!(at, At::Block(_))
                && !rpc.is_archive() =>
        {
            match retry(&mut attempt).await {
                Ok(block) if fixed.is_none() => {
                    match load_accounts(rpc, account.protocol, &[account.borrower], block)
                        .await
                        .pop()
                    {
                        Some(Ok(account)) => {
                            run(&Attempt {
                                account: &account,
                                ..attempt
                            })
                            .await
                        }
                        Some(Err((_, error))) => Err(anyhow::anyhow!(error)),
                        None => Err(anyhow::anyhow!("missing latest account")),
                    }
                }
                Ok(_) => run(&attempt).await,
                Err(err) => Err(err),
            }
        }
        result => result,
    };
    result.unwrap_or_else(|err| {
        let mut rec = match fixed {
            Some(input) => {
                attempt.record(input.debt, input.collateral, input.repay, input.gas_price)
            }
            None => attempt.record(Address::ZERO, Address::ZERO, U256::ZERO, 0),
        };
        // A second lag failure is a trial error, just like other RPC failures.
        rec.error = Some(rpc.redact_error(&format!("{err:#}")));
        attempt.finish(rec, Ok(())).into_iter().collect()
    })
}

#[cfg(test)]
mod tests;
