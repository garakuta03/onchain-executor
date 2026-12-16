use super::{
    Address, Protocol, Rpc, U256,
    multicall::{Calls, gather, metadata, read, run, run_at},
};
use crate::abi::{
    AAVE_POOL, AaveAddressesProvider as Provider, AaveDataProvider, AaveOracle, AavePool as Pool,
    COMPTROLLER, TokenMetadata, VToken, VaiController, VenusComptroller as Venus, VenusOracle,
};
use crate::judge::{aave_health, venus_health_with_debt};
use crate::trial::At;
use anyhow::{Context, Result, ensure};
use tokio::time::Instant;

const INITIAL_ACCOUNT_CHUNK: usize = 500;

#[derive(Debug, Default)]
pub struct Position {
    /// Venus uses vToken addresses and raw underlying amounts. Aave uses reserve addresses.
    pub debts: Vec<(Address, U256, f64)>,
    pub collaterals: Vec<(Address, U256, f64)>,
}

#[derive(Debug)]
pub struct Account {
    pub protocol: Protocol,
    pub borrower: Address,
    pub health: f64,
    pub debt_usd: f64,
    pub position: Position,
}

pub async fn load_accounts(
    rpc: &Rpc,
    protocol: Protocol,
    borrowers: &[Address],
    block: u64,
) -> Vec<Result<Account, (Address, String)>> {
    load_accounts_until(rpc, protocol, borrowers, block, None).await
}

pub(crate) async fn load_accounts_until(
    rpc: &Rpc,
    protocol: Protocol,
    borrowers: &[Address],
    block: u64,
    deadline: Option<Instant>,
) -> Vec<Result<Account, (Address, String)>> {
    load_accounts_at(rpc, protocol, borrowers, At::Block(block), deadline).await
}

pub(crate) async fn load_accounts_at(
    rpc: &Rpc,
    protocol: Protocol,
    borrowers: &[Address],
    at: At,
    deadline: Option<Instant>,
) -> Vec<Result<Account, (Address, String)>> {
    let mut results = Vec::with_capacity(borrowers.len());
    for borrowers in borrowers.chunks(INITIAL_ACCOUNT_CHUNK) {
        let chunk = run_at(rpc, at, deadline, |calls| async move {
            let market = match Market::load(&calls, protocol).await {
                Ok(market) => market,
                Err(error) => {
                    let message = format!("{error:#}");
                    return borrowers
                        .iter()
                        .map(|&address| Err((address, message.clone())))
                        .collect();
                }
            };
            gather(borrowers.iter().map(|&borrower| {
                let market = &market;
                let calls = &calls;
                async move {
                    let (health, debt_usd, position) = market
                        .account(calls, borrower)
                        .await
                        .map_err(|error| (borrower, format!("{error:#}")))?;
                    Ok(Account {
                        protocol,
                        borrower,
                        health,
                        debt_usd,
                        position,
                    })
                }
            }))
            .await
        })
        .await;
        results.extend(chunk);
    }
    results
}

#[derive(Debug)]
pub enum Health {
    Venus { liquidity: U256, shortfall: U256 },
    Aave { health: f64, debt_usd: f64 },
}

/// Returns one reading per input in order. Venus readings use the caller's
/// cached debt to compute health between position refreshes.
pub async fn load_health(
    rpc: &Rpc,
    borrowers: &[(Protocol, Address)],
    block: u64,
    deadline: Instant,
) -> Vec<Result<Health, (Address, String)>> {
    run(rpc, block, Some(deadline), |calls| async move {
        gather(borrowers.iter().map(|&(protocol, borrower)| {
            let calls = &calls;
            async move {
                let result = match protocol {
                    Protocol::Venus => {
                        venus_liquidity(calls, borrower)
                            .await
                            .map(|data| Health::Venus {
                                liquidity: data.liquidity,
                                shortfall: data.shortfall,
                            })
                    }
                    Protocol::Aave => read(
                        calls,
                        AAVE_POOL,
                        Pool::getUserAccountDataCall { user: borrower },
                    )
                    .await
                    .map(|data| Health::Aave {
                        health: aave_health(data.healthFactor),
                        debt_usd: f64::from(data.totalDebtBase) / 1e8,
                    }),
                };
                result.map_err(|error| (borrower, format!("{error:#}")))
            }
        }))
        .await
    })
    .await
}

/// Returns raw oracle prices in input order. Use vToken addresses for Venus
/// and reserve addresses for Aave. Warm oracle metadata allows a single batch
/// for up to 500 distinct reads within the calldata limit.
pub async fn load_prices(
    rpc: &Rpc,
    assets: &[(Protocol, Address)],
    block: u64,
) -> Vec<Result<U256, (Address, String)>> {
    load_prices_until(rpc, assets, block, None).await
}

pub(crate) async fn load_prices_until(
    rpc: &Rpc,
    assets: &[(Protocol, Address)],
    block: u64,
    deadline: Option<Instant>,
) -> Vec<Result<U256, (Address, String)>> {
    run(rpc, block, deadline, |calls| async move {
        gather(assets.iter().map(|&(protocol, asset)| {
            let calls = &calls;
            async move {
                let result = async {
                    let oracle = read_oracle(calls, protocol).await?;
                    read_price(calls, protocol, oracle, asset).await
                }
                .await;
                result.map_err(|error| (asset, format!("{error:#}")))
            }
        }))
        .await
    })
    .await
}

async fn read_oracle(calls: &Calls<'_>, protocol: Protocol) -> Result<Address> {
    match protocol {
        Protocol::Venus => metadata(calls, COMPTROLLER, Venus::oracleCall {}).await,
        Protocol::Aave => {
            let provider = metadata(calls, AAVE_POOL, Pool::ADDRESSES_PROVIDERCall {}).await?;
            metadata(calls, provider, Provider::getPriceOracleCall {}).await
        }
    }
}

async fn read_price(
    calls: &Calls<'_>,
    protocol: Protocol,
    oracle: Address,
    asset: Address,
) -> Result<U256> {
    match protocol {
        Protocol::Venus => {
            read(
                calls,
                oracle,
                VenusOracle::getUnderlyingPriceCall { vToken: asset },
            )
            .await
        }
        Protocol::Aave => read(calls, oracle, AaveOracle::getAssetPriceCall { asset }).await,
    }
}

async fn venus_liquidity(
    calls: &Calls<'_>,
    borrower: Address,
) -> Result<Venus::getAccountLiquidityReturn> {
    let data = read(
        calls,
        COMPTROLLER,
        Venus::getAccountLiquidityCall { borrower },
    )
    .await?;
    ensure!(data.error.is_zero(), "Venus liquidity error {}", data.error);
    Ok(data)
}

enum Market {
    Venus {
        oracle: Address,
    },
    Aave {
        oracle: Address,
        provider: Address,
        reserves: Vec<Address>,
    },
}

impl Market {
    async fn load(calls: &Calls<'_>, protocol: Protocol) -> Result<Self> {
        match protocol {
            Protocol::Venus => Ok(Self::Venus {
                oracle: read_oracle(calls, Protocol::Venus).await?,
            }),
            Protocol::Aave => {
                let (provider, reserves) = tokio::try_join!(
                    metadata(calls, AAVE_POOL, Pool::ADDRESSES_PROVIDERCall {}),
                    metadata(calls, AAVE_POOL, Pool::getReservesListCall {}),
                )?;
                let (oracle, provider) = tokio::try_join!(
                    metadata(calls, provider, Provider::getPriceOracleCall {}),
                    metadata(calls, provider, Provider::getPoolDataProviderCall {}),
                )?;
                Ok(Self::Aave {
                    oracle,
                    provider,
                    reserves,
                })
            }
        }
    }

    async fn account(&self, calls: &Calls<'_>, borrower: Address) -> Result<(f64, f64, Position)> {
        match self {
            Self::Venus { oracle } => venus_account(calls, *oracle, borrower).await,
            Self::Aave {
                oracle,
                provider,
                reserves,
            } => aave_account(calls, *oracle, *provider, reserves, borrower).await,
        }
    }
}

async fn venus_account(
    calls: &Calls<'_>,
    oracle: Address,
    borrower: Address,
) -> Result<(f64, f64, Position)> {
    let (assets, liquidity, vai) = tokio::try_join!(
        read(calls, COMPTROLLER, Venus::getAssetsInCall { borrower }),
        venus_liquidity(calls, borrower),
        read(calls, COMPTROLLER, Venus::mintedVAIsCall { borrower }),
    )?;
    let (holdings, vai_token) = tokio::join!(
        gather(assets.into_iter().map(|token| async move {
            let (snapshot, price) = tokio::join!(
                read(calls, token, VToken::getAccountSnapshotCall { borrower }),
                read_price(calls, Protocol::Venus, oracle, token),
            );
            let snapshot = snapshot?;
            ensure!(
                snapshot.error.is_zero(),
                "Venus snapshot error {} for {token}",
                snapshot.error
            );
            if snapshot.debt.is_zero() && snapshot.balance.is_zero() {
                return Ok(None);
            }
            let price = price?;
            ensure!(!price.is_zero(), "missing Venus price for {token}");
            Ok(Some((token, snapshot, price)))
        })),
        async {
            if vai.is_zero() {
                return Ok(None);
            }
            let controller = metadata(calls, COMPTROLLER, Venus::vaiControllerCall {}).await?;
            metadata(calls, controller, VaiController::getVAIAddressCall {})
                .await
                .map(Some)
        }
    );
    let mut position = Position::default();
    for holding in holdings {
        let Some((token, snapshot, price)) = holding? else {
            continue;
        };
        // Venus oracle prices incorporate underlying decimals.
        let usd = |amount: U256| f64::from(amount) * f64::from(price) / 1e36;
        if !snapshot.debt.is_zero() {
            position
                .debts
                .push((token, snapshot.debt, usd(snapshot.debt)));
        }
        if !snapshot.balance.is_zero() {
            let amount = snapshot
                .balance
                .checked_mul(snapshot.exchangeRate)
                .context("Venus collateral amount overflow")?
                / U256::from(10u64.pow(18));
            position.collaterals.push((token, amount, usd(amount)));
        }
    }
    if let Some(token) = vai_token? {
        position.debts.push((token, vai, f64::from(vai) / 1e18));
    }
    let debt_usd: f64 = position.debts.iter().map(|&(_, _, usd)| usd).sum();
    let health = if debt_usd == 0.0 {
        f64::INFINITY
    } else {
        venus_health_with_debt(liquidity.liquidity, liquidity.shortfall, debt_usd * 1e18)
    };
    Ok((health, debt_usd, position))
}

async fn aave_account(
    calls: &Calls<'_>,
    oracle: Address,
    provider: Address,
    reserves: &[Address],
    borrower: Address,
) -> Result<(f64, f64, Position)> {
    let (configuration, account) = tokio::try_join!(
        read(
            calls,
            AAVE_POOL,
            Pool::getUserConfigurationCall { user: borrower }
        ),
        read(
            calls,
            AAVE_POOL,
            Pool::getUserAccountDataCall { user: borrower }
        ),
    )?;
    let holdings = gather((0..128u16).filter_map(|id| {
        let borrowing = configuration.bit(usize::from(id) * 2);
        let collateral = configuration.bit(usize::from(id) * 2 + 1);
        (borrowing || collateral).then_some(async move {
            // Dropped reserves leave gaps in the IDs, while getReservesList compacts them.
            let asset = metadata(calls, AAVE_POOL, Pool::getReserveAddressByIdCall { id }).await?;
            ensure!(
                reserves.contains(&asset),
                "missing Aave reserve for ID {id}"
            );
            let (data, price, decimals) = tokio::try_join!(
                read(
                    calls,
                    provider,
                    AaveDataProvider::getUserReserveDataCall {
                        asset,
                        user: borrower
                    }
                ),
                read_price(calls, Protocol::Aave, oracle, asset),
                metadata(calls, asset, TokenMetadata::decimalsCall {}),
            )?;
            ensure!(!price.is_zero(), "missing Aave price for {asset}");
            Ok((asset, borrowing, collateral, data, price, decimals))
        })
    }))
    .await;
    let mut position = Position::default();
    for holding in holdings {
        let (asset, borrowing, collateral, data, price, decimals) = holding?;
        let usd = |amount: U256| {
            f64::from(amount) / 10f64.powi(i32::from(decimals)) * f64::from(price) / 1e8
        };
        if borrowing {
            let debt = data
                .currentStableDebt
                .checked_add(data.currentVariableDebt)
                .context("Aave debt amount overflow")?;
            if !debt.is_zero() {
                position.debts.push((asset, debt, usd(debt)));
            }
        }
        if collateral && data.usageAsCollateralEnabled && !data.currentATokenBalance.is_zero() {
            let amount = data.currentATokenBalance;
            position.collaterals.push((asset, amount, usd(amount)));
        }
    }
    Ok((
        aave_health(account.healthFactor),
        f64::from(account.totalDebtBase) / 1e8,
        position,
    ))
}

/// Eligibility and oracle dependencies without reading collateral amounts or
/// constructing positions.
pub(crate) struct Screen {
    pub debt_assets: Vec<Address>,
    pub health: f64,
    pub debt_usd: f64,
    pub assets: Vec<Address>,
}

pub(crate) async fn load_venus_markets(
    rpc: &Rpc,
    block: u64,
    deadline: Instant,
) -> Result<Vec<Address>> {
    run(rpc, block, Some(deadline), |calls| async move {
        metadata(&calls, COMPTROLLER, Venus::getAllMarketsCall {}).await
    })
    .await
}

pub(crate) async fn load_market_assets(
    rpc: &Rpc,
    block: u64,
    deadline: Instant,
) -> [Result<Vec<Address>>; 2] {
    run(rpc, block, Some(deadline), |calls| async move {
        let (venus, aave) = tokio::join!(
            metadata(&calls, COMPTROLLER, Venus::getAllMarketsCall {}),
            metadata(&calls, AAVE_POOL, Pool::getReservesListCall {}),
        );
        [venus, aave]
    })
    .await
}

pub(crate) async fn screen_accounts(
    rpc: &Rpc,
    borrowers: &[(Protocol, Address)],
    block: u64,
    deadline: Instant,
) -> Vec<Result<Screen>> {
    run(rpc, block, Some(deadline), |calls| async move {
        gather(borrowers.iter().map(|&(protocol, borrower)| {
            let calls = &calls;
            async move {
                match protocol {
                    Protocol::Venus => screen_venus(calls, borrower).await,
                    Protocol::Aave => screen_aave(calls, borrower).await,
                }
            }
        }))
        .await
    })
    .await
}

async fn screen_venus(calls: &Calls<'_>, borrower: Address) -> Result<Screen> {
    let (assets, vai, oracle) = tokio::try_join!(
        read(calls, COMPTROLLER, Venus::getAssetsInCall { borrower }),
        read(calls, COMPTROLLER, Venus::mintedVAIsCall { borrower }),
        read_oracle(calls, Protocol::Venus),
    )?;
    let debts = gather(assets.iter().map(|&asset| async move {
        let (debt, price) = tokio::join!(
            read(calls, asset, VToken::borrowBalanceStoredCall { borrower }),
            read_price(calls, Protocol::Venus, oracle, asset),
        );
        let debt = debt?;
        if debt.is_zero() {
            return Ok(0.0);
        }
        let price = price?;
        ensure!(!price.is_zero(), "missing Venus price for {asset}");
        Ok::<_, anyhow::Error>(f64::from(debt) * f64::from(price) / 1e36)
    }))
    .await;
    let debts = debts.into_iter().collect::<Result<Vec<_>>>()?;
    let debt_assets = assets
        .iter()
        .zip(&debts)
        .filter_map(|(&asset, &debt)| (debt > 0.0).then_some(asset))
        .collect();
    let debt_usd = f64::from(vai) / 1e18 + debts.into_iter().sum::<f64>();
    let health = if debt_usd >= crate::config::floors().debt {
        let liquidity = venus_liquidity(calls, borrower).await?;
        venus_health_with_debt(liquidity.liquidity, liquidity.shortfall, debt_usd * 1e18)
    } else {
        f64::INFINITY
    };
    Ok(Screen {
        health,
        debt_usd,
        debt_assets,
        assets: if debt_usd > 0.0 { assets } else { Vec::new() },
    })
}

async fn screen_aave(calls: &Calls<'_>, borrower: Address) -> Result<Screen> {
    let account = read(
        calls,
        AAVE_POOL,
        Pool::getUserAccountDataCall { user: borrower },
    )
    .await?;
    let mut assets = Vec::new();
    let mut debt_assets = Vec::new();
    if !account.totalDebtBase.is_zero() {
        let configuration = read(
            calls,
            AAVE_POOL,
            Pool::getUserConfigurationCall { user: borrower },
        )
        .await?;
        let reserves = gather((0..128u16).filter_map(|id| {
            let bit = usize::from(id) * 2;
            (configuration.bit(bit) || configuration.bit(bit + 1)).then_some(async move {
                let asset =
                    metadata(calls, AAVE_POOL, Pool::getReserveAddressByIdCall { id }).await?;
                Ok::<_, anyhow::Error>((asset, configuration.bit(bit)))
            })
        }))
        .await;
        for reserve in reserves {
            let (asset, borrowing) = reserve?;
            assets.push(asset);
            if borrowing {
                debt_assets.push(asset);
            }
        }
    }
    Ok(Screen {
        health: aave_health(account.healthFactor),
        debt_usd: f64::from(account.totalDebtBase) / 1e8,
        assets,
        debt_assets,
    })
}

#[cfg(test)]
#[path = "account_tests.rs"]
mod tests;
