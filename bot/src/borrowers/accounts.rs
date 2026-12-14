use super::{Address, Protocol, Rpc, U256};
use crate::abi::{
    AAVE_POOL, AaveAddressesProvider as Provider, AaveDataProvider, AaveOracle, AavePool as Pool,
    COMPTROLLER, TokenMetadata, VToken, VaiController, VenusComptroller as Venus, VenusOracle,
    read,
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};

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
    if borrowers.is_empty() {
        return Vec::new();
    }
    let market = match Market::load(rpc, protocol, block).await {
        Ok(market) => market,
        Err(error) => {
            let message = format!("{error:#}");
            return borrowers
                .iter()
                .map(|&address| Err((address, message.clone())))
                .collect();
        }
    };
    let market = &market;
    stream::iter(borrowers.iter().copied())
        .map(|borrower| async move {
            let (health, debt_usd, position) = market
                .account(rpc, borrower, block)
                .await
                .map_err(|error| (borrower, format!("{error:#}")))?;
            Ok(Account {
                protocol,
                borrower,
                health,
                debt_usd,
                position,
            })
        })
        .buffered(8)
        .collect()
        .await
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
    async fn load(rpc: &Rpc, protocol: Protocol, block: u64) -> Result<Self> {
        match protocol {
            Protocol::Venus => Ok(Self::Venus {
                oracle: read(rpc, COMPTROLLER, block, Venus::oracleCall {}).await?,
            }),
            Protocol::Aave => {
                let provider = read(rpc, AAVE_POOL, block, Pool::ADDRESSES_PROVIDERCall {}).await?;
                let (oracle, provider, reserves) = tokio::try_join!(
                    read(rpc, provider, block, Provider::getPriceOracleCall {}),
                    read(rpc, provider, block, Provider::getPoolDataProviderCall {}),
                    read(rpc, AAVE_POOL, block, Pool::getReservesListCall {}),
                )?;
                Ok(Self::Aave {
                    oracle,
                    provider,
                    reserves,
                })
            }
        }
    }

    async fn account(
        &self,
        rpc: &Rpc,
        borrower: Address,
        block: u64,
    ) -> Result<(f64, f64, Position)> {
        match self {
            Self::Venus { oracle } => venus_account(rpc, *oracle, borrower, block).await,
            Self::Aave {
                oracle,
                provider,
                reserves,
            } => aave_account(rpc, *oracle, *provider, reserves, borrower, block).await,
        }
    }
}

async fn venus_account(
    rpc: &Rpc,
    oracle: Address,
    borrower: Address,
    block: u64,
) -> Result<(f64, f64, Position)> {
    let (assets, liquidity, vai) = tokio::try_join!(
        read(rpc, COMPTROLLER, block, Venus::getAssetsInCall { borrower }),
        read(
            rpc,
            COMPTROLLER,
            block,
            Venus::getAccountLiquidityCall { borrower }
        ),
        read(rpc, COMPTROLLER, block, Venus::mintedVAIsCall { borrower }),
    )?;
    ensure!(
        liquidity.error.is_zero(),
        "Venus liquidity error {}",
        liquidity.error
    );
    let mut position = Position::default();
    for v_token in assets {
        let snapshot = read(
            rpc,
            v_token,
            block,
            VToken::getAccountSnapshotCall { borrower },
        )
        .await?;
        ensure!(
            snapshot.error.is_zero(),
            "Venus snapshot error {} for {v_token}",
            snapshot.error
        );
        if snapshot.debt.is_zero() && snapshot.balance.is_zero() {
            continue;
        }
        let price = read(
            rpc,
            oracle,
            block,
            VenusOracle::getUnderlyingPriceCall { vToken: v_token },
        )
        .await?;
        ensure!(!price.is_zero(), "missing Venus price for {v_token}");
        // Both amounts are in raw underlying units after applying the exchange rate.
        let usd = |amount: U256| f64::from(amount) * f64::from(price) / 1e36;
        if !snapshot.debt.is_zero() {
            position
                .debts
                .push((v_token, snapshot.debt, usd(snapshot.debt)));
        }
        if !snapshot.balance.is_zero() {
            let amount = snapshot
                .balance
                .checked_mul(snapshot.exchangeRate)
                .context("Venus collateral amount overflow")?
                / U256::from(10u64.pow(18));
            position.collaterals.push((v_token, amount, usd(amount)));
        }
    }
    if !vai.is_zero() {
        let controller = read(rpc, COMPTROLLER, block, Venus::vaiControllerCall {}).await?;
        let token = read(rpc, controller, block, VaiController::getVAIAddressCall {}).await?;
        position.debts.push((token, vai, f64::from(vai) / 1e18));
    }
    let debt_usd: f64 = position.debts.iter().map(|&(_, _, usd)| usd).sum();
    let health = if debt_usd == 0.0 {
        f64::INFINITY
    } else {
        1.0 + (f64::from(liquidity.liquidity) - f64::from(liquidity.shortfall)) / 1e18 / debt_usd
    };
    Ok((health, debt_usd, position))
}

async fn aave_account(
    rpc: &Rpc,
    oracle: Address,
    provider: Address,
    reserves: &[Address],
    borrower: Address,
    block: u64,
) -> Result<(f64, f64, Position)> {
    let (configuration, account) = tokio::try_join!(
        read(
            rpc,
            AAVE_POOL,
            block,
            Pool::getUserConfigurationCall { user: borrower }
        ),
        read(
            rpc,
            AAVE_POOL,
            block,
            Pool::getUserAccountDataCall { user: borrower }
        ),
    )?;
    let mut position = Position::default();
    for id in 0..128u16 {
        let borrowing = configuration.bit(usize::from(id) * 2);
        let collateral = configuration.bit(usize::from(id) * 2 + 1);
        if !borrowing && !collateral {
            continue;
        }
        // Dropped reserves leave gaps in the IDs, while getReservesList compacts them.
        let asset = read(
            rpc,
            AAVE_POOL,
            block,
            Pool::getReserveAddressByIdCall { id },
        )
        .await?;
        ensure!(
            reserves.contains(&asset),
            "missing Aave reserve for ID {id}"
        );
        let (data, price, decimals) = tokio::try_join!(
            read(
                rpc,
                provider,
                block,
                AaveDataProvider::getUserReserveDataCall {
                    asset,
                    user: borrower
                }
            ),
            read(rpc, oracle, block, AaveOracle::getAssetPriceCall { asset }),
            read(rpc, asset, block, TokenMetadata::decimalsCall {}),
        )?;
        ensure!(!price.is_zero(), "missing Aave price for {asset}");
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
    let health = if account.healthFactor == U256::MAX {
        f64::INFINITY
    } else {
        f64::from(account.healthFactor) / 1e18
    };
    Ok((health, f64::from(account.totalDebtBase) / 1e8, position))
}
