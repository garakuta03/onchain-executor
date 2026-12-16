use crate::rpc::{Rpc, RpcError};
use alloy::{
    primitives::{Address, Bytes, U256, address},
    sol,
    sol_types::{SolCall, SolError, SolValue},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{fs, path::Path};

pub const DUMMY_OWNER: Address = address!("0x000000000000000000000000000000000000dEaD");
pub const DUMMY_RECEIVER: Address = address!("0x000000000000000000000000000000000000bEEF");
pub const SIM_ADDRESS: Address = address!("0x000000000000000000000000000000000000c0DE");

pub(crate) const AAVE_POOL: Address = address!("0x6807dc923806fE8Fd134338EABCA509979a7e0cB");
pub(crate) const COMPTROLLER: Address = address!("0xfD36E2c2a6789Db23113685031d7F16329158384");
pub(crate) const VBNB: Address = address!("0xA07c5b74C9B40447a954e1466938b865b6BBea36");
pub(crate) const WBNB: Address = address!("0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c");
const SWAP_ROUTER: Address = address!("0x1b81D678ffb9C0263b24A97847620C99d213eB14");

sol! {
    interface VenusLiquidator {
        function liquidate(address vDebt, address borrower, uint256 repayAmount,
                           address vCollateral, uint256 minProfit, bytes path) external returns (uint256 profit);
    }
    interface VaiLiquidator {
        function liquidate(address borrower, uint256 vaiAmount, address vCollateral,
                           uint256 minProfit, bytes path) external returns (uint256 profit);
    }
    interface AaveV3Liquidator {
        function liquidate(address collateralAsset, address debtAsset, address borrower,
                           uint256 repayAmount, uint256 minProfit, bytes path) external returns (uint256 profit);
    }
    error NotOwner();
}

#[derive(Clone)]
pub struct Contracts {
    pub venus_code: Bytes,
    pub aave_code: Bytes,
    pub vai_code: Bytes,
}

impl Contracts {
    pub async fn load(rpc: &Rpc, out: &Path) -> Result<Self> {
        let venus_args = (
            DUMMY_OWNER,
            DUMMY_RECEIVER,
            AAVE_POOL,
            SWAP_ROUTER,
            COMPTROLLER,
            VBNB,
            WBNB,
        );
        let aave_args = (
            DUMMY_OWNER,
            DUMMY_RECEIVER,
            AAVE_POOL,
            SWAP_ROUTER,
            AAVE_POOL,
        );
        let venus_code = runtime_code(
            rpc,
            &out.join("VenusLiquidator.sol/VenusLiquidator.json"),
            venus_args.abi_encode().into(),
        )
        .await
        .context("Venus runtime code")?;
        let aave_code = runtime_code(
            rpc,
            &out.join("AaveV3Liquidator.sol/AaveV3Liquidator.json"),
            aave_args.abi_encode().into(),
        )
        .await
        .context("Aave runtime code")?;
        let vai_args = (
            DUMMY_OWNER,
            DUMMY_RECEIVER,
            AAVE_POOL,
            SWAP_ROUTER,
            COMPTROLLER,
            VBNB,
            WBNB,
            crate::trial::USDT,
            crate::trial::VAI,
        );
        let vai_code = runtime_code(
            rpc,
            &out.join("VaiLiquidator.sol/VaiLiquidator.json"),
            vai_args.abi_encode().into(),
        )
        .await
        .context("VAI runtime code")?;
        Ok(Self {
            venus_code,
            aave_code,
            vai_code,
        })
    }

    pub async fn check_not_owner(&self, rpc: &Rpc) -> Result<()> {
        let venus = VenusLiquidator::liquidateCall {
            vDebt: Address::ZERO,
            borrower: Address::ZERO,
            repayAmount: U256::ZERO,
            vCollateral: Address::ZERO,
            minProfit: U256::ZERO,
            path: Bytes::new(),
        };
        let aave = AaveV3Liquidator::liquidateCall {
            collateralAsset: Address::ZERO,
            debtAsset: Address::ZERO,
            borrower: Address::ZERO,
            repayAmount: U256::ZERO,
            minProfit: U256::ZERO,
            path: Bytes::new(),
        };
        let vai = VaiLiquidator::liquidateCall {
            borrower: Address::ZERO,
            vaiAmount: U256::ZERO,
            vCollateral: Address::ZERO,
            minProfit: U256::ZERO,
            path: Bytes::new(),
        };
        for (name, code, data) in [
            ("Venus", &self.venus_code, venus.abi_encode()),
            ("Aave", &self.aave_code, aave.abi_encode()),
            ("VAI", &self.vai_code, vai.abi_encode()),
        ] {
            let result = rpc
                .call(
                    "eth_call",
                    json!([
                        {"from": DUMMY_RECEIVER, "to": SIM_ADDRESS, "data": Bytes::from(data)},
                        "latest",
                        {(SIM_ADDRESS.to_string()): {"code": code}}
                    ]),
                )
                .await;
            match result {
                Err(RpcError::Revert(data)) if data.as_ref() == NotOwner::SELECTOR => {}
                Err(RpcError::Revert(_)) | Ok(_) => bail!("{name} did not revert with NotOwner"),
                Err(error) => return Err(error).with_context(|| format!("{name} state override")),
            }
        }
        Ok(())
    }
}

pub async fn runtime_code(rpc: &Rpc, artifact: &Path, ctor_args: Bytes) -> Result<Bytes> {
    let artifact: Value = serde_json::from_slice(
        &fs::read(artifact).context("read Foundry artifact (run forge build)")?,
    )
    .context("parse Foundry artifact")?;
    let creation: Bytes = artifact["bytecode"]["object"]
        .as_str()
        .context("missing creation bytecode")?
        .parse()
        .context("invalid creation bytecode")?;
    ensure!(!creation.is_empty(), "empty creation bytecode");
    let mut data = creation.to_vec();
    data.extend_from_slice(&ctor_args);
    let result = rpc
        .call("eth_call", json!([{"data": Bytes::from(data)}, "latest"]))
        .await?;
    let code: Bytes = result
        .as_str()
        .context("missing runtime bytecode")?
        .parse()
        .context("invalid runtime bytecode")?;
    ensure!(!code.is_empty(), "empty runtime bytecode");
    Ok(code)
}

sol! {
    interface VenusComptroller {
        function getAllMarkets() external view returns (address[]);
        function getAssetsIn(address borrower) external view returns (address[]);
        function oracle() external view returns (address);
        function getAccountLiquidity(address borrower) external view returns (uint256 error, uint256 liquidity, uint256 shortfall);
        function mintedVAIs(address borrower) external view returns (uint256);
        function vaiController() external view returns (address);
    }
    interface VToken {
        event Borrow(address borrower, uint256 borrowAmount, uint256 accountBorrows, uint256 totalBorrows);
        function borrowBalanceStored(address borrower) external view returns (uint256);
        function getAccountSnapshot(address borrower) external view returns (uint256 error, uint256 balance, uint256 debt, uint256 exchangeRate);
    }
    interface VaiController {
        function getVAIAddress() external view returns (address);
    }
    interface VenusOracle {
        function getUnderlyingPrice(address vToken) external view returns (uint256);
    }
    interface AavePool {
        event Borrow(address indexed reserve, address user, address indexed onBehalfOf, uint256 amount, uint8 interestRateMode, uint256 borrowRate, uint16 indexed referralCode);
        function ADDRESSES_PROVIDER() external view returns (address);
        function getUserConfiguration(address user) external view returns (uint256);
        function getReservesList() external view returns (address[]);
        function getReserveAddressById(uint16 id) external view returns (address);
        function getUserAccountData(address user) external view returns (
            uint256 totalCollateralBase, uint256 totalDebtBase, uint256 availableBorrowsBase,
            uint256 currentLiquidationThreshold, uint256 ltv, uint256 healthFactor
        );
    }
    interface AaveAddressesProvider {
        function getPoolDataProvider() external view returns (address);
        function getPriceOracle() external view returns (address);
    }
    interface AaveDataProvider {
        function getUserReserveData(address asset, address user) external view returns (
            uint256 currentATokenBalance, uint256 currentStableDebt, uint256 currentVariableDebt,
            uint256 principalStableDebt, uint256 scaledVariableDebt, uint256 stableBorrowRate,
            uint256 liquidityRate, uint40 stableRateLastUpdated, bool usageAsCollateralEnabled
        );
    }
    interface AaveOracle {
        function getAssetPrice(address asset) external view returns (uint256);
    }
    interface TokenMetadata {
        function decimals() external view returns (uint8);
        function symbol() external view returns (string);
    }
}

pub(crate) async fn read<C: SolCall>(
    rpc: &Rpc,
    address: Address,
    block: u64,
    call: C,
) -> Result<C::Return> {
    let bytes = read_raw(rpc, address, block, call.abi_encode())
        .await
        .with_context(|| C::SIGNATURE)?;
    C::abi_decode_returns_validate(&bytes).with_context(|| C::SIGNATURE)
}

pub(crate) async fn read_raw(
    rpc: &Rpc,
    address: Address,
    block: u64,
    data: Vec<u8>,
) -> Result<Bytes> {
    let reply = rpc
        .call(
            "eth_call",
            json!([{"to": address, "data": Bytes::from(data)}, format!("{block:#x}")]),
        )
        .await?;
    serde_json::from_value(reply).context("invalid eth_call result")
}
