// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {SafeERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/utils/SafeERC20.sol";
import {LiquidatorBase} from "./LiquidatorBase.sol";
import {IVenusComptroller, IVenusLiquidator, IVToken, IWBNB} from "./interfaces/IVenus.sol";

interface IVaiControllerSource {
    function vaiController() external view returns (address);
}

interface IPancakeV3ExactOutput {
    struct ExactOutputParams {
        bytes path;
        address recipient;
        uint256 deadline;
        uint256 amountOut;
        uint256 amountInMaximum;
    }

    function exactOutput(ExactOutputParams calldata params) external payable returns (uint256 amountIn);
}

/// @notice Venus の VAI の清算。USDT を借り、必要な VAI を DEX で買って清算し、担保を USDT に戻す。
contract VaiLiquidator is LiquidatorBase {
    using SafeERC20 for IERC20;

    error VenusError(uint256 code);

    uint24 private constant VAI_POOL_FEE = 100;

    address private immutable comptroller;
    address private immutable vBNB;
    address private immutable wbnb;
    address private immutable usdt;
    address private immutable vai;

    constructor(
        address owner_,
        address profitReceiver_,
        address flashPool_,
        address swapRouter_,
        address comptroller_,
        address vBNB_,
        address wbnb_,
        address usdt_,
        address vai_
    ) LiquidatorBase(owner_, profitReceiver_, flashPool_, swapRouter_) {
        if (
            comptroller_ == address(0) || vBNB_ == address(0) || wbnb_ == address(0) || usdt_ == address(0)
                || vai_ == address(0)
        ) {
            revert ZeroAddress();
        }
        comptroller = comptroller_;
        vBNB = vBNB_;
        wbnb = wbnb_;
        usdt = usdt_;
        vai = vai_;
    }

    /// @param vaiAmount 返済する VAI
    /// @param path 担保 → USDT の経路(担保が USDT なら空)
    /// @return profit USDT の利益
    function liquidate(
        address borrower,
        uint256 vaiAmount,
        address vCollateral,
        uint256 minProfit,
        bytes calldata path
    ) external onlyOwner returns (uint256 profit) {
        return _run(
            Job({
                borrower: borrower,
                debtAsset: usdt,
                collateralAsset: vCollateral == vBNB ? wbnb : IVToken(vCollateral).underlying(),
                // VAI はほぼ 1 ドル。1.5% 多く借り、余りはそのまま返済に使う
                repayAmount: vaiAmount * 1015 / 1000,
                minProfit: minProfit,
                path: path,
                extra: abi.encode(vaiAmount, vCollateral)
            })
        );
    }

    function _liquidate(Job memory job) internal override {
        (uint256 vaiAmount, address vCollateral) = abi.decode(job.extra, (uint256, address));

        IERC20(usdt).forceApprove(swapRouter, job.repayAmount);
        IPancakeV3ExactOutput(swapRouter)
            .exactOutput(
                IPancakeV3ExactOutput.ExactOutputParams({
                    path: abi.encodePacked(vai, VAI_POOL_FEE, usdt), // exactOutput は逆順
                    recipient: address(this),
                    deadline: block.timestamp,
                    amountOut: vaiAmount,
                    amountInMaximum: job.repayAmount
                })
            );
        IERC20(usdt).forceApprove(swapRouter, 0);

        address liquidator = IVenusComptroller(comptroller).liquidatorContract();
        uint256 before = IERC20(vCollateral).balanceOf(address(this));
        IERC20(vai).forceApprove(liquidator, vaiAmount);
        IVenusLiquidator(liquidator)
            .liquidateBorrow(IVaiControllerSource(comptroller).vaiController(), job.borrower, vaiAmount, vCollateral);
        IERC20(vai).forceApprove(liquidator, 0);
        uint256 seized = IERC20(vCollateral).balanceOf(address(this)) - before;
        if (seized == 0) return;

        uint256 bnbBefore = address(this).balance;
        uint256 code = IVToken(vCollateral).redeem(seized);
        if (code != 0) revert VenusError(code);
        if (vCollateral == vBNB) IWBNB(wbnb).deposit{value: address(this).balance - bnbBefore}();
    }
}
