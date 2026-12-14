// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {SafeERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/utils/SafeERC20.sol";
import {LiquidatorBase} from "./LiquidatorBase.sol";
import {IVenusComptroller, IVenusLiquidator, IVToken, IVBNB, IWBNB} from "./interfaces/IVenus.sol";

contract VenusLiquidator is LiquidatorBase {
    using SafeERC20 for IERC20;

    error VenusError(uint256 code);

    IVenusComptroller private immutable comptroller;
    address private immutable vBNB;
    IWBNB private immutable wbnb;

    constructor(
        address owner_,
        address profitReceiver_,
        address flashPool_,
        address swapRouter_,
        address comptroller_,
        address vBNB_,
        address wbnb_
    ) LiquidatorBase(owner_, profitReceiver_, flashPool_, swapRouter_) {
        if (comptroller_ == address(0) || vBNB_ == address(0) || wbnb_ == address(0)) {
            revert ZeroAddress();
        }
        comptroller = IVenusComptroller(comptroller_);
        vBNB = vBNB_;
        wbnb = IWBNB(wbnb_);
    }

    function liquidate(
        address vDebt,
        address borrower,
        uint256 repayAmount,
        address vCollateral,
        uint256 minProfit,
        bytes calldata path
    ) external onlyOwner returns (uint256 profit) {
        return _run(
            Job({
                borrower: borrower,
                debtAsset: _underlying(vDebt),
                collateralAsset: _underlying(vCollateral),
                repayAmount: repayAmount,
                minProfit: minProfit,
                path: path,
                extra: abi.encode(vDebt, vCollateral)
            })
        );
    }

    function _liquidate(Job memory job) internal override {
        (address vDebt, address vCollateral) = abi.decode(job.extra, (address, address));
        uint256 collateralBefore = IERC20(vCollateral).balanceOf(address(this));

        _repay(job, vDebt, vCollateral);

        uint256 seized = IERC20(vCollateral).balanceOf(address(this)) - collateralBefore;
        if (seized == 0) return;

        if (vCollateral == vBNB) {
            uint256 bnbBefore = address(this).balance;
            _checkError(IVToken(vCollateral).redeem(seized));
            wbnb.deposit{value: address(this).balance - bnbBefore}();
        } else {
            _checkError(IVToken(vCollateral).redeem(seized));
        }
    }

    function _repay(Job memory job, address vDebt, address vCollateral) private {
        address liquidator = comptroller.liquidatorContract();
        if (vDebt == vBNB) {
            wbnb.withdraw(job.repayAmount);
            if (liquidator == address(0)) {
                IVBNB(vDebt).liquidateBorrow{value: job.repayAmount}(job.borrower, vCollateral);
            } else {
                IVenusLiquidator(liquidator).liquidateBorrow{value: job.repayAmount}(
                    vDebt, job.borrower, job.repayAmount, vCollateral
                );
            }
            return;
        }

        IERC20 debt = IERC20(job.debtAsset);
        address spender = liquidator == address(0) ? vDebt : liquidator;
        debt.forceApprove(spender, job.repayAmount);
        if (liquidator == address(0)) {
            _checkError(IVToken(vDebt).liquidateBorrow(job.borrower, job.repayAmount, vCollateral));
        } else {
            IVenusLiquidator(liquidator).liquidateBorrow(vDebt, job.borrower, job.repayAmount, vCollateral);
        }
        debt.forceApprove(spender, 0);
    }

    function _underlying(address vToken) private view returns (address) {
        return vToken == vBNB ? address(wbnb) : IVToken(vToken).underlying();
    }

    function _checkError(uint256 code) private pure {
        if (code != 0) revert VenusError(code);
    }
}
