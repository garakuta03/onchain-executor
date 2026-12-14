// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {SafeERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/utils/SafeERC20.sol";
import {LiquidatorBase} from "./LiquidatorBase.sol";
import {IAaveV3LendingPool} from "./interfaces/IAaveV3Pool.sol";

contract AaveV3Liquidator is LiquidatorBase {
    using SafeERC20 for IERC20;

    IAaveV3LendingPool private immutable lendingPool;

    constructor(address owner_, address profitReceiver_, address flashPool_, address swapRouter_, address lendingPool_)
        LiquidatorBase(owner_, profitReceiver_, flashPool_, swapRouter_)
    {
        if (lendingPool_ == address(0)) revert ZeroAddress();
        lendingPool = IAaveV3LendingPool(lendingPool_);
    }

    function liquidate(
        address collateralAsset,
        address debtAsset,
        address borrower,
        uint256 repayAmount,
        uint256 minProfit,
        bytes calldata path
    ) external onlyOwner returns (uint256 profit) {
        if (collateralAsset == address(0) || debtAsset == address(0) || borrower == address(0)) {
            revert ZeroAddress();
        }
        return _run(
            Job({
                borrower: borrower,
                debtAsset: debtAsset,
                collateralAsset: collateralAsset,
                repayAmount: repayAmount,
                minProfit: minProfit,
                path: path,
                extra: ""
            })
        );
    }

    function _liquidate(Job memory job) internal override {
        IERC20 debt = IERC20(job.debtAsset);
        debt.forceApprove(address(lendingPool), job.repayAmount);
        lendingPool.liquidationCall(job.collateralAsset, job.debtAsset, job.borrower, job.repayAmount, false);
        debt.forceApprove(address(lendingPool), 0);
    }
}
