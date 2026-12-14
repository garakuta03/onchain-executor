// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {SafeERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/utils/SafeERC20.sol";
import {Address} from "@openzeppelin-contracts-5.3.0/contracts/utils/Address.sol";
import {IAaveV3Pool} from "./interfaces/IAaveV3Pool.sol";
import {IPancakeV3Router} from "./interfaces/IPancakeV3Router.sol";

abstract contract LiquidatorBase {
    using SafeERC20 for IERC20;

    struct Job {
        address borrower;
        address debtAsset;
        address collateralAsset;
        uint256 repayAmount;
        uint256 minProfit;
        bytes path;
        bytes extra;
    }

    event LiquidationExecuted(
        address indexed borrower,
        address debtAsset,
        address collateralAsset,
        uint256 repayAmount,
        uint256 collateralReceived,
        uint256 flashFee,
        uint256 profit
    );
    event Rescued(address indexed token, uint256 amount);

    error ZeroAddress();
    error NotOwner();
    error NotFlashPool();
    error BadInitiator();
    error ProfitTooLow(uint256 profit, uint256 minProfit);

    address public immutable owner;
    address public immutable profitReceiver;
    address public immutable flashPool;
    address public immutable swapRouter;

    constructor(address owner_, address profitReceiver_, address flashPool_, address swapRouter_) {
        if (
            owner_ == address(0) || profitReceiver_ == address(0) || flashPool_ == address(0)
                || swapRouter_ == address(0)
        ) {
            revert ZeroAddress();
        }
        owner = owner_;
        profitReceiver = profitReceiver_;
        flashPool = flashPool_;
        swapRouter = swapRouter_;
    }

    modifier onlyOwner() {
        if (msg.sender != owner) revert NotOwner();
        _;
    }

    receive() external payable {}

    function _run(Job memory job) internal onlyOwner returns (uint256 profit) {
        IERC20 debt = IERC20(job.debtAsset);
        uint256 debtBefore = debt.balanceOf(address(this));
        IAaveV3Pool(flashPool)
            .flashLoanSimple(address(this), job.debtAsset, job.repayAmount, abi.encode(job, debtBefore), 0);

        // The pool has pulled the principal and premium by this point.
        profit = debt.balanceOf(address(this)) - debtBefore;
        if (profit != 0) debt.safeTransfer(profitReceiver, profit);
    }

    function _liquidate(Job memory job) internal virtual;

    function executeOperation(address asset, uint256 amount, uint256 premium, address initiator, bytes calldata params)
        external
        returns (bool)
    {
        if (msg.sender != flashPool) revert NotFlashPool();
        if (initiator != address(this)) revert BadInitiator();

        (Job memory job, uint256 debtBefore) = abi.decode(params, (Job, uint256));
        uint256 collateralReceived = _liquidateAndSwap(job);

        uint256 profit;
        {
            IERC20 debt = IERC20(asset);
            uint256 repayment = amount + premium;
            uint256 protectedBalance = debtBefore + repayment;
            uint256 balance = debt.balanceOf(address(this));
            if (balance < protectedBalance) revert ProfitTooLow(0, job.minProfit);
            profit = balance - protectedBalance;
            if (profit < job.minProfit) revert ProfitTooLow(profit, job.minProfit);

            debt.forceApprove(flashPool, repayment);
        }
        emit LiquidationExecuted(
            job.borrower, asset, job.collateralAsset, job.repayAmount, collateralReceived, premium, profit
        );
        return true;
    }

    function _liquidateAndSwap(Job memory job) private returns (uint256 collateralReceived) {
        IERC20 collateral = IERC20(job.collateralAsset);
        uint256 collateralBefore = collateral.balanceOf(address(this));
        _liquidate(job);
        uint256 collateralAfter = collateral.balanceOf(address(this));

        // For a shared asset, this is the net increase across liquidation.
        if (collateralAfter > collateralBefore) collateralReceived = collateralAfter - collateralBefore;
        if (job.collateralAsset == job.debtAsset || collateralReceived == 0) return collateralReceived;

        collateral.forceApprove(swapRouter, collateralReceived);
        IPancakeV3Router(swapRouter)
            .exactInput(
                IPancakeV3Router.ExactInputParams({
                    path: job.path,
                    recipient: address(this),
                    deadline: block.timestamp,
                    amountIn: collateralReceived,
                    amountOutMinimum: 0
                })
            );
        collateral.forceApprove(swapRouter, 0);
    }

    function rescue(address token) external onlyOwner {
        uint256 amount;
        if (token == address(0)) {
            amount = address(this).balance;
            if (amount != 0) Address.sendValue(payable(profitReceiver), amount);
        } else {
            IERC20 asset = IERC20(token);
            amount = asset.balanceOf(address(this));
            if (amount != 0) asset.safeTransfer(profitReceiver, amount);
        }
        emit Rescued(token, amount);
    }
}
