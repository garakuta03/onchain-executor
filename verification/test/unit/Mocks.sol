// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {ERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/ERC20.sol";
import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {IAaveV3Pool} from "../../../contracts/interfaces/IAaveV3Pool.sol";
import {IPancakeV3Router} from "../../../contracts/interfaces/IPancakeV3Router.sol";

contract MockERC20 is ERC20 {
    constructor() ERC20("Mock Token", "MOCK") {}

    function mint(address to, uint256 amount) external {
        _mint(to, amount);
    }
}

contract MockPool is IAaveV3Pool {
    uint256 public constant PREMIUM = 2;

    function flashLoanSimple(address receiver, address asset, uint256 amount, bytes calldata params, uint16) external {
        IERC20 token = IERC20(asset);
        token.transfer(receiver, amount);
        require(LiquidatorBase(payable(receiver)).executeOperation(asset, amount, PREMIUM, msg.sender, params));
        token.transferFrom(receiver, address(this), amount + PREMIUM);
    }
}

contract MockRouter is IPancakeV3Router {
    uint256 public calls;
    uint256 public amountOut = 120;

    function setAmountOut(uint256 value) external {
        amountOut = value;
    }

    function exactInput(ExactInputParams calldata params) external payable returns (uint256) {
        ++calls;
        require(params.amountOutMinimum == 0);
        require(params.deadline >= block.timestamp);
        address tokenIn = address(bytes20(params.path[:20]));
        address tokenOut = address(bytes20(params.path[params.path.length - 20:]));
        IERC20(tokenIn).transferFrom(msg.sender, address(this), params.amountIn);
        MockERC20(tokenOut).mint(params.recipient, amountOut);
        return amountOut + 1;
    }
}

contract Harness is LiquidatorBase {
    uint256 public constant COLLATERAL = 110;

    constructor(address receiver, address pool, address router) LiquidatorBase(msg.sender, receiver, pool, router) {}

    function run(Job memory job) external returns (uint256) {
        return _run(job);
    }

    function _liquidate(Job memory job) internal override {
        IERC20(job.debtAsset).transfer(job.borrower, job.repayAmount);
        MockERC20(job.collateralAsset).mint(address(this), COLLATERAL);
    }
}
