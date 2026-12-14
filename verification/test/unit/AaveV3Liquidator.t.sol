// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";
import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {AaveV3Liquidator} from "../../../contracts/AaveV3Liquidator.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {MockERC20, MockPool, MockRouter} from "./Mocks.sol";

contract MockAaveLiquidationPool is MockPool {
    bytes public liquidationArgs;
    uint256 public liquidationAllowance;

    function liquidationCall(
        address collateral,
        address debt,
        address borrower,
        uint256 repayAmount,
        bool receiveAToken
    ) external {
        liquidationArgs = abi.encode(collateral, debt, borrower, repayAmount, receiveAToken);
        liquidationAllowance = IERC20(debt).allowance(msg.sender, address(this));
        require(IERC20(debt).transferFrom(msg.sender, address(this), 80));
        MockERC20(collateral).mint(msg.sender, 110);
    }
}

contract AaveV3LiquidatorTest is Test {
    address private constant RECEIVER = address(0xCAFE);
    address private constant BORROWER = address(0xB0B);
    uint256 private constant REPAY = 100;

    MockERC20 private debt;
    MockERC20 private collateral;
    MockAaveLiquidationPool private pool;
    MockRouter private router;
    AaveV3Liquidator private liquidator;

    function setUp() public {
        debt = new MockERC20();
        collateral = new MockERC20();
        pool = new MockAaveLiquidationPool();
        router = new MockRouter();
        liquidator = _deploy(address(pool));
        debt.mint(address(pool), REPAY);
    }

    function test_callsLiquidationCallWithUnderlying() public {
        assertEq(_run(), 38);
        assertEq(pool.liquidationArgs(), abi.encode(address(collateral), address(debt), BORROWER, REPAY, false));
        assertEq(pool.liquidationAllowance(), REPAY);
        assertEq(debt.balanceOf(address(pool)), REPAY + 80 + pool.PREMIUM());
        assertEq(debt.balanceOf(RECEIVER), 38);
        assertEq(debt.allowance(address(liquidator), address(pool)), 0);
    }

    function test_clearsUnusedAllowanceForSeparateLendingPool() public {
        MockAaveLiquidationPool lendingPool = new MockAaveLiquidationPool();
        liquidator = _deploy(address(lendingPool));

        assertEq(_run(), 38);
        assertEq(lendingPool.liquidationAllowance(), REPAY);
        assertEq(debt.balanceOf(address(lendingPool)), 80);
        assertEq(debt.allowance(address(liquidator), address(lendingPool)), 0);
    }

    function test_revertsForNonOwner() public {
        vm.prank(BORROWER);
        vm.expectRevert(LiquidatorBase.NotOwner.selector);
        _run();
    }

    function test_rejectsZeroLendingPool() public {
        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        _deploy(address(0));
    }

    function test_rejectsZeroLiquidationAddresses() public {
        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        liquidator.liquidate(address(0), address(debt), BORROWER, REPAY, 0, "");
        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        liquidator.liquidate(address(collateral), address(0), BORROWER, REPAY, 0, "");
        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        liquidator.liquidate(address(collateral), address(debt), address(0), REPAY, 0, "");
    }

    function _deploy(address lendingPool) private returns (AaveV3Liquidator) {
        return new AaveV3Liquidator(address(this), RECEIVER, address(pool), address(router), lendingPool);
    }

    function _run() private returns (uint256) {
        bytes memory path = abi.encodePacked(address(collateral), uint24(500), address(debt));
        return liquidator.liquidate(address(collateral), address(debt), BORROWER, REPAY, 38, path);
    }
}
