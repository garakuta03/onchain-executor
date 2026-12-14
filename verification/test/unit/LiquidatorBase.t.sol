// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {Harness, MockERC20, MockPool, MockRouter} from "./Mocks.sol";

contract LiquidatorBaseTest is Test {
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

    address private constant RECEIVER = address(0xCAFE);
    address private constant BORROWER = address(0xB0B);
    uint256 private constant PRINCIPAL = 100;
    uint256 private constant PROFIT = 18;

    Harness private liquidator;
    MockERC20 private debt;
    MockERC20 private collateral;
    MockPool private pool;
    MockRouter private router;
    LiquidatorBase.Job private job;

    function setUp() public {
        debt = new MockERC20();
        collateral = new MockERC20();
        pool = new MockPool();
        router = new MockRouter();
        liquidator = new Harness(RECEIVER, address(pool), address(router));
        debt.mint(address(pool), PRINCIPAL);
        job = LiquidatorBase.Job({
            borrower: BORROWER,
            debtAsset: address(debt),
            collateralAsset: address(collateral),
            repayAmount: PRINCIPAL,
            minProfit: PROFIT,
            path: abi.encodePacked(address(collateral), uint24(500), address(debt)),
            extra: ""
        });
    }

    function test_sendsProfitToReceiver() public {
        assertEq(liquidator.run(job), PROFIT);
        assertEq(debt.balanceOf(RECEIVER), PROFIT);
        assertEq(debt.balanceOf(address(liquidator)), 0);
        assertEq(collateral.balanceOf(address(liquidator)), 0);
        assertEq(debt.balanceOf(address(pool)), PRINCIPAL + pool.PREMIUM());
    }

    function test_revertsWhenBelowMinProfit() public {
        job.minProfit = PROFIT + 1;
        vm.expectRevert(abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, PROFIT, job.minProfit));
        liquidator.run(job);
    }

    function test_revertsWhenBelowMinProfitDespiteDonation() public {
        debt.mint(address(liquidator), 50);
        job.minProfit = PROFIT + 1;
        vm.expectRevert(abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, PROFIT, PROFIT + 1));
        liquidator.run(job);
    }

    function test_constructorRejectsZeroAddresses() public {
        vm.prank(address(0));
        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        new Harness(RECEIVER, address(pool), address(router));

        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        new Harness(address(0), address(pool), address(router));

        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        new Harness(RECEIVER, address(0), address(router));

        vm.expectRevert(LiquidatorBase.ZeroAddress.selector);
        new Harness(RECEIVER, address(pool), address(0));
    }

    function test_revertsWhenRepaymentIsShortDespiteDonation() public {
        router.setAmountOut(PRINCIPAL);
        debt.mint(address(liquidator), 50);
        job.minProfit = 0;
        vm.expectRevert(abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, 0, 0));
        liquidator.run(job);
        assertEq(debt.balanceOf(address(liquidator)), 50);
    }

    function test_revertsForNonOwner() public {
        vm.startPrank(BORROWER);
        vm.expectRevert(LiquidatorBase.NotOwner.selector);
        liquidator.run(job);
        vm.expectRevert(LiquidatorBase.NotOwner.selector);
        liquidator.rescue(address(debt));
        vm.stopPrank();
    }

    function test_rejectsCallbackFromNonPool() public {
        vm.expectRevert(LiquidatorBase.NotFlashPool.selector);
        liquidator.executeOperation(address(debt), PRINCIPAL, 2, address(liquidator), "");
    }

    function test_rejectsForeignInitiator() public {
        vm.prank(address(pool));
        vm.expectRevert(LiquidatorBase.BadInitiator.selector);
        liquidator.executeOperation(address(debt), PRINCIPAL, 2, BORROWER, "");
    }

    function test_donatedBalancesNotCountedAsProfit() public {
        uint256 baselineProfit = liquidator.run(job);
        debt.mint(address(pool), PRINCIPAL);
        debt.mint(address(liquidator), 50);
        collateral.mint(address(liquidator), 60);
        (bool success,) = address(liquidator).call{value: 1 ether}("");
        assertTrue(success);

        vm.expectEmit(true, true, true, true, address(liquidator));
        emit LiquidationExecuted(BORROWER, address(debt), address(collateral), PRINCIPAL, 110, 2, PROFIT);
        assertEq(liquidator.run(job), baselineProfit);
        assertEq(debt.balanceOf(RECEIVER), 2 * baselineProfit);
        assertEq(debt.balanceOf(address(liquidator)), 50);
        assertEq(collateral.balanceOf(address(liquidator)), 60);
        assertEq(address(liquidator).balance, 1 ether);
    }

    function test_sameAssetSkipsSwap() public {
        job.collateralAsset = address(debt);
        job.minProfit = 8;
        job.path = "";
        assertEq(liquidator.run(job), 8);
        assertEq(debt.balanceOf(RECEIVER), 8);
        assertEq(router.calls(), 0);
    }

    function test_rescueSendsOnlyToReceiver() public {
        debt.mint(address(liquidator), 50);
        vm.deal(address(liquidator), 1 ether);
        uint256 ownerBalance = address(this).balance;

        liquidator.rescue(address(debt));
        liquidator.rescue(address(0));

        assertEq(debt.balanceOf(RECEIVER), 50);
        assertEq(RECEIVER.balance, 1 ether);
        assertEq(debt.balanceOf(address(liquidator)), 0);
        assertEq(address(liquidator).balance, 0);
        assertEq(debt.balanceOf(address(this)), 0);
        assertEq(address(this).balance, ownerBalance);
    }

    function test_emitsLiquidationAndRescueEvents() public {
        vm.expectEmit(true, true, true, true, address(liquidator));
        emit LiquidationExecuted(BORROWER, address(debt), address(collateral), PRINCIPAL, 110, 2, PROFIT);
        liquidator.run(job);

        debt.mint(address(liquidator), 50);
        vm.expectEmit(true, true, true, true, address(liquidator));
        emit Rescued(address(debt), 50);
        liquidator.rescue(address(debt));

        vm.deal(address(liquidator), 1 ether);
        vm.expectEmit(true, true, true, true, address(liquidator));
        emit Rescued(address(0), 1 ether);
        liquidator.rescue(address(0));
    }
}
