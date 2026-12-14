// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";
import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {VenusLiquidator} from "../../../contracts/VenusLiquidator.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {MockERC20, MockPool, MockRouter} from "./Mocks.sol";

contract MockVenusComptroller {
    address public liquidatorContract;

    function setLiquidator(address target) external {
        liquidatorContract = target;
    }
}

contract MockVenusMarket is MockERC20 {
    address public immutable underlying;
    uint256 public liquidateError;
    uint256 public redeemError;
    uint256 public liquidationCalls;
    uint256 public valueReceived;
    uint256 public redeemed;

    constructor(address asset) {
        underlying = asset;
    }

    function setErrors(uint256 liquidation, uint256 redemption) external {
        liquidateError = liquidation;
        redeemError = redemption;
    }

    function liquidateBorrow(address, uint256 repayAmount, address collateral) external returns (uint256) {
        if (liquidateError != 0) return liquidateError;
        ++liquidationCalls;
        require(IERC20(underlying).transferFrom(msg.sender, address(this), repayAmount));
        MockVenusMarket(collateral).mint(msg.sender, 110);
        return 0;
    }

    function liquidateBorrow(address, address collateral) external payable {
        require(underlying == address(0));
        ++liquidationCalls;
        valueReceived = msg.value;
        MockVenusMarket(collateral).mint(msg.sender, 110);
    }

    function redeem(uint256 amount) external returns (uint256) {
        if (redeemError != 0) return redeemError;
        redeemed += amount;
        _burn(msg.sender, amount);
        if (underlying == address(0)) {
            (bool success,) = msg.sender.call{value: amount}("");
            require(success);
        } else {
            MockERC20(underlying).mint(msg.sender, amount);
        }
        return 0;
    }
}

contract MockVenusDispatcher {
    address private immutable vBNB;
    uint256 public calls;
    uint256 public valueReceived;
    address public borrower;

    constructor(address nativeMarket) {
        vBNB = nativeMarket;
    }

    function liquidateBorrow(address vToken, address account, uint256 repayAmount, address vTokenCollateral)
        external
        payable
    {
        ++calls;
        borrower = account;
        valueReceived = msg.value;
        if (vToken == vBNB) {
            require(msg.value == repayAmount);
        } else {
            require(msg.value == 0);
            address asset = MockVenusMarket(vToken).underlying();
            require(IERC20(asset).transferFrom(msg.sender, address(this), repayAmount));
        }
        MockVenusMarket(vTokenCollateral).mint(msg.sender, 105);
    }
}

contract MockWBNB is MockERC20 {
    function deposit() external payable {
        _mint(msg.sender, msg.value);
    }

    function withdraw(uint256 amount) external {
        _burn(msg.sender, amount);
        (bool success,) = msg.sender.call{value: amount}("");
        require(success);
    }
}

contract VenusLiquidatorTest is Test {
    address private constant RECEIVER = address(0xCAFE);
    address private constant BORROWER = address(0xB0B);
    uint256 private constant REPAY = 100;
    uint256 private constant PROFIT = 18;

    MockERC20 private debt;
    MockERC20 private collateral;
    MockWBNB private wbnb;
    MockVenusMarket private vDebt;
    MockVenusMarket private vCollateral;
    MockVenusMarket private vBNB;
    MockVenusComptroller private comptroller;
    MockVenusDispatcher private dispatcher;
    MockPool private pool;
    MockRouter private router;
    VenusLiquidator private liquidator;

    function setUp() public {
        debt = new MockERC20();
        collateral = new MockERC20();
        wbnb = new MockWBNB();
        vDebt = new MockVenusMarket(address(debt));
        vCollateral = new MockVenusMarket(address(collateral));
        vBNB = new MockVenusMarket(address(0));
        comptroller = new MockVenusComptroller();
        dispatcher = new MockVenusDispatcher(address(vBNB));
        pool = new MockPool();
        router = new MockRouter();
        liquidator = new VenusLiquidator(
            address(this), RECEIVER, address(pool), address(router), address(comptroller), address(vBNB), address(wbnb)
        );
        debt.mint(address(pool), REPAY);
    }

    function test_usesLiquidatorContractWhenSet() public {
        comptroller.setLiquidator(address(dispatcher));

        assertEq(_run(vDebt, vCollateral, collateral, debt), PROFIT);
        assertEq(dispatcher.calls(), 1);
        assertEq(dispatcher.borrower(), BORROWER);
        assertEq(debt.balanceOf(address(dispatcher)), REPAY);
        assertEq(debt.allowance(address(liquidator), address(dispatcher)), 0);
        assertEq(vDebt.liquidationCalls(), 0);
        assertEq(vCollateral.redeemed(), 105);
        assertEq(debt.balanceOf(RECEIVER), PROFIT);
    }

    function test_usesVTokenWhenUnset() public {
        assertEq(_run(vDebt, vCollateral, collateral, debt), PROFIT);
        assertEq(vDebt.liquidationCalls(), 1);
        assertEq(debt.balanceOf(address(vDebt)), REPAY);
        assertEq(debt.allowance(address(liquidator), address(vDebt)), 0);
        assertEq(dispatcher.calls(), 0);
    }

    function test_revertsOnLiquidateErrorCode() public {
        vDebt.setErrors(7, 0);
        vm.expectRevert(abi.encodeWithSelector(VenusLiquidator.VenusError.selector, 7));
        _run(vDebt, vCollateral, collateral, debt);
    }

    function test_revertsOnRedeemErrorCode() public {
        vCollateral.setErrors(0, 9);
        vm.expectRevert(abi.encodeWithSelector(VenusLiquidator.VenusError.selector, 9));
        _run(vDebt, vCollateral, collateral, debt);
    }

    function test_bnbDebtUnwrapsAndPaysValue() public {
        comptroller.setLiquidator(address(dispatcher));
        _fundWbnbLoan();
        vm.deal(address(liquidator), 50);

        assertEq(_run(vBNB, vCollateral, collateral, wbnb), PROFIT);
        assertEq(dispatcher.calls(), 1);
        assertEq(dispatcher.valueReceived(), REPAY);
        assertEq(address(liquidator).balance, 50);
    }

    function test_bnbDebtPaysVBNBWhenLiquidatorUnset() public {
        _fundWbnbLoan();

        assertEq(_run(vBNB, vCollateral, collateral, wbnb), PROFIT);
        assertEq(vBNB.liquidationCalls(), 1);
        assertEq(vBNB.valueReceived(), REPAY);
    }

    function test_bnbCollateralIsWrapped() public {
        vm.deal(address(vBNB), 110);
        vm.deal(address(liquidator), 50);
        wbnb.mint(address(liquidator), 40);

        assertEq(_run(vDebt, vBNB, wbnb, debt), PROFIT);
        assertEq(wbnb.balanceOf(address(router)), 110);
        assertEq(wbnb.balanceOf(address(liquidator)), 40);
        assertEq(wbnb.allowance(address(liquidator), address(router)), 0);
        assertEq(address(liquidator).balance, 50);
    }

    function test_redeemsOnlySeizedVTokens() public {
        vCollateral.mint(address(liquidator), 50);

        assertEq(_run(vDebt, vCollateral, collateral, debt), PROFIT);
        assertEq(vCollateral.redeemed(), 110);
        assertEq(vCollateral.balanceOf(address(liquidator)), 50);
    }

    function test_revertsForNonOwner() public {
        vm.prank(BORROWER);
        vm.expectRevert(LiquidatorBase.NotOwner.selector);
        _run(vDebt, vCollateral, collateral, debt);
    }

    function _fundWbnbLoan() private {
        wbnb.deposit{value: REPAY}();
        assertTrue(wbnb.transfer(address(pool), REPAY));
    }

    function _run(MockVenusMarket debtMarket, MockVenusMarket collateralMarket, MockERC20 assetIn, MockERC20 assetOut)
        private
        returns (uint256)
    {
        bytes memory path = abi.encodePacked(address(assetIn), uint24(500), address(assetOut));
        return liquidator.liquidate(address(debtMarket), BORROWER, REPAY, address(collateralMarket), PROFIT, path);
    }
}
