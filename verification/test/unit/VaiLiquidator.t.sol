// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";
import {IERC20} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/IERC20.sol";
import {VaiLiquidator} from "../../../contracts/VaiLiquidator.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {MockERC20, MockPool, MockRouter} from "./Mocks.sol";

contract VaiMockRouter is MockRouter {
    struct ExactOutputParams {
        bytes path;
        address recipient;
        uint256 deadline;
        uint256 amountOut;
        uint256 amountInMaximum;
    }

    bytes public lastPath;

    // VAI 1 を USDT 1 で売る
    function exactOutput(ExactOutputParams calldata p) external payable returns (uint256) {
        lastPath = p.path;
        address tokenOut = address(bytes20(p.path[:20]));
        address tokenIn = address(bytes20(p.path[p.path.length - 20:]));
        require(p.amountOut <= p.amountInMaximum, "max");
        IERC20(tokenIn).transferFrom(msg.sender, address(this), p.amountOut);
        MockERC20(tokenOut).mint(p.recipient, p.amountOut);
        return p.amountOut;
    }
}

contract VaiMockMarket is MockERC20 {
    address public immutable underlying;
    uint256 public redeemError;

    constructor(address asset) {
        underlying = asset;
    }

    function setRedeemError(uint256 code) external {
        redeemError = code;
    }

    function redeem(uint256 amount) external returns (uint256) {
        if (redeemError != 0) return redeemError;
        _burn(msg.sender, amount);
        if (underlying == address(0)) payable(msg.sender).transfer(amount);
        else MockERC20(underlying).mint(msg.sender, amount);
        return 0;
    }
}

contract VaiMockVenus {
    address public liquidatorContract;
    address public vaiController = address(0xCAFE);
    IERC20 private immutable vai;
    uint256 public seize = 1200;
    address public lastController;

    constructor(IERC20 vai_) {
        vai = vai_;
        liquidatorContract = address(this);
    }

    function liquidateBorrow(address vToken, address, uint256 repayAmount, address collateral) external payable {
        lastController = vToken;
        require(vai.transferFrom(msg.sender, address(this), repayAmount));
        VaiMockMarket(collateral).mint(msg.sender, seize);
    }
}

contract MockWBNB is MockERC20 {
    function deposit() external payable {
        _mint(msg.sender, msg.value);
    }
}

contract VaiLiquidatorTest is Test {
    MockERC20 usdt = new MockERC20();
    MockERC20 vai = new MockERC20();
    MockERC20 asset = new MockERC20();
    MockWBNB wbnb = new MockWBNB();
    MockPool pool = new MockPool();
    VaiMockRouter router = new VaiMockRouter();
    VaiMockVenus venus = new VaiMockVenus(vai);
    VaiMockMarket market = new VaiMockMarket(address(asset));
    VaiMockMarket stableMarket = new VaiMockMarket(address(usdt));
    VaiMockMarket native = new VaiMockMarket(address(0));
    address receiver = makeAddr("receiver");
    address borrower = makeAddr("borrower");
    VaiLiquidator liquidator;

    function setUp() public {
        liquidator = new VaiLiquidator(
            address(this), receiver, address(pool), address(router), address(venus), address(native), address(wbnb),
            address(usdt), address(vai)
        );
        usdt.mint(address(pool), 1_000_000);
        router.setAmountOut(1200); // 担保 → USDT
    }

    function path(address token) private view returns (bytes memory) {
        return abi.encodePacked(token, uint24(500), address(usdt));
    }

    function test_buysVaiLiquidatesAndSendsProfit() public {
        uint256 profit = liquidator.liquidate(borrower, 1000, address(market), 1, path(address(asset)));
        assertEq(profit, 1200 - 1000 - 2); // 担保の売却額 - VAI の代金 - 借入の手数料
        assertEq(usdt.balanceOf(receiver), profit);
        assertEq(venus.lastController(), venus.vaiController());
        assertEq(router.lastPath(), abi.encodePacked(address(vai), uint24(100), address(usdt)));
        assertEq(usdt.allowance(address(liquidator), address(router)), 0);
        assertEq(vai.allowance(address(liquidator), address(venus)), 0);
    }

    function test_usdtCollateralNeedsNoSwap() public {
        uint256 profit = liquidator.liquidate(borrower, 1000, address(stableMarket), 1, "");
        assertEq(profit, 198);
        assertEq(router.calls(), 0);
    }

    function test_nativeCollateralIsWrapped() public {
        vm.deal(address(native), 1200);
        uint256 profit = liquidator.liquidate(borrower, 1000, address(native), 1, path(address(wbnb)));
        assertEq(profit, 198);
        assertEq(address(liquidator).balance, 0);
    }

    function test_revertsBelowMinProfit() public {
        vm.expectRevert(abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, 198, 199));
        liquidator.liquidate(borrower, 1000, address(market), 199, path(address(asset)));
    }

    function test_revertsOnRedeemError() public {
        market.setRedeemError(9);
        vm.expectRevert(abi.encodeWithSelector(VaiLiquidator.VenusError.selector, 9));
        liquidator.liquidate(borrower, 1000, address(market), 1, path(address(asset)));
    }

    function test_onlyOwner() public {
        vm.prank(borrower);
        vm.expectRevert(LiquidatorBase.NotOwner.selector);
        liquidator.liquidate(borrower, 1000, address(market), 1, path(address(asset)));
    }
}
