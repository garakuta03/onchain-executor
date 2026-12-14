// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {VenusLiquidator} from "../../../contracts/VenusLiquidator.sol";
import {IVToken} from "../../../contracts/interfaces/IVenus.sol";
import {ForkReport} from "./ForkReport.sol";

contract VenusForkTest is ForkReport {
    address private constant COMPTROLLER = 0xfD36E2c2a6789Db23113685031d7F16329158384;
    address private constant VBNB = 0xA07c5b74C9B40447a954e1466938b865b6BBea36;

    function test_venusCases() public {
        _runCases("venus");
    }

    function _deploy() internal override returns (address) {
        return
            address(
                new VenusLiquidator(address(this), makeAddr("profitReceiver"), POOL, ROUTER, COMPTROLLER, VBNB, WBNB)
            );
    }

    function _underlying(address market) internal view override returns (address) {
        return market == VBNB ? WBNB : IVToken(market).underlying();
    }

    function _liquidationData(Case memory item, uint256 minProfit) internal pure override returns (bytes memory) {
        return abi.encodeCall(
            VenusLiquidator.liquidate,
            (item.debtMarket, item.borrower, item.repayAmount, item.collateralMarket, minProfit, item.path)
        );
    }
}
