// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {AaveV3Liquidator} from "../../../contracts/AaveV3Liquidator.sol";
import {ForkReport} from "./ForkReport.sol";

contract AaveForkTest is ForkReport {
    function test_aaveCases() public {
        _runCases("aave");
    }

    function _deploy() internal override returns (address) {
        return address(new AaveV3Liquidator(address(this), makeAddr("profitReceiver"), POOL, ROUTER, POOL));
    }

    function _underlying(address market) internal pure override returns (address) {
        return market;
    }

    function _liquidationData(Case memory item, uint256 minProfit) internal pure override returns (bytes memory) {
        return abi.encodeCall(
            AaveV3Liquidator.liquidate,
            (item.collateralMarket, item.debtMarket, item.borrower, item.repayAmount, minProfit, item.path)
        );
    }
}
