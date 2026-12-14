// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {IERC20Metadata} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/extensions/IERC20Metadata.sol";
import {Math} from "@openzeppelin-contracts-5.3.0/contracts/utils/math/Math.sol";
import {SafeCast} from "@openzeppelin-contracts-5.3.0/contracts/utils/math/SafeCast.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";
import {VenusLiquidator} from "../../../contracts/VenusLiquidator.sol";
import {IVToken} from "../../../contracts/interfaces/IVenus.sol";
import {ForkReport} from "./ForkReport.sol";

interface IAaveReplayPool {
    function ADDRESSES_PROVIDER() external view returns (IAaveReplayAddressesProvider);
    function FLASHLOAN_PREMIUM_TOTAL() external view returns (uint128);
}

interface IAaveReplayAddressesProvider {
    function getPriceOracle() external view returns (IAaveReplayOracle);
}

interface IAaveReplayOracle {
    function getAssetPrice(address asset) external view returns (uint256);
}

contract VenusForkTest is ForkReport {
    error ForkCreationFailed(uint256 blockNumber);
    error MissingAssetPrice(address asset);
    error UnexpectedMinProfitSuccess();
    error UnexpectedMinProfitRevert(bytes reason);

    // BSC deployment addresses supplied for Task 5. The oracle is resolved on-chain at B-1.
    address private constant POOL = 0x6807dc923806fE8Fd134338EABCA509979a7e0cB;
    address private constant ROUTER = 0x1b81D678ffb9C0263b24A97847620C99d213eB14;
    address private constant COMPTROLLER = 0xfD36E2c2a6789Db23113685031d7F16329158384;
    address private constant VBNB = 0xA07c5b74C9B40447a954e1466938b865b6BBea36;
    address private constant WBNB = 0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c;

    function test_venusCases() public {
        string memory url = vm.envString("BSC_ARCHIVE_RPC_URL");
        Case[] memory cases = _loadCases("verification/cases/venus.json");
        assertEq(cases.length >= 30, true);
        vm.makePersistent(address(this));

        uint256 profitable;
        uint256 failedProfitChecks;
        for (uint256 i; i < cases.length; ++i) {
            Case memory item = cases[i];
            Result memory result = _newResult(item);
            string memory input = string.concat(vm.toString(i), " ", vm.toString(item.txHash));
            if (item.eligible) {
                try this.replayCase(url, item) returns (Result memory measured, uint256 profit, uint256 minProfit) {
                    result = measured;
                    _log("liquidate", input, result.success, result.reason);
                    if (minProfit != 0) {
                        try this.checkMinProfit(url, item, profit, minProfit) {
                            _log("checkMinProfit", input, true, "");
                        } catch (bytes memory reason) {
                            _log("checkMinProfit", input, false, reason);
                            result.success = false;
                            result.reason = reason;
                            ++failedProfitChecks;
                        }
                    }
                } catch (bytes memory reason) {
                    result.reason = reason;
                    _log("liquidate", input, false, reason);
                }
            } else {
                _log("skipIneligible", input, true, "");
            }
            if (result.success && result.netUsd > 0) ++profitable;
            _record(result);
        }

        _writeReport("verification/reports/venus.json");
        assertEq(results.length, cases.length);
        if (profitable == 0) _emitFailureSummary();
        assertEq(failedProfitChecks, 0, "negative-net replay must revert with ProfitTooLow");
        assertGt(profitable, 0, "no profitable Venus replays, see verification/reports/venus.json");
    }

    function _emitFailureSummary() private {
        bytes4[] memory selectors = new bytes4[](results.length);
        uint256[] memory counts = new uint256[](results.length);
        uint256 distinct;
        uint256 nonProfitable;
        uint256 ineligible;
        for (uint256 i; i < results.length; ++i) {
            Result storage result = results[i];
            if (!result.eligible) {
                ++ineligible;
            } else if (result.success) {
                ++nonProfitable;
            } else {
                bytes memory reason = result.reason;
                bytes4 selector = bytes4(reason);
                uint256 index;
                while (index < distinct && selectors[index] != selector) ++index;
                if (index == distinct) {
                    selectors[distinct] = selector;
                    ++distinct;
                }
                ++counts[index];
            }
        }
        emit log_named_uint("Ineligible cases", ineligible);
        emit log_named_uint("Successful cases with nonpositive net USD", nonProfitable);
        for (uint256 i; i < distinct; ++i) {
            emit log_named_uint(
                string.concat("Failures with selector ", vm.toString(bytes.concat(selectors[i]))), counts[i]
            );
        }
    }

    function replayCase(string calldata url, Case calldata item)
        external
        returns (Result memory result, uint256 profit, uint256 minProfit)
    {
        require(msg.sender == address(this));
        VenusLiquidator liquidator = _deployOnFork(url, item.blockNumber - 1);
        result = _newResult(item);

        IAaveReplayPool pool = IAaveReplayPool(POOL);
        IAaveReplayOracle oracle = pool.ADDRESSES_PROVIDER().getPriceOracle();
        address debtAsset = item.debtMarket == VBNB ? WBNB : IVToken(item.debtMarket).underlying();
        uint256 debtPrice = _assetPrice(oracle, debtAsset);
        uint256 wbnbPrice = _assetPrice(oracle, WBNB);
        uint256 debtUnit = 10 ** uint256(IERC20Metadata(debtAsset).decimals());
        // Aave PercentageMath rounds the premium to the nearest base unit, with ties rounded up.
        result.flashFee = (item.repayAmount * pool.FLASHLOAN_PREMIUM_TOTAL() + 5_000) / 10_000;

        profit = _measureLiquidation(liquidator, item, result);

        result.gasCostUsd = Math.mulDiv(result.gasUsed * item.gasPrice, wbnbPrice, 1 ether);
        result.grossProfitUsd = SafeCast.toInt256(Math.mulDiv(profit, debtPrice, debtUnit));
        result.netUsd = result.grossProfitUsd - SafeCast.toInt256(result.gasCostUsd);
        if (result.success && result.netUsd < 0) {
            minProfit = Math.mulDiv(result.gasCostUsd, debtUnit, debtPrice, Math.Rounding.Ceil);
        }
    }

    function _measureLiquidation(VenusLiquidator liquidator, Case calldata item, Result memory result)
        private
        returns (uint256 profit)
    {
        try liquidator.liquidate(
            item.debtMarket, item.borrower, item.repayAmount, item.collateralMarket, 0, item.path
        ) returns (
            uint256 earned
        ) {
            result.gasUsed = vm.lastCallGas().gasTotalUsed + 21_000;
            result.success = true;
            profit = earned;
        } catch (bytes memory reason) {
            result.gasUsed = vm.lastCallGas().gasTotalUsed + 21_000;
            result.reason = reason;
        }
    }

    function checkMinProfit(string calldata url, Case calldata item, uint256 profit, uint256 minProfit) external {
        require(msg.sender == address(this));
        VenusLiquidator liquidator = _deployOnFork(url, item.blockNumber - 1);

        try liquidator.liquidate(
            item.debtMarket, item.borrower, item.repayAmount, item.collateralMarket, minProfit, item.path
        ) returns (
            uint256
        ) {
            revert UnexpectedMinProfitSuccess();
        } catch (bytes memory reason) {
            bytes memory expected = abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, profit, minProfit);
            if (keccak256(reason) != keccak256(expected)) revert UnexpectedMinProfitRevert(reason);
        }
    }

    function _deployOnFork(string calldata url, uint256 blockNumber) private returns (VenusLiquidator) {
        // Foundry's fork error can contain the RPC URL. Discard it before it reaches reporting.
        try vm.createSelectFork(url, blockNumber) returns (uint256) {
            _log("createSelectFork", vm.toString(blockNumber), true, "");
        } catch {
            bytes memory reason = abi.encodeWithSelector(ForkCreationFailed.selector, blockNumber);
            _log("createSelectFork", vm.toString(blockNumber), false, reason);
            revert ForkCreationFailed(blockNumber);
        }
        return new VenusLiquidator(address(this), makeAddr("profitReceiver"), POOL, ROUTER, COMPTROLLER, VBNB, WBNB);
    }

    function _assetPrice(IAaveReplayOracle oracle, address asset) private view returns (uint256 price) {
        try oracle.getAssetPrice(asset) returns (uint256 value) {
            price = value;
        } catch {
            revert MissingAssetPrice(asset);
        }
        if (price == 0) revert MissingAssetPrice(asset);
    }

    function _newResult(Case memory item) private pure returns (Result memory result) {
        result.txHash = item.txHash;
        result.blockNumber = item.blockNumber;
        result.eligible = item.eligible;
    }
}
