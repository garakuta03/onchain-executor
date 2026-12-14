// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";
import {IERC20Metadata} from "@openzeppelin-contracts-5.3.0/contracts/token/ERC20/extensions/IERC20Metadata.sol";
import {Math} from "@openzeppelin-contracts-5.3.0/contracts/utils/math/Math.sol";
import {SafeCast} from "@openzeppelin-contracts-5.3.0/contracts/utils/math/SafeCast.sol";
import {LiquidatorBase} from "../../../contracts/LiquidatorBase.sol";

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

abstract contract ForkReport is Test {
    error BlockForkCreationFailed(uint256 blockNumber);
    error TransactionForkCreationFailed(bytes32 txHash);
    error MissingAssetPrice(address asset);
    error MissingSwapPath();
    error ZeroRepayAmount();

    address internal constant POOL = 0x6807dc923806fE8Fd134338EABCA509979a7e0cB;
    address internal constant ROUTER = 0x1b81D678ffb9C0263b24A97847620C99d213eB14;
    address internal constant WBNB = 0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c;

    struct Case {
        bytes32 txHash;
        uint256 blockNumber;
        bool eligible;
        address borrower;
        address debtMarket;
        address collateralMarket;
        uint256 repayAmount;
        bytes path;
        uint256 gasPrice;
    }

    enum Status {
        NotExecuted,
        Ineligible,
        Failed,
        Success
    }

    struct Replay {
        Status status;
        int256 grossProfitUsd;
        int256 netUsd;
        uint256 flashFee;
        uint256 gasUsed;
        uint256 gasCostUsd;
        bytes reason;
    }

    struct Result {
        Replay independent;
        Replay sequential;
        Replay atTx;
    }

    struct Pricing {
        uint256 debtPrice;
        uint256 debtUnit;
        uint256 wbnbPrice;
        uint256 flashFee;
    }

    struct Totals {
        uint256 successCount;
        uint256 positiveCount;
        uint256 positiveNetUsd;
    }

    function _deploy() internal virtual returns (address);
    function _underlying(address market) internal view virtual returns (address);
    function _liquidationData(Case memory item, uint256 minProfit) internal pure virtual returns (bytes memory);

    function _runCases(string memory protocol) internal {
        require(vm.envExists("BSC_ARCHIVE_RPC_URL"), "BSC_ARCHIVE_RPC_URL is required for fork tests");
        Case[] memory cases = _loadCases(string.concat("verification/cases/", protocol, ".json"));
        assertGe(cases.length, 30, "expected at least 30 cases per protocol");
        vm.makePersistent(address(this));

        Result[] memory results = new Result[](cases.length);
        uint256 failedProfitChecks;
        for (uint256 i; i < cases.length; ++i) {
            Case memory item = cases[i];
            if (item.eligible) {
                _selectBeforeBlock(item.blockNumber - 1);
                (Replay memory independent, uint256 profit, uint256 minProfit) =
                    _replay(_deploy(), item, i, "liquidate");
                results[i].independent = independent;
                if (minProfit != 0 && !_checkMinProfit(item, i, profit, minProfit)) ++failedProfitChecks;
            } else {
                results[i].independent.status = Status.Ineligible;
                _log("skipIneligible", _logInput(item, i), true, "");
            }

            _selectBeforeTransaction(item);
            (results[i].atTx,,) = _replay(_deploy(), item, i, "atWinnerPosition");
        }
        _runSequential(cases, results);

        string memory reportPath = string.concat("verification/reports/", protocol, ".json");
        uint256 profitable = _writeReport(reportPath, cases, results);
        if (profitable == 0) _emitFailureSummary(results);
        assertEq(failedProfitChecks, 0, "negative-net replay must revert with ProfitTooLow");
        assertGt(profitable, 0, string.concat("no profitable independent replays, see ", reportPath));
    }

    function _runSequential(Case[] memory cases, Result[] memory results) private {
        bool[] memory replayed = new bool[](cases.length);
        for (uint256 i; i < cases.length; ++i) {
            if (!cases[i].eligible || replayed[i]) continue;

            uint256 blockNumber = cases[i].blockNumber;
            uint256 eligibleCount;
            for (uint256 j = i; j < cases.length; ++j) {
                if (cases[j].eligible && cases[j].blockNumber == blockNumber) ++eligibleCount;
            }
            if (eligibleCount == 1) {
                results[i].sequential = results[i].independent;
                continue;
            }

            _selectBeforeBlock(blockNumber - 1);
            address liquidator = _deploy();
            // The fixture lists same-block events in descending log order.
            for (uint256 j = cases.length; j > i;) {
                --j;
                if (!cases[j].eligible || cases[j].blockNumber != blockNumber) continue;
                replayed[j] = true;
                (results[j].sequential,,) = _replay(liquidator, cases[j], j, "sameBlockSequential");
            }
        }
    }

    function _selectBeforeBlock(uint256 blockNumber) private {
        try vm.createSelectFork("bsc", blockNumber) returns (uint256) {
            _log("createSelectFork", vm.toString(blockNumber), true, "");
        } catch {
            revert BlockForkCreationFailed(blockNumber);
        }
    }

    function _selectBeforeTransaction(Case memory item) private {
        try vm.createSelectFork("bsc", item.txHash) returns (uint256) {
            _log("createSelectFork", vm.toString(item.txHash), true, "");
        } catch {
            revert TransactionForkCreationFailed(item.txHash);
        }
        assertEq(vm.getBlockNumber(), item.blockNumber, "transaction fork block differs from fixture");
    }

    function _replay(address liquidator, Case memory item, uint256 index, string memory mode)
        private
        returns (Replay memory result, uint256 profit, uint256 minProfit)
    {
        try this.readPricing(item) returns (Pricing memory pricing) {
            result.flashFee = pricing.flashFee;
            bytes memory data = _liquidationData(item, 0);
            (bool success, bytes memory output) = liquidator.call(data);
            result.gasUsed = vm.lastCallGas().gasTotalUsed + 21_000;
            result.status = success ? Status.Success : Status.Failed;
            if (success) {
                profit = abi.decode(output, (uint256));
            } else {
                result.reason = output;
            }

            result.gasCostUsd = Math.mulDiv(result.gasUsed * item.gasPrice, pricing.wbnbPrice, 1 ether);
            result.grossProfitUsd = SafeCast.toInt256(Math.mulDiv(profit, pricing.debtPrice, pricing.debtUnit));
            result.netUsd = result.grossProfitUsd - SafeCast.toInt256(result.gasCostUsd);
            if (success && result.netUsd < 0) {
                minProfit = Math.mulDiv(result.gasCostUsd, pricing.debtUnit, pricing.debtPrice, Math.Rounding.Ceil);
            }
        } catch (bytes memory reason) {
            result.reason = reason;
        }
        _log(mode, _logInput(item, index), result.status == Status.Success, result.reason);
    }

    // An external view call lets the harness report unavailable pricing or swap inputs per case.
    function readPricing(Case calldata item) external view returns (Pricing memory pricing) {
        if (item.repayAmount == 0) revert ZeroRepayAmount();
        address debtAsset = _underlying(item.debtMarket);
        if (item.path.length == 0 && debtAsset != _underlying(item.collateralMarket)) revert MissingSwapPath();

        IAaveReplayPool pool = IAaveReplayPool(POOL);
        IAaveReplayOracle oracle = pool.ADDRESSES_PROVIDER().getPriceOracle();
        pricing.debtPrice = _assetPrice(oracle, debtAsset);
        pricing.wbnbPrice = _assetPrice(oracle, WBNB);
        pricing.debtUnit = 10 ** uint256(IERC20Metadata(debtAsset).decimals());
        // Aave rounds the premium to the nearest base unit, with ties rounded up.
        pricing.flashFee = (item.repayAmount * pool.FLASHLOAN_PREMIUM_TOTAL() + 5_000) / 10_000;
    }

    function _assetPrice(IAaveReplayOracle oracle, address asset) private view returns (uint256 price) {
        try oracle.getAssetPrice(asset) returns (uint256 value) {
            price = value;
        } catch {
            revert MissingAssetPrice(asset);
        }
        if (price == 0) revert MissingAssetPrice(asset);
    }

    function _checkMinProfit(Case memory item, uint256 index, uint256 profit, uint256 minProfit)
        private
        returns (bool checked)
    {
        _selectBeforeBlock(item.blockNumber - 1);
        address liquidator = _deploy();
        (bool success, bytes memory output) = liquidator.call(_liquidationData(item, minProfit));
        bytes memory expected = abi.encodeWithSelector(LiquidatorBase.ProfitTooLow.selector, profit, minProfit);
        checked = !success && keccak256(output) == keccak256(expected);
        _log("checkMinProfit", _logInput(item, index), checked, checked || success ? bytes("") : output);
    }

    function _logInput(Case memory item, uint256 index) private pure returns (string memory) {
        return string.concat(vm.toString(index), " ", vm.toString(item.txHash));
    }

    function _loadCases(string memory path) internal view returns (Case[] memory cases) {
        string memory json = vm.readFile(path);
        uint256 count;
        while (vm.keyExistsJson(json, _caseKey(count))) ++count;

        cases = new Case[](count);
        for (uint256 i; i < count; ++i) {
            string memory key = _caseKey(i);
            cases[i] = Case({
                txHash: vm.parseJsonBytes32(json, string.concat(key, ".txHash")),
                blockNumber: vm.parseJsonUint(json, string.concat(key, ".block")),
                eligible: vm.parseJsonBool(json, string.concat(key, ".eligible")),
                borrower: vm.parseJsonAddress(json, string.concat(key, ".borrower")),
                debtMarket: vm.parseJsonAddress(json, string.concat(key, ".debtMarket")),
                collateralMarket: vm.parseJsonAddress(json, string.concat(key, ".collateralMarket")),
                repayAmount: vm.parseUint(vm.parseJsonString(json, string.concat(key, ".repayAmount"))),
                path: vm.parseJsonBytes(json, string.concat(key, ".path")),
                gasPrice: vm.parseUint(vm.parseJsonString(json, string.concat(key, ".gasPrice")))
            });
        }
    }

    function _log(string memory action, string memory input, bool ok, bytes memory error_) internal {
        string memory key = "forkLog";
        vm.serializeUint(key, "ts", vm.unixTime());
        vm.serializeString(key, "actor", "fork");
        vm.serializeString(key, "action", action);
        vm.serializeString(key, "input", input);
        vm.serializeBool(key, "ok", ok);
        string memory line = vm.serializeBytes(key, "error", error_);
        vm.createDir("verification/logs", true);
        vm.writeLine("verification/logs/fork.jsonl", line);
    }

    function _writeReport(string memory path, Case[] memory cases, Result[] memory results) private returns (uint256) {
        string memory json = string.concat(
            '{"fieldDocs":{',
            '"grossProfitUsd":"Profit after the flash fee, in integer 1e8 USD units.",',
            '"netUsd":"Gross profit less gas cost, in integer 1e8 USD units.",',
            '"gasCostUsd":"Gas cost in integer 1e8 USD units.",',
            '"flashFee":"Quoted flash loan fee in debt asset base units.",',
            '"reason":"Hex-encoded failure data, or 0x when absent.",',
            '"seqStatus":"Sequential replay status. A sole eligible case uses its independent (B-1) status.",',
            '"seqSuccess":"Whether the sequential replay succeeded. A sole eligible case uses its independent (B-1) result.",',
            '"seqNetUsd":"Sequential net USD in integer 1e8 USD units. A sole eligible case uses its independent (B-1) result.",',
            '"atTxStatus":"Replay status immediately before the winner transaction.",',
            '"positiveNetUsd":"Sum of positive net USD from successful replays, in integer 1e8 USD units."},"cases":['
        );
        Totals memory independent;
        Totals memory sequential;
        Totals memory atTx;
        for (uint256 i; i < cases.length; ++i) {
            Result memory result = results[i];
            json = string.concat(json, i == 0 ? "\n" : ",\n", _serializeResult(i, cases[i], result));
            _addTotals(independent, result.independent);
            _addTotals(sequential, result.sequential);
            _addTotals(atTx, result.atTx);
        }
        vm.createDir("verification/reports", true);
        vm.writeFile(
            path,
            string.concat(
                json,
                '\n],"totals":{"independent":',
                _serializeTotals(independent),
                ',"sameBlockSequential":',
                _serializeTotals(sequential),
                ',"atWinnerPosition":',
                _serializeTotals(atTx),
                "}}\n"
            )
        );
        return independent.positiveCount;
    }

    function _addTotals(Totals memory totals, Replay memory replay) private pure {
        if (replay.status != Status.Success) return;
        ++totals.successCount;
        if (replay.netUsd > 0) {
            ++totals.positiveCount;
            totals.positiveNetUsd += uint256(replay.netUsd);
        }
    }

    function _serializeTotals(Totals memory totals) private returns (string memory) {
        string memory key = "forkTotals";
        vm.serializeUint(key, "successCount", totals.successCount);
        vm.serializeUint(key, "positiveCount", totals.positiveCount);
        return vm.serializeUint(key, "positiveNetUsd", totals.positiveNetUsd);
    }

    function _caseKey(uint256 index) private pure returns (string memory) {
        return string.concat(".cases[", vm.toString(index), "]");
    }

    function _serializeResult(uint256 index, Case memory item, Result memory result) private returns (string memory) {
        string memory key = "forkResult";
        Replay memory independent = result.independent;
        vm.serializeUint(key, "caseIndex", index);
        vm.serializeAddress(key, "borrower", item.borrower);
        vm.serializeBytes32(key, "txHash", item.txHash);
        vm.serializeUint(key, "blockNumber", item.blockNumber);
        vm.serializeBool(key, "eligible", item.eligible);
        vm.serializeString(key, "status", _status(independent.status));
        vm.serializeBool(key, "success", independent.status == Status.Success);
        vm.serializeInt(key, "grossProfitUsd", independent.grossProfitUsd);
        vm.serializeInt(key, "netUsd", independent.netUsd);
        vm.serializeUint(key, "flashFee", independent.flashFee);
        vm.serializeUint(key, "gasUsed", independent.gasUsed);
        vm.serializeUint(key, "gasCostUsd", independent.gasCostUsd);
        vm.serializeBytes(key, "reason", independent.reason);
        vm.serializeString(key, "seqStatus", _status(result.sequential.status));
        vm.serializeBool(key, "seqSuccess", result.sequential.status == Status.Success);
        vm.serializeInt(key, "seqNetUsd", result.sequential.netUsd);
        vm.serializeBytes(key, "seqReason", result.sequential.reason);
        vm.serializeString(key, "atTxStatus", _status(result.atTx.status));
        vm.serializeBool(key, "atTxSuccess", result.atTx.status == Status.Success);
        vm.serializeInt(key, "atTxNetUsd", result.atTx.netUsd);
        return vm.serializeBytes(key, "atTxReason", result.atTx.reason);
    }

    function _status(Status status) private pure returns (string memory) {
        if (status == Status.Success) return "success";
        if (status == Status.Failed) return "failed";
        if (status == Status.Ineligible) return "ineligible";
        return "not-executed";
    }

    function _emitFailureSummary(Result[] memory results) private {
        uint256[4] memory counts;
        for (uint256 i; i < results.length; ++i) {
            Replay memory replay = results[i].independent;
            ++counts[uint256(replay.status)];
            if (replay.reason.length != 0) {
                emit log_named_bytes(
                    string.concat("Independent replay reason for case ", vm.toString(i)), replay.reason
                );
            }
        }
        emit log_named_uint("Ineligible cases", counts[uint256(Status.Ineligible)]);
        emit log_named_uint("Cases not executed", counts[uint256(Status.NotExecuted)]);
        emit log_named_uint("Failed liquidations", counts[uint256(Status.Failed)]);
        emit log_named_uint("Successful cases with nonpositive net USD", counts[uint256(Status.Success)]);
    }
}
