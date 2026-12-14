// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test} from "forge-std-1.9.7/Test.sol";

abstract contract ForkReport is Test {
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

    struct Result {
        bytes32 txHash;
        uint256 blockNumber;
        bool eligible;
        bool success;
        int256 grossProfitUsd;
        int256 netUsd;
        uint256 flashFee;
        uint256 gasUsed;
        uint256 gasCostUsd;
        bytes reason;
    }

    Result[] internal results;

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

    function _record(Result memory result) internal {
        results.push(result);
    }

    function _writeReport(string memory path) internal {
        string memory json = string.concat(
            '{"fieldDocs":{',
            '"grossProfitUsd":"Profit after the flash fee, in integer 1e8 USD units.",',
            '"netUsd":"Gross profit less gas cost, in integer 1e8 USD units.",',
            '"gasCostUsd":"Gas cost in integer 1e8 USD units.",',
            '"flashFee":"Flash loan fee in debt asset base units.",',
            '"reason":"Hex-encoded failure data, or 0x when absent."},"cases":['
        );
        for (uint256 i; i < results.length; ++i) {
            json = string.concat(json, i == 0 ? "\n" : ",\n", _serializeResult(results[i]));
        }
        vm.writeFile(path, string.concat(json, "\n]}\n"));
    }

    function _caseKey(uint256 index) private pure returns (string memory) {
        return string.concat(".cases[", vm.toString(index), "]");
    }

    function _serializeResult(Result storage result) private returns (string memory) {
        string memory key = "forkResult";
        vm.serializeBytes32(key, "txHash", result.txHash);
        vm.serializeUint(key, "blockNumber", result.blockNumber);
        vm.serializeBool(key, "eligible", result.eligible);
        vm.serializeBool(key, "success", result.success);
        vm.serializeInt(key, "grossProfitUsd", result.grossProfitUsd);
        vm.serializeInt(key, "netUsd", result.netUsd);
        vm.serializeUint(key, "flashFee", result.flashFee);
        vm.serializeUint(key, "gasUsed", result.gasUsed);
        vm.serializeUint(key, "gasCostUsd", result.gasCostUsd);
        return vm.serializeBytes(key, "reason", result.reason);
    }
}
