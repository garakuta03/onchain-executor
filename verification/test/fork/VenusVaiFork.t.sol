// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test, console2} from "forge-std-1.9.7/Test.sol";
import {stdJson} from "forge-std-1.9.7/StdJson.sol";
import {IVToken} from "../../../contracts/interfaces/IVenus.sol";
import {VaiLiquidator} from "../../../contracts/VaiLiquidator.sol";

/// 過去の VAI の清算を、直前のブロック(N-1)の状態でVaiLiquidator から実行できるかを調べる。
/// 返済額は実際の 2・1・0.5・0.25 倍、担保の売り先は候補をすべて試し、利益が最大のものを記録する。
contract VenusVaiForkTest is Test {
    using stdJson for string;

    address private constant POOL = 0x6807dc923806fE8Fd134338EABCA509979a7e0cB;
    address private constant ROUTER = 0x1b81D678ffb9C0263b24A97847620C99d213eB14;
    address private constant WBNB = 0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c;
    address private constant USDT = 0x55d398326f99059fF775485246999027B3197955;
    address private constant COMPTROLLER = 0xfD36E2c2a6789Db23113685031d7F16329158384;
    address private constant VAI = 0x4BD17003473389A42DAF6a0a729f6Fdb328BbBd7;
    address private constant VBNB = 0xA07c5b74C9B40447a954e1466938b865b6BBea36;
    string private constant OUT = "verification/logs/venus-vai.csv";

    struct Best {
        uint256 profit;
        uint256 repay;
        uint256 gasUsed;
        bool ok;
        bytes reason;
    }

    function test_vaiCases() public {
        string memory json = vm.readFile("verification/cases/venus-vai.json");
        uint256[] memory blocks = json.readUintArray(".block");
        address[] memory borrowers = json.readAddressArray(".borrower");
        address[] memory collaterals = json.readAddressArray(".vCollateral");
        uint256[] memory repays = json.readUintArray(".repay");

        vm.writeFile(OUT, "index,block,ok,profit_usdt_wei,repay_vai_wei,gas_used,reason\n");
        for (uint256 i; i < blocks.length; ++i) {
            vm.createSelectFork("bsc", blocks[i] - 1);
            Best memory best = _case(borrowers[i], collaterals[i], repays[i]);
            vm.writeLine(
                OUT,
                string.concat(
                    vm.toString(i), ",", vm.toString(blocks[i]), ",", best.ok ? "1" : "0", ",",
                    vm.toString(best.profit), ",", vm.toString(best.repay), ",", vm.toString(best.gasUsed), ",",
                    best.ok ? "" : vm.toString(best.reason)
                )
            );
            console2.log(i, best.ok, best.profit / 1e16, best.repay / 1e18);
        }
    }

    struct Trial {
        VaiLiquidator liquidator;
        address borrower;
        address vCollateral;
        uint256 amount;
        bytes path;
    }

    function _case(address borrower, address vCollateral, uint256 repay) private returns (Best memory best) {
        Trial memory t;
        t.liquidator = new VaiLiquidator(
            address(this), makeAddr("profitReceiver"), POOL, ROUTER, COMPTROLLER, VBNB, WBNB, USDT, VAI
        );
        t.borrower = borrower;
        t.vCollateral = vCollateral;
        bytes[] memory paths = _paths(vCollateral == VBNB ? WBNB : IVToken(vCollateral).underlying());
        uint256 snapshot = vm.snapshotState();

        for (uint256 quarters = 8; quarters > 0; quarters /= 2) {
            t.amount = repay * quarters / 4;
            for (uint256 p; p < paths.length; ++p) {
                t.path = paths[p];
                _try(t, best, quarters == 4);
                vm.revertToState(snapshot);
            }
        }
    }

    function _try(Trial memory t, Best memory best, bool keepReason) private {
        uint256 gasBefore = gasleft();
        try t.liquidator.liquidate(t.borrower, t.amount, t.vCollateral, 0, t.path) returns (uint256 profit) {
            if (!best.ok || profit > best.profit) {
                best.ok = true;
                best.profit = profit;
                best.repay = t.amount;
                best.gasUsed = gasBefore - gasleft();
                best.reason = "";
            }
        } catch (bytes memory reason) {
            if (!best.ok && keepReason) best.reason = reason; // 実際と同じ返済額の理由を残す
        }
    }

    function _paths(address asset) private pure returns (bytes[] memory paths) {
        if (asset == USDT) {
            paths = new bytes[](1);
            return paths;
        }
        uint24[3] memory fees = [uint24(500), 100, 2500];
        paths = new bytes[](asset == WBNB ? 3 : 9);
        uint256 n;
        for (uint256 i; i < 3; ++i) {
            paths[n++] = abi.encodePacked(asset, fees[i], USDT);
            if (asset != WBNB) {
                paths[n++] = abi.encodePacked(asset, fees[i], WBNB, uint24(100), USDT);
                paths[n++] = abi.encodePacked(asset, fees[i], WBNB, uint24(500), USDT);
            }
        }
    }
}
