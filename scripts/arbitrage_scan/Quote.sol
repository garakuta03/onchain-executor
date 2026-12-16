// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

/// 調査専用。デプロイせず、eth_call の state override でコードだけを差し込んで使う。
/// V2 型と V3 型のプールを順にたどった出力量を見積もる。資金も許可も要らない。
contract Quote {
    struct Hop {
        address pool;
        bool v3;
        bool zeroForOne;
        uint256 fee; // V2 型だけ。手数料を引いた残りの割合(100 万分率)
    }

    function route(Hop[] calldata hops, uint256 amount) external returns (uint256) {
        for (uint256 i; i < hops.length; ++i) {
            amount = hops[i].v3 ? _v3(hops[i], amount) : _v2(hops[i], amount);
            if (amount == 0) return 0;
        }
        return amount;
    }

    function _v2(Hop calldata h, uint256 amount) private view returns (uint256) {
        (bool ok, bytes memory data) = h.pool.staticcall(abi.encodeWithSignature("getReserves()"));
        if (!ok || data.length < 64) return 0;
        (uint256 r0, uint256 r1) = abi.decode(data, (uint256, uint256));
        (uint256 rin, uint256 rout) = h.zeroForOne ? (r0, r1) : (r1, r0);
        uint256 x = amount * h.fee;
        return x * rout / (rin * 1e6 + x);
    }

    function _v3(Hop calldata h, uint256 amount) private returns (uint256) {
        uint160 limit = h.zeroForOne ? 4295128740 : 1461446703485210103287273052203988822378723970341;
        try IPool(h.pool).swap(address(this), h.zeroForOne, int256(amount), limit, "") {
            return 0;
        } catch (bytes memory reason) {
            if (reason.length != 64) return 0;
            (uint256 used, uint256 out) = abi.decode(reason, (uint256, uint256));
            return used == amount ? out : 0; // 流動性が足りず一部だけなら使わない
        }
    }

    // uniswapV3SwapCallback / pancakeV3SwapCallback / algebraSwapCallback は引数が同じ
    fallback() external {
        (int256 d0, int256 d1) = abi.decode(msg.data[4:], (int256, int256));
        bytes memory result = d0 > 0 ? abi.encode(uint256(d0), uint256(-d1)) : abi.encode(uint256(d1), uint256(-d0));
        assembly {
            revert(add(result, 32), mload(result))
        }
    }
}

interface IPool {
    function swap(address, bool, int256, uint160, bytes calldata) external returns (int256, int256);
}
