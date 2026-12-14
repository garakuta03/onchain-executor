// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

// BNB Chain path confirmed by the controller:
// Comptroller 0xfD36E2c2a6789Db23113685031d7F16329158384 returned Liquidator
// 0x0870793286aaDA55D39CE7f82fb2766e8004cF43 (implementation
// 0xc8c6f55debb47f724761920b79dc3ab5399dbc62). Resolve it at runtime.
// The Liquidator's payable liquidateBorrow selector (0x64fd7078) was confirmed in bytecode.
// It pulls ERC20 repayment by allowance or accepts msg.value for vBNB debt.
// It keeps 50% of the liquidation bonus for the treasury. forceVAILiquidate was false.
// vBNB: 0xA07c5b74C9B40447a954e1466938b865b6BBea36.
interface IVenusComptroller {
    function liquidatorContract() external view returns (address);
}

interface IVenusLiquidator {
    function liquidateBorrow(address vToken, address borrower, uint256 repayAmount, address vTokenCollateral)
        external
        payable;
}

interface IVToken {
    function underlying() external view returns (address);
    function liquidateBorrow(address borrower, uint256 repayAmount, address vTokenCollateral)
        external
        returns (uint256 errorCode);
    function redeem(uint256 amount) external returns (uint256 errorCode);
}

interface IVBNB {
    function liquidateBorrow(address borrower, address vTokenCollateral) external payable;
}

interface IWBNB {
    function deposit() external payable;
    function withdraw(uint256 amount) external;
}
