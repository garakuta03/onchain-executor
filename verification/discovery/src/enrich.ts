import {
  BaseError, ContractFunctionRevertedError, ContractFunctionZeroDataError,
  decodeEventLog, encodePacked, formatUnits, parseAbi, parseAbiItem, zeroAddress,
} from 'viem';
import type { Address, Hex, Log, TransactionReceipt } from 'viem';
import { log } from './log.js';
import { DiscoveryError } from './rpc.js';
import type { Rpc } from './rpc.js';
import { caseFile, caseKey, isCase, mergeCases, readJson, writeJson } from './storage.js';
import type { Case, CaseRow, Protocol } from './types.js';

// BSC deployments supplied in Task 2. Oracle and market addresses come from the contracts.
export const aavePool = '0x6807dc923806fe8fd134338eabca509979a7e0cb';
const comptroller = '0xfd36e2c2a6789db23113685031d7f16329158384';
const vBnb = '0xa07c5b74c9b40447a954e1466938b865b6bbea36';
const wBnb: Address = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c';
const usdt: Address = '0x55d398326f99059ff775485246999027b3197955';
const quoter = '0xb048bbc1ee6b733fffcfb9e9cef7375518e25997';
const mantissa = 10n ** 18n;
const fees = [100, 500, 2500, 10000];

export const events = {
  venus: parseAbiItem('event LiquidateBorrow(address liquidator, address borrower, uint256 repayAmount, address vTokenCollateral, uint256 seizeTokens)'),
  aave: parseAbiItem('event LiquidationCall(address indexed collateralAsset, address indexed debtAsset, address indexed user, uint256 debtToCover, uint256 liquidatedCollateralAmount, address liquidator, bool receiveAToken)'),
};

const abi = parseAbi([
  'function getAllMarkets() view returns (address[])',
  'function oracle() view returns (address)',
  'function getUnderlyingPrice(address market) view returns (uint256)',
  'function getAccountLiquidity(address borrower) view returns (uint256 errorCode, uint256 liquidity, uint256 shortfall)',
  'function liquidatorContract() view returns (address)',
  'function liquidationIncentiveMantissa() view returns (uint256)',
  'function getEffectiveLiquidationIncentive(address borrower, address vTokenCollateral) view returns (uint256)',
  'function treasuryPercentMantissa() view returns (uint256)',
  'function closeFactorMantissa() view returns (uint256)',
  'function borrowBalanceStored(address borrower) view returns (uint256)',
  'function exchangeRateStored() view returns (uint256)',
  'function underlying() view returns (address)',
  'function decimals() view returns (uint8)',
  'function ADDRESSES_PROVIDER() view returns (address)',
  'function getPriceOracle() view returns (address)',
  'function getPoolDataProvider() view returns (address)',
  'function getAssetPrice(address asset) view returns (uint256)',
  'function getUserAccountData(address user) view returns (uint256, uint256, uint256, uint256, uint256, uint256 healthFactor)',
  'function getUserReserveData(address asset, address user) view returns (uint256 currentATokenBalance, uint256 currentStableDebt, uint256 currentVariableDebt, uint256 principalStableDebt, uint256 scaledVariableDebt, uint256 stableBorrowRate, uint256 liquidityRate, uint40 stableRateLastUpdated, bool usageAsCollateralEnabled)',
  'function quoteExactInput(bytes path, uint256 amountIn) returns (uint256 amountOut, uint160[] sqrtPriceX96AfterList, uint32[] initializedTicksCrossedList, uint256 gasEstimate)',
] as const);

export async function marketAddresses(rpc: Rpc, protocol: Protocol): Promise<Address[]> {
  if (protocol === 'aave') return [aavePool];
  return [...await rpc.readContract({ address: comptroller, abi, functionName: 'getAllMarkets' })];
}

export type Liquidation = {
  block: bigint;
  txHash: Hex;
  borrower: Address;
  debtMarket: Address;
  collateralMarket: Address;
  actualRepay: bigint;
  collateralReceived: bigint;
};

export function decodeLiquidation(protocol: Protocol, entry: Log, emitters: ReadonlySet<string>): Liquidation | undefined {
  if (entry.removed || !emitters.has(entry.address.toLowerCase()) || entry.blockNumber === null) return;
  if (entry.transactionHash === null || !/^0x[0-9a-f]{64}$/i.test(entry.transactionHash)) return;
  const base = { block: entry.blockNumber, txHash: entry.transactionHash };
  try {
    if (protocol === 'venus') {
      const { args } = decodeEventLog({ abi: [events.venus], data: entry.data, topics: entry.topics });
      return {
        ...base, borrower: args.borrower, debtMarket: entry.address, collateralMarket: args.vTokenCollateral,
        actualRepay: args.repayAmount, collateralReceived: args.seizeTokens,
      };
    }
    const { args } = decodeEventLog({ abi: [events.aave], data: entry.data, topics: entry.topics });
    return {
      ...base, borrower: args.user, debtMarket: args.debtAsset, collateralMarket: args.collateralAsset,
      actualRepay: args.debtToCover, collateralReceived: args.liquidatedCollateralAmount,
    };
  } catch {
    return;
  }
}

export function capRepay(actualRepay: bigint, limit: bigint): bigint {
  return actualRepay < limit ? actualRepay : limit;
}

export function aaveCloseFactorLimit({
  healthFactor, reserveDebt, totalDebtBase, debtPrice, debtUnit, collateralBase,
}: {
  healthFactor: bigint;
  reserveDebt: bigint;
  totalDebtBase: bigint;
  debtPrice: bigint;
  debtUnit: bigint;
  collateralBase: bigint;
}): bigint {
  const minimumBase = 2_000n * 10n ** 8n;
  if (healthFactor <= 95n * mantissa / 100n
    || reserveDebt * debtPrice / debtUnit < minimumBase
    || collateralBase < minimumBase) {
    return reserveDebt;
  }
  // Aave's percentage math rounds half up in base currency.
  const halfTotalDebtBase = (totalDebtBase + 1n) / 2n;
  return capRepay(reserveDebt, halfTotalDebtBase * debtUnit / debtPrice);
}

export function venusSeizeForQuote(
  seized: bigint, repayAmount: bigint, actualRepay: bigint, liquidator: Address,
  incentive: bigint, treasuryPercent: bigint,
): bigint {
  if (actualRepay === 0n) return 0n;
  if (liquidator.toLowerCase() !== zeroAddress) {
    const bonus = seized * (incentive - mantissa) / incentive;
    seized -= bonus * treasuryPercent / mantissa;
  }
  return seized * repayAmount / actualRepay;
}

export function* candidatePaths(collateral: Address, debt: Address): Generator<Hex> {
  if (collateral.toLowerCase() === debt.toLowerCase()) return;
  for (const fee of fees) {
    yield encodePacked(['address', 'uint24', 'address'], [collateral, fee, debt]);
  }
  for (const intermediate of [wBnb, usdt]) {
    if ([collateral.toLowerCase(), debt.toLowerCase()].includes(intermediate)) continue;
    for (const firstFee of fees) {
      for (const secondFee of fees) {
        yield encodePacked(['address', 'uint24', 'address', 'uint24', 'address'], [collateral, firstFee, intermediate, secondFee, debt]);
      }
    }
  }
}

async function bestPath(rpc: Rpc, collateral: Address, debt: Address, amountIn: bigint, blockNumber: bigint): Promise<Hex> {
  if (collateral.toLowerCase() === debt.toLowerCase()) return '0x';
  let best: Hex = '0x';
  let maxOut: bigint | undefined;
  for (const path of candidatePaths(collateral, debt)) {
    try {
      const { result: [amountOut] } = await rpc.simulateContract({
        address: quoter, abi, functionName: 'quoteExactInput', args: [path, amountIn], blockNumber,
      });
      if (maxOut === undefined || amountOut > maxOut) {
        maxOut = amountOut;
        best = path;
      }
    } catch {
      log('quote_path', { path, amountIn, blockNumber }, false, 'Quote failed');
    }
  }
  log('select_path', { collateral, debt, amountIn, blockNumber, path: best }, best !== '0x',
    best === '0x' ? 'No candidate quoted successfully' : undefined);
  return best;
}

async function underlying(rpc: Rpc, market: Address, blockNumber: bigint): Promise<Address> {
  if (market.toLowerCase() === vBnb) return wBnb;
  return rpc.readContract({ address: market, abi, functionName: 'underlying', blockNumber });
}

export async function buildCase(
  rpc: Rpc, protocol: Protocol, source: Case['source'], event: Liquidation,
  receipt?: TransactionReceipt, filterByUsd = false,
): Promise<Case | undefined> {
  if (event.block < 1n) throw new DiscoveryError('Liquidation has no preceding block');
  const blockNumber = event.block - 1n;
  const { borrower, debtMarket, collateralMarket, actualRepay } = event;
  const at = { abi, blockNumber };
  let debt = debtMarket;
  let collateral = collateralMarket;
  let collateralAmount = event.collateralReceived;
  let repayAmount: bigint;
  let repayUsd: number;
  let eligible: boolean;
  function shouldFilter(repayUsd: number): boolean {
    if (!filterByUsd || !(repayUsd < 500 || repayUsd > 50_000)) return false;
    log('filter_case', { protocol, txHash: event.txHash, repayUsd }, true);
    return true;
  }

  if (protocol === 'venus') {
    const oracle = await rpc.readContract({ ...at, address: comptroller, functionName: 'oracle' });
    const price = await rpc.readContract({ ...at, address: oracle, functionName: 'getUnderlyingPrice', args: [debtMarket] });
    // Underlying atomic units and the oracle's scaling multiply to 36 decimals.
    repayUsd = Number(formatUnits(actualRepay * price, 36));
    if (shouldFilter(repayUsd)) return;
    const [error, , shortfall] = await rpc.readContract({ ...at, address: comptroller, functionName: 'getAccountLiquidity', args: [borrower] });
    if (error !== 0n) throw new DiscoveryError('Venus getAccountLiquidity returned a nonzero error code');
    eligible = shortfall > 0n;
    const debtBalance = await rpc.readContract({ ...at, address: debtMarket, functionName: 'borrowBalanceStored', args: [borrower] });
    const closeFactor = await rpc.readContract({ ...at, address: comptroller, functionName: 'closeFactorMantissa' });
    repayAmount = capRepay(actualRepay, debtBalance * closeFactor / mantissa);
    debt = await underlying(rpc, debtMarket, blockNumber);
    collateral = await underlying(rpc, collateralMarket, blockNumber);
    if (debt.toLowerCase() !== collateral.toLowerCase()) {
      const exchangeRate = await rpc.readContract({ ...at, address: collateralMarket, functionName: 'exchangeRateStored' });
      const liquidator = await rpc.readContract({ ...at, address: comptroller, functionName: 'liquidatorContract' });
      let incentive = mantissa;
      let treasuryPercent = 0n;
      if (liquidator.toLowerCase() !== zeroAddress) {
        try {
          incentive = await rpc.readContract({ ...at, address: comptroller, functionName: 'liquidationIncentiveMantissa' });
        } catch (error) {
          const reverted = error instanceof BaseError && error.walk(cause =>
            cause instanceof ContractFunctionRevertedError || cause instanceof ContractFunctionZeroDataError);
          if (!(reverted instanceof ContractFunctionRevertedError || reverted instanceof ContractFunctionZeroDataError)) throw error;
          incentive = await rpc.readContract({
            ...at, address: comptroller, functionName: 'getEffectiveLiquidationIncentive', args: [borrower, collateralMarket],
          });
        }
        treasuryPercent = await rpc.readContract({ ...at, address: liquidator, functionName: 'treasuryPercentMantissa' });
      }
      const seizeForQuote = venusSeizeForQuote(collateralAmount, repayAmount, actualRepay, liquidator, incentive, treasuryPercent);
      collateralAmount = seizeForQuote * exchangeRate / mantissa;
    }
  } else {
    const provider = await rpc.readContract({ ...at, address: aavePool, functionName: 'ADDRESSES_PROVIDER' });
    const oracle = await rpc.readContract({ ...at, address: provider, functionName: 'getPriceOracle' });
    const debtPrice = await rpc.readContract({ ...at, address: oracle, functionName: 'getAssetPrice', args: [debt] });
    const debtDecimals = await rpc.readContract({ ...at, address: debt, functionName: 'decimals' });
    repayUsd = Number(formatUnits(actualRepay * debtPrice, debtDecimals + 8));
    if (shouldFilter(repayUsd)) return;

    const [, totalDebtBase, , , , healthFactor] = await rpc.readContract({
      ...at, address: aavePool, functionName: 'getUserAccountData', args: [borrower],
    });
    eligible = healthFactor < mantissa;
    const dataProvider = await rpc.readContract({ ...at, address: provider, functionName: 'getPoolDataProvider' });
    const [, stableDebt, variableDebt] = await rpc.readContract({ ...at, address: dataProvider, functionName: 'getUserReserveData', args: [debt, borrower] });
    const [collateralBalance] = await rpc.readContract({
      ...at, address: dataProvider, functionName: 'getUserReserveData', args: [collateral, borrower],
    });
    const collateralPrice = await rpc.readContract({ ...at, address: oracle, functionName: 'getAssetPrice', args: [collateral] });
    const collateralDecimals = await rpc.readContract({ ...at, address: collateral, functionName: 'decimals' });
    repayAmount = capRepay(actualRepay, aaveCloseFactorLimit({
      healthFactor, reserveDebt: stableDebt + variableDebt, totalDebtBase, debtPrice,
      debtUnit: 10n ** BigInt(debtDecimals),
      collateralBase: collateralBalance * collateralPrice / 10n ** BigInt(collateralDecimals),
    }));
  }
  receipt ??= await rpc.getTransactionReceipt({ hash: event.txHash });
  const path = await bestPath(rpc, collateral, debt, collateralAmount, blockNumber);
  log('build_case', { protocol, source, txHash: event.txHash, eligible }, true);
  return {
    protocol, source, txHash: event.txHash, block: Number(event.block), borrower, debtMarket, collateralMarket,
    actualRepay: actualRepay.toString(), repayAmount: repayAmount.toString(), repayUsd, eligible, path,
    gasPrice: receipt.effectiveGasPrice.toString(),
  };
}

export async function enrich(rpc: Rpc, protocol: Protocol, refresh = false): Promise<void> {
  const file = caseFile(protocol);
  const data = readJson<{ cases: CaseRow[] }>(file, { cases: [] });
  const { cases } = data;
  if (refresh) {
    for (const [index, row] of cases.entries()) {
      if (!isCase(row)) continue;
      const receipt = await rpc.getTransactionReceipt({ hash: row.txHash });
      const emitters = new Set([protocol === 'aave' ? aavePool : row.debtMarket.toLowerCase()]);
      const key = caseKey(row);
      const matches = receipt.logs
        .map(entry => decodeLiquidation(protocol, entry, emitters))
        .filter((event): event is Liquidation => event !== undefined && caseKey(event) === key);
      if (matches.length !== 1) {
        throw new DiscoveryError(`Expected one matching liquidation in ${row.txHash}, found ${matches.length}`);
      }
      const refreshed = await buildCase(rpc, protocol, row.source, matches[0], receipt);
      if (!refreshed) throw new DiscoveryError('Could not refresh liquidation case');
      cases[index] = { ...row, ...refreshed };
    }
    if (cases.some(isCase)) writeJson(file, data);
    return;
  }
  if (cases.every(isCase)) return;
  const emitters = new Set((await marketAddresses(rpc, protocol)).map(address => address.toLowerCase()));
  for (let index = 0; index < cases.length; index++) {
    const row = cases[index];
    if (isCase(row)) continue;
    if (!/^0x[0-9a-f]{64}$/i.test(row.txHash) || !['chain', 'onchain'].includes(row.source)) {
      throw new DiscoveryError('Invalid enrichment row');
    }
    const receipt = await rpc.getTransactionReceipt({ hash: row.txHash });
    const additions: Case[] = [];
    for (const entry of receipt.logs) {
      const event = decodeLiquidation(protocol, entry, emitters);
      if (!event) continue;
      const result = await buildCase(rpc, protocol, row.source, event, receipt);
      if (result) additions.push(result);
    }
    if (additions.length === 0) throw new DiscoveryError('Enrichment transaction yielded no matching liquidation cases');
    const existing = mergeCases([], cases.filter(isCase));
    const newRows = mergeCases(existing, additions).slice(existing.length);
    cases.splice(index, 1, ...newRows);
    writeJson(file, { cases });
    index += newRows.length - 1;
  }
}
