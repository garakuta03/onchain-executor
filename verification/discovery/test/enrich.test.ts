import assert from 'node:assert/strict';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { test } from 'node:test';
import type { TestContext } from 'node:test';
import { ContractFunctionRevertedError, encodeAbiParameters, encodeEventTopics, zeroAddress } from 'viem';
import { aaveCloseFactorLimit, aavePool, events, venusSeizeForQuote } from '../src/enrich.js';

import type { Rpc } from '../src/rpc.js';

const wad = 10n ** 18n;
const usd = 10n ** 8n;
const unit = 10n ** 6n;
const liquidator = '0x0000000000000000000000000000000000000001';

test('Aave uses half the total debt, converts by the debt price, and caps at reserve debt', () => {
  const input = {
    healthFactor: 96n * wad / 100n,
    reserveDebt: 1_500n * unit,
    totalDebtBase: 4_000n * usd,
    debtPrice: 2n * usd,
    debtUnit: unit,
    collateralBase: 2_000n * usd,
  };
  assert.equal(aaveCloseFactorLimit(input), 1_000n * unit);
  assert.equal(aaveCloseFactorLimit({ ...input, totalDebtBase: 7_000n * usd }), input.reserveDebt);
  assert.equal(aaveCloseFactorLimit({ ...input, totalDebtBase: 4_000n * usd + 399n }), 1_000n * unit + 1n);
});

test('Aave uses full reserve debt at HF 0.95 or below either USD threshold', () => {
  const input = {
    healthFactor: 95n * wad / 100n + 1n,
    reserveDebt: 2_000n * unit,
    totalDebtBase: 2_000n * usd,
    debtPrice: usd,
    debtUnit: unit,
    collateralBase: 2_000n * usd,
  };
  assert.equal(aaveCloseFactorLimit(input), 1_000n * unit);
  assert.equal(aaveCloseFactorLimit({ ...input, healthFactor: input.healthFactor - 1n }), input.reserveDebt);
  assert.equal(aaveCloseFactorLimit({ ...input, collateralBase: input.collateralBase - 1n }), input.reserveDebt);
  assert.equal(aaveCloseFactorLimit({ ...input, reserveDebt: input.reserveDebt - 1n }), input.reserveDebt - 1n);
});

test('Venus deducts treasury share of the bonus, then scales to the capped repay', () => {
  const incentive = 11n * wad / 10n;
  const treasuryPercent = 3n * wad / 10n;
  assert.equal(venusSeizeForQuote(1100n, 100n, 100n, liquidator, incentive, treasuryPercent), 1070n);
  assert.equal(venusSeizeForQuote(1100n, 50n, 100n, liquidator, incentive, treasuryPercent), 535n);
  assert.equal(venusSeizeForQuote(1100n, 50n, 100n, zeroAddress, 0n, 0n), 550n);
  assert.equal(venusSeizeForQuote(0n, 0n, 0n, zeroAddress, 0n, 0n), 0n);
});

async function isolatedEnrichment(t: TestContext) {
  const root = mkdtempSync(fileURLToPath(new URL('../.enrich-test-', import.meta.url)));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const discovery = join(root, 'discovery');
  cpSync(new URL('../src', import.meta.url), join(discovery, 'src'), { recursive: true });
  symlinkSync(new URL('../node_modules', import.meta.url), join(discovery, 'node_modules'));
  const module = await import(pathToFileURL(join(discovery, 'src/enrich.ts')).href) as typeof import('../src/enrich.js');
  return { root, ...module };
}

test('refresh matches each row to its receipt event and quotes net Venus collateral at B-1', async t => {
  const { root, enrich } = await isolatedEnrichment(t);
  const borrower = '0x00000000000000000000000000000000000000aa';
  const otherBorrower = '0x00000000000000000000000000000000000000bb';
  const debt = '0x0000000000000000000000000000000000000002';
  const collateral = '0x0000000000000000000000000000000000000003';
  const txHash = `0x${'a'.repeat(64)}`;
  const makeLog = (user: typeof borrower | typeof otherBorrower, seized: bigint) => ({
    address: debt, blockNumber: 10n, transactionHash: txHash, removed: false,
    topics: encodeEventTopics({ abi: [events.venus] }),
    data: encodeAbiParameters(events.venus.inputs, [liquidator, user, 100n, collateral, seized]),
  });
  const complete = {
    txHash, block: 10, protocol: 'venus', source: 'chain', borrower: borrower.toUpperCase().replace('0X', '0x'),
    debtMarket: debt, collateralMarket: collateral, repayAmount: '100',
  };
  const stub = { txHash, source: 'onchain' };
  const file = join(root, 'cases', 'venus.json');
  mkdirSync(join(root, 'cases'));
  writeFileSync(file, JSON.stringify({ cases: [{ ...complete, borrower: otherBorrower }, stub, complete] }));
  const quoted = new Set<bigint>();
  const rpc = {
    async getTransactionReceipt() {
      return { effectiveGasPrice: 2n, logs: [makeLog(borrower, 1100n), makeLog(otherBorrower, 2200n)] };
    },
    async readContract({ address, functionName, blockNumber, args }: {
      address: string; functionName: string; blockNumber: bigint; args?: readonly unknown[];
    }) {
      assert.equal(blockNumber, 9n);
      switch (functionName) {
        case 'oracle': return liquidator;
        case 'getUnderlyingPrice': return wad;
        case 'getAccountLiquidity': return [0n, 0n, 1n];
        case 'borrowBalanceStored': return 100n;
        case 'closeFactorMantissa': return wad / 2n;
        case 'underlying': return address;
        case 'exchangeRateStored': return wad;
        case 'liquidatorContract': return liquidator;
        case 'liquidationIncentiveMantissa':
          throw new ContractFunctionRevertedError({ abi: [], functionName });
        case 'getEffectiveLiquidationIncentive':
          assert.ok([borrower, otherBorrower].some(user => user === String(args?.[0]).toLowerCase()));
          assert.equal(args?.[1], collateral);
          return 11n * wad / 10n;
        case 'treasuryPercentMantissa':
          assert.equal(address, liquidator);
          return 3n * wad / 10n;
        default: assert.fail(functionName);
      }
    },
    async simulateContract({ args, blockNumber }: { args: [string, bigint]; blockNumber: bigint }) {
      assert.equal(blockNumber, 9n);
      quoted.add(args[1]);
      return { result: [1n] };
    },
  } as unknown as Rpc;

  await enrich(rpc, 'venus', true);

  const { cases } = JSON.parse(readFileSync(file, 'utf8'));
  assert.deepEqual(cases.map((row: { borrower?: string }) => row.borrower?.toLowerCase()), [otherBorrower, undefined, borrower]);
  assert.deepEqual(cases.map((row: { repayAmount?: string }) => row.repayAmount), ['50', undefined, '50']);
  assert.deepEqual(cases[1], stub);
  assert.deepEqual([...quoted], [1070n, 535n]);
});

test('Aave build uses reserve balances and total account debt read at B-1', async t => {
  const { buildCase } = await isolatedEnrichment(t);
  const debt = '0x0000000000000000000000000000000000000002';
  const collateral = '0x0000000000000000000000000000000000000003';
  const rpc = {
    async readContract({ address, functionName, blockNumber, args }: {
      address: string; functionName: string; blockNumber: bigint; args?: readonly unknown[];
    }) {
      assert.equal(blockNumber, 9n);
      switch (functionName) {
        case 'ADDRESSES_PROVIDER':
        case 'getUserAccountData':
          assert.equal(address, aavePool);
          if (functionName === 'getUserAccountData') return [10_000n * usd, 4_000n * usd, 0n, 0n, 0n, 96n * wad / 100n];
          return liquidator;
        case 'getPriceOracle':
        case 'getPoolDataProvider': return liquidator;
        case 'getAssetPrice': return args?.[0] === debt ? 2n * usd : 10n * usd;
        case 'decimals': return address === debt ? 6 : 18;
        case 'getUserReserveData':
          assert.equal(args?.[1], liquidator);
          if (args?.[0] === debt) return [0n, 100n * unit, 1_400n * unit];
          assert.equal(args?.[0], collateral);
          return [200n * wad, 0n, 0n];
        default: assert.fail(functionName);
      }
    },
    async getTransactionReceipt() { return { effectiveGasPrice: 2n }; },
    async simulateContract() { return { result: [1n] }; },
  } as unknown as Rpc;
  const result = await buildCase(rpc, 'aave', 'chain', {
    block: 10n, txHash: `0x${'b'.repeat(64)}`, borrower: liquidator, debtMarket: debt,
    collateralMarket: collateral, actualRepay: 1_400n * unit, collateralReceived: 280n * wad,
  });

  assert.equal(result?.repayAmount, (1_000n * unit).toString());
  assert.equal(result?.repayUsd, 2_800);
  assert.equal(result?.eligible, true);
});
