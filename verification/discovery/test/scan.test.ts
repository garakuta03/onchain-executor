import assert from 'node:assert/strict';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { encodeAbiParameters, encodeEventTopics } from 'viem';
import type { Log } from 'viem';
import { candidatePaths, capRepay, decodeLiquidation, events } from '../src/enrich.js';
import { assertCanary, mergeCases, scanRanges } from '../src/scan.js';
import type { Case } from '../src/types.js';

const borrower = '0x0000000000000000000000000000000000000001';
const debt = '0x0000000000000000000000000000000000000002';
const collateral = '0x0000000000000000000000000000000000000003';
const txHash = `0x${'a'.repeat(64)}` as const;
const c: Case = {
  protocol: 'venus', source: 'chain', txHash, block: 10, borrower,
  debtMarket: debt, collateralMarket: collateral, actualRepay: '100', repayAmount: '50',
  repayUsd: 500, eligible: true, path: '0x', gasPrice: '3000000000',
};

test('scanRanges は取得済みを除き新しい順に返す', () => {
  assert.deepEqual(scanRanges({ from: 0n, to: 29n, chunk: 10n, done: [[10n, 19n]] }), [[20n, 29n], [0n, 9n]]);
});

test('scanRanges subtracts partial and overlapping ranges', () => {
  assert.deepEqual(scanRanges({ from: 0n, to: 29n, chunk: 4n, done: [[5n, 11n], [10n, 22n], [28n, 40n]] }),
    [[24n, 27n], [23n, 23n], [1n, 4n], [0n, 0n]]);
});

test('assertCanary は空の結果で止める', () => {
  assert.throws(() => assertCanary([]), /canary/);
  assert.doesNotThrow(() => assertCanary([{}]));
});

test('mergeCases は再開時の重複を足さない', () => {
  assert.equal(mergeCases([c], [c]).length, 1);
  const otherBorrower = { ...c, borrower: collateral };
  assert.deepEqual(mergeCases([c], [{ ...c, txHash: txHash.toUpperCase().replace('0X', '0x') as Case['txHash'] }, otherBorrower]),
    [c, otherBorrower]);
});

test('log は RPC の URL を書かない', async () => {
  const root = mkdtempSync(join(tmpdir(), 'discovery-log-'));
  const directory = join(root, 'discovery', 'src');
  const original = process.env.BSC_ARCHIVE_RPC_URL;
  const key = 'private-route-key';
  const queryKey = 'private-query-key';
  const url = `https://private.example/v1/${key}?apikey=${queryKey}`;
  try {
    mkdirSync(directory, { recursive: true });
    const copy = join(directory, 'log.ts');
    copyFileSync(new URL('../src/log.ts', import.meta.url), copy);
    process.env.BSC_ARCHIVE_RPC_URL = url;
    const { log, discoveryLog } = await import(pathToFileURL(copy).href) as typeof import('../src/log.js');
    log('rpc', { url, nested: [key, { queryKey }] }, false,
      `Request failed at ${url}. API key: other-secret`);
    const line = readFileSync(discoveryLog, 'utf8').trim();
    for (const secret of [url, key, queryKey, 'other-secret', 'private.example']) {
      assert.equal(line.includes(secret), false);
    }
    assert.deepEqual(Object.keys(JSON.parse(line)), ['ts', 'actor', 'action', 'input', 'ok', 'error']);
  } finally {
    if (original === undefined) delete process.env.BSC_ARCHIVE_RPC_URL;
    else process.env.BSC_ARCHIVE_RPC_URL = original;
    rmSync(root, { recursive: true, force: true });
  }
});

test('Venus accepts only market emitters and treats all liquidation arguments as unindexed', () => {
  const entry: Log = {
    address: debt, transactionHash: txHash, blockNumber: 10n, logIndex: 0, transactionIndex: 0,
    blockHash: txHash, removed: false,
    topics: [encodeEventTopics({ abi: [events.venus] })[0]],
    data: encodeAbiParameters(events.venus.inputs, [borrower, borrower, 100n, collateral, 2n]),
  };
  assert.equal(decodeLiquidation('venus', entry, new Set([collateral])), undefined);
  assert.deepEqual(decodeLiquidation('venus', entry, new Set([debt])), {
    txHash, block: 10n, borrower, debtMarket: debt, collateralMarket: collateral,
    actualRepay: 100n, collateralReceived: 2n,
  });
});

test('repay caps and direct and two-hop paths', () => {
  assert.equal(capRepay(100n, 50n), 50n);
  assert.equal(capRepay(10n, 50n), 10n);
  assert.deepEqual([...candidatePaths(debt, debt)], []);
  const routes = [...candidatePaths(collateral, debt)];
  assert.equal(routes.length, 36);
  assert.equal(new Set(routes).size, 36);
  assert.equal(routes[0], `${collateral}000064${debt.slice(2)}`);
});

test('Aave decodes indexed assets and borrower and uses the actual collateral amount', () => {
  const emitter = '0x6807dc923806fe8fd134338eabca509979a7e0cb';
  const [signature] = encodeEventTopics({ abi: [events.aave] });
  const entry: Log = {
    address: emitter, transactionHash: txHash, blockNumber: 10n, logIndex: 0, transactionIndex: 0,
    blockHash: txHash, removed: false,
    topics: [signature, ...([collateral, debt, borrower] as const).map(address => encodeAbiParameters([{ type: 'address' }], [address]))],
    data: encodeAbiParameters(
      [{ type: 'uint256' }, { type: 'uint256' }, { type: 'address' }, { type: 'bool' }],
      [100n, 123n, borrower, false],
    ),
  };
  assert.deepEqual(decodeLiquidation('aave', entry, new Set([emitter])), {
    txHash, block: 10n, borrower, debtMarket: debt, collateralMarket: collateral,
    actualRepay: 100n, collateralReceived: 123n,
  });
});
