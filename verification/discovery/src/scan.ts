import { aavePool, buildCase, decodeLiquidation, events, marketAddresses } from './enrich.js';
import { log } from './log.js';
import { DiscoveryError, rangeTooLarge } from './rpc.js';
import type { Rpc } from './rpc.js';
import { caseFile, caseKey, isCase, readJson, stateFile, writeJson } from './storage.js';
import type { Case, CaseRow, Protocol } from './types.js';

export { mergeCases } from './storage.js';

type Range = [bigint, bigint];

export function scanRanges(opts: { from: bigint; to: bigint; chunk: bigint; done: Range[] }): Range[] {
  const { from, to, chunk, done } = opts;
  if (chunk <= 0n) throw new RangeError('chunk must be positive');
  const ranges: Range[] = [];
  const completed = [...done].sort((a, b) => a[1] > b[1] ? -1 : a[1] < b[1] ? 1 : 0);
  function addGap(lower: bigint, upper: bigint): void {
    while (upper >= lower) {
      const start = upper - chunk + 1n > lower ? upper - chunk + 1n : lower;
      ranges.push([start, upper]);
      upper = start - 1n;
    }
  }
  let end = to;
  for (const [lower, upper] of completed) {
    if (lower > upper || lower > end || upper < from) continue;
    addGap(upper + 1n, end);
    end = lower - 1n;
  }
  addGap(from, end);
  return ranges;
}

export function assertCanary(logs: unknown[]): void {
  if (logs.length === 0) throw new DiscoveryError('Archive canary returned no Aave Pool logs');
}

type ScanState = { start: string; next: string };
type ScanOptions = { protocol: Protocol; count: number; chunk: bigint; maxBlocks: bigint };

export async function scan(rpc: Rpc, opts: ScanOptions): Promise<{ collected: number; eligible: number }> {
  const { protocol, count, maxBlocks } = opts;
  const head = await rpc.getBlockNumber();
  if (head < 2_000_099n) throw new DiscoveryError('Chain head is too low for the archive canary');
  const canaryBlock = head - 2_000_000n;
  const canaryLogs = await rpc.getLogs({ address: aavePool, fromBlock: canaryBlock - 99n, toBlock: canaryBlock });
  log('archive_canary', { toBlock: canaryBlock, logs: canaryLogs.length }, canaryLogs.length > 0,
    canaryLogs.length === 0 ? 'Archive canary returned no Aave Pool logs' : undefined);
  assertCanary(canaryLogs);

  const file = caseFile(protocol);
  const progressFile = stateFile(protocol);
  const { cases } = readJson<{ cases: CaseRow[] }>(file, { cases: [] });
  const keys = new Set(cases.filter(isCase).map(caseKey));
  const collected = cases.filter((row): row is Case => isCase(row) && row.source === 'chain');
  const initialBlock = (head - 1_000n).toString();
  const progress = readJson<ScanState>(progressFile, { start: initialBlock, next: initialBlock });
  const start = BigInt(progress.start);
  let next = BigInt(progress.next);
  const lower = start - maxBlocks + 1n > 1n ? start - maxBlocks + 1n : 1n;
  let chunk = opts.chunk;
  if (collected.length < count) {
    const addresses = await marketAddresses(rpc, protocol);
    if (addresses.length === 0) throw new DiscoveryError('No liquidation emitters found');
    const emitters = new Set(addresses.map(address => address.toLowerCase()));
    while (next >= lower && collected.length < count) {
      const rangeStart = next - chunk + 1n;
      const fromBlock = rangeStart > lower ? rangeStart : lower;
      const toBlock = next;
      const range = { fromBlock, toBlock };
      let entries;
      try {
        entries = await rpc.getLogs({ address: addresses, event: events[protocol], ...range });
      } catch (error) {
        const size = toBlock - fromBlock + 1n;
        if (!rangeTooLarge(error) || size === 1n) {
          throw new DiscoveryError(`Could not fetch liquidation logs for blocks ${fromBlock}–${toBlock}`);
        }
        chunk = size / 2n;
        log('reduce_chunk', { protocol, ...range, chunk }, true);
        continue;
      }

      entries.sort((a, b) => {
        if (a.blockNumber !== b.blockNumber) return (a.blockNumber ?? 0n) > (b.blockNumber ?? 0n) ? -1 : 1;
        return (b.logIndex ?? -1) - (a.logIndex ?? -1);
      });
      next = fromBlock - 1n;
      for (const entry of entries) {
        const event = decodeLiquidation(protocol, entry, emitters);
        if (!event) continue;
        if (keys.has(caseKey(event))) continue;
        const result = await buildCase(rpc, protocol, 'chain', event, undefined, true);
        if (!result) continue;
        keys.add(caseKey(result));
        cases.push(result);
        collected.push(result);
        if (collected.length >= count) {
          // Revisit this block if a later run requests more cases.
          next = event.block;
          break;
        }
      }
      writeJson(file, { cases });
      writeJson(progressFile, { start: progress.start, next: next.toString() });
      log('scan_chunk', { protocol, ...range, next, collected: collected.length }, true);
    }
  }
  if (collected.length < count) {
    throw new DiscoveryError(`Collected ${collected.length} of ${count} ${protocol} cases within --max-blocks ${maxBlocks} (or reached genesis)`);
  }
  return { collected: collected.length, eligible: collected.filter(row => row.eligible).length };
}
