import { fileURLToPath } from 'node:url';
import { enrich } from './enrich.js';
import { log, redact } from './log.js';
import { createRpc, DiscoveryError } from './rpc.js';
import { scan } from './scan.js';

const usage = 'Usage: discover scan --protocol venus|aave --count N [--chunk N] [--max-blocks N] or discover enrich --protocol venus|aave [--refresh]';

function options(args: string[]) {
  const [command, ...rest] = args;
  if (command !== 'scan' && command !== 'enrich') throw new DiscoveryError(usage);
  const allowed = new Set(command === 'scan' ? ['--protocol', '--count', '--chunk', '--max-blocks'] : ['--protocol']);
  const values = new Map<string, string>();
  let refresh = false;
  for (let i = 0; i < rest.length;) {
    const [flag, value] = [rest[i], rest[i + 1]];
    if (command === 'enrich' && flag === '--refresh' && !refresh) {
      refresh = true;
      i++;
      continue;
    }
    if (!allowed.has(flag) || values.has(flag) || !value) throw new DiscoveryError(usage);
    values.set(flag, value);
    i += 2;
  }
  const protocol = values.get('--protocol');
  if (protocol !== 'venus' && protocol !== 'aave') throw new DiscoveryError(usage);
  function positive(flag: string, fallback: string): bigint {
    const value = values.get(flag) ?? fallback;
    if (!/^[1-9][0-9]*$/.test(value)) throw new DiscoveryError(`${flag} must be a positive integer`);
    return BigInt(value);
  }
  const count = Number(positive('--count', '30'));
  if (!Number.isSafeInteger(count)) throw new DiscoveryError('--count exceeds the safe integer limit');
  return { command, protocol, refresh, count, chunk: positive('--chunk', '10000'), maxBlocks: positive('--max-blocks', '40000000') } as const;
}

async function main(): Promise<void> {
  const opts = options(process.argv.slice(2));
  try {
    process.loadEnvFile(fileURLToPath(new URL('../../../.env', import.meta.url)));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw new DiscoveryError('Could not load repository environment');
  }
  const url = process.env.BSC_ARCHIVE_RPC_URL;
  if (!url) throw new DiscoveryError('BSC_ARCHIVE_RPC_URL is required');
  try {
    if (!['https:', 'http:'].includes(new URL(url).protocol)) throw new Error();
  } catch {
    throw new DiscoveryError('BSC_ARCHIVE_RPC_URL must be an HTTP or HTTPS URL');
  }
  log('start', opts, true);
  const rpc = createRpc(url);
  if (opts.command === 'scan') {
    const result = await scan(rpc, opts);
    log('finish_scan', { protocol: opts.protocol, ...result }, true);
    console.log(redact(`Collected ${result.collected} ${opts.protocol} cases (${result.eligible} eligible)`));
  } else {
    await enrich(rpc, opts.protocol, opts.refresh);
    log('finish_enrich', { protocol: opts.protocol }, true);
  }
}

main().catch((error: unknown) => {
  const message = redact(error instanceof DiscoveryError ? error.message : 'Discovery failed during an RPC or filesystem operation');
  try {
    log('failure', {}, false, message);
  } catch {
    // Logging may be the operation that failed.
  }
  console.error(message);
  process.exitCode = 1;
});
