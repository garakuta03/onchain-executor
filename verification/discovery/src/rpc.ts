import { createPublicClient, custom, http } from 'viem';
import { bsc } from 'viem/chains';
import { log } from './log.js';

export class DiscoveryError extends Error {}

export function rangeTooLarge(error: unknown): boolean {
  const message = error instanceof Error ? error.message : '';
  return /blocks? range|query returned more than|too many (?:logs|results)|(?:response|result|payload) (?:size|limit|too large)|limit exceeded.*(?:logs|blocks)|(?:logs|blocks).*limit exceeded|\b413\b/i.test(message);
}

export function createRpc(url: string) {
  const transport = http(url, { retryCount: 0 })({ chain: bsc });
  const client = createPublicClient({
    chain: bsc,
    transport: custom({
      async request(request) {
        // Params are locally constructed. RPC results and exception messages can echo credentials.
        const input = { method: request.method, params: request.params };
        try {
          const result = await transport.request(request);
          log('rpc', input, true);
          return result;
        } catch (error) {
          log('rpc', input, false, rangeTooLarge(error) ? 'RPC range too large' : 'RPC request failed');
          throw error;
        }
      },
    }, { retryCount: 3, retryDelay: 500 }),
  });
  return client;
}

export type Rpc = ReturnType<typeof createRpc>;
