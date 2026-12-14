import { appendFileSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

export const discoveryLog = fileURLToPath(new URL('../../logs/discovery.jsonl', import.meta.url));

export function redact(message: string): string {
  const rpcUrl = process.env.BSC_ARCHIVE_RPC_URL;
  if (rpcUrl) {
    const secrets = new Set([rpcUrl]);
    try {
      const url = new URL(rpcUrl);
      for (const part of [...url.pathname.split('/'), ...url.searchParams.values(), url.username, url.password, url.hash.slice(1)]) {
        if (part) {
          secrets.add(part);
          secrets.add(decodeURIComponent(part));
        }
      }
    } catch {
      // The original value is still covered if the URL or an escape is malformed.
    }
    for (const secret of [...secrets].sort((a, b) => b.length - a.length)) {
      if (secret) message = message.replaceAll(secret, '[redacted]');
    }
  }
  return message
    .replace(/\b(?:https?|wss?):\/\/[^\s"'<>]+/gi, '[redacted]')
    .replace(/\b(api[-_ ]?key|authorization|access[-_ ]?token)\b["']?\s*[:=]\s*["']?(?:bearer\s+)?[^\s"',;}]+/gi, '$1=[redacted]');
}

function sanitize(value: unknown): unknown {
  if (typeof value === 'string') return redact(value);
  if (typeof value === 'bigint') return redact(value.toString());
  if (Array.isArray(value)) return value.map(sanitize);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [redact(key), sanitize(item)]));
  }
  return value;
}

export function log(action: string, input: object, ok: boolean, error?: string): void {
  mkdirSync(dirname(discoveryLog), { recursive: true });
  const entry = { ts: new Date().toISOString(), actor: 'discovery', action, input, ok, error: error ?? null };
  appendFileSync(discoveryLog, JSON.stringify(sanitize(entry)) + '\n', { mode: 0o600 });
}
