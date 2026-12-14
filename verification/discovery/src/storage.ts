import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { log } from './log.js';
import type { Case, CaseRow, Protocol } from './types.js';

export function caseFile(protocol: Protocol): string {
  return fileURLToPath(new URL(`../../cases/${protocol}.json`, import.meta.url));
}

export function stateFile(protocol: Protocol): string {
  return fileURLToPath(new URL(`../state/${protocol}.json`, import.meta.url));
}

export function readJson<T>(file: string, fallback: T): T {
  try {
    const result = JSON.parse(readFileSync(file, 'utf8')) as T;
    log('read_file', { file }, true);
    return result;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      log('read_file', { file, missing: true }, true);
      return fallback;
    }
    log('read_file', { file }, false, 'Could not read JSON file');
    throw new Error('Could not read discovery JSON file');
  }
}

export function writeJson(file: string, data: object): void {
  try {
    mkdirSync(dirname(file), { recursive: true });
    const temporary = `${file}.${process.pid}.tmp`;
    writeFileSync(temporary, JSON.stringify(data, null, 2) + '\n');
    renameSync(temporary, file);
  } catch {
    log('write_file', { file }, false, 'Could not persist JSON file');
    throw new Error('Could not persist discovery JSON file');
  }
  log('write_file', { file }, true);
}

export function isCase(row: CaseRow): row is Case {
  return 'block' in row;
}

export function caseKey(row: Pick<Case, 'txHash' | 'borrower' | 'debtMarket' | 'collateralMarket'>): string {
  return [row.txHash, row.borrower, row.debtMarket, row.collateralMarket].join(':').toLowerCase();
}

export function mergeCases(existing: Case[], incoming: Case[]): Case[] {
  const cases = new Map<string, Case>();
  for (const row of [...existing, ...incoming]) {
    const key = caseKey(row);
    if (!cases.has(key)) cases.set(key, row);
  }
  return [...cases.values()];
}
