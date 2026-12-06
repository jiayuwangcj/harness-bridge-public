import { mkdir, open, rename, lstat } from 'node:fs/promises';
import { dirname, isAbsolute } from 'node:path';
import { randomUUID } from 'node:crypto';

export const contextVersion = 'hb.context.v1';
export interface ContextExportCommand {
  method: 'context'; session: string; workspace: string; workspace_id: string;
  evidence: string; fingerprint: string;
}
export interface ContextSnapshot {
  version: typeof contextVersion; workspace: string; path: string; format: string; records: unknown[];
}
export function observableMessage(value: unknown): unknown {
  if (!value || typeof value !== 'object') return value;
  const v = value as Record<string, unknown>;
  if (!Array.isArray(v.content)) return value;
  return { ...v, content: v.content.filter(b => !b || typeof b !== 'object' || !['thinking', 'redacted_thinking', 'reasoning'].includes(String(b.type))) };
}
export async function saveContext(c: ContextExportCommand, format: string, records: unknown[]) {
  if (![c.workspace, c.evidence].every(isAbsolute) || !c.workspace_id || !c.fingerprint) throw new Error('CONTEXT_SCOPE');
  const snapshot: ContextSnapshot = { version: contextVersion, workspace: c.workspace_id, path: c.workspace, format, records };
  const data = JSON.stringify({ version: contextVersion, fingerprint: c.fingerprint, snapshot });
  if (Buffer.byteLength(data) > (32 << 20)) throw new Error('CONTEXT_TOO_LARGE');
  await mkdir(dirname(c.evidence), { recursive: true, mode: 0o700 });
  const info = await lstat(dirname(c.evidence));
  if (!info.isDirectory() || (info.mode & 0o077)) throw new Error('CONTEXT_PRIVATE');
  const tmp = c.evidence + '.' + randomUUID() + '.tmp'; const file = await open(tmp, 'wx', 0o600);
  try { await file.writeFile(data); await file.sync(); } finally { await file.close(); }
  await rename(tmp, c.evidence); const dir = await open(dirname(c.evidence), 'r');
  try { await dir.sync(); } finally { await dir.close(); }
  return snapshot;
}
