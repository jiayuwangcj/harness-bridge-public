import { open, readdir, lstat } from 'node:fs/promises';
import { join, isAbsolute } from 'node:path';
import { observableMessage } from './context-export.js';

// The SDK's session metadata is checked by the caller. Read the scoped main
// transcript itself so compaction/edited message-chain projections cannot erase
// earlier observable originals. Branch pointers remain data for the receiver.
export async function readClaudeTranscript(home: string, session: string, workspace: string): Promise<unknown[]> {
  if (!isAbsolute(home) || !isAbsolute(workspace) || !/^[a-f0-9-]{36}$/i.test(session)) throw new Error('CONTEXT_SCOPE');
  const root = join(home, 'projects'); const rootInfo = await lstat(root);
  if (!rootInfo.isDirectory() || rootInfo.isSymbolicLink()) throw new Error('CONTEXT_ROOT');
  const projects = await readdir(root, { withFileTypes: true });
  if (projects.length > 10000) throw new Error('CONTEXT_PROJECTS');
  let transcript = '';
  for (const project of projects) {
    if (!project.isDirectory() || project.isSymbolicLink()) continue;
    const path = join(root, project.name, session + '.jsonl');
    let info; try { info = await lstat(path); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') continue; throw e; }
    if (!info.isFile() || info.isSymbolicLink() || info.size > (64 << 20)) throw new Error('CONTEXT_TRANSCRIPT');
    if (transcript) throw new Error('CONTEXT_AMBIGUOUS'); transcript = path;
  }
  if (!transcript) throw new Error('CONTEXT_MISSING');
  const file = await open(transcript, 'r');
  try {
    const size = (await file.stat()).size; if (!size || size > (64 << 20)) throw new Error('CONTEXT_SIZE');
    const data = Buffer.alloc(size); let offset=0;
    while(offset<size){const {bytesRead}=await file.read(data,offset,size-offset,offset);if(!bytesRead)throw new Error('CONTEXT_CHANGED');offset+=bytesRead;}
    const text = new TextDecoder('utf-8', { fatal: true }).decode(data);
    const records: unknown[] = []; let bytes = 0; let verified = false;
    for (const line of text.split('\n')) {
      if (!line.trim()) continue;
      const row = JSON.parse(line) as Record<string, unknown>;
      if (row.type !== 'user' && row.type !== 'assistant' && !(row.type === 'system' && row.subtype === 'compact_boundary')) continue;
      if (row.sessionId !== session || row.cwd !== undefined && row.cwd !== workspace) throw new Error('CONTEXT_IDENTITY');
      if (row.cwd === workspace) verified = true;
      const record: Record<string, unknown> = {};
      for (const key of ['type', 'subtype', 'uuid', 'parentUuid', 'logicalParentUuid', 'timestamp', 'sessionId', 'isSidechain', 'isCompactSummary', 'compactMetadata', 'parent_tool_use_id']) {
        if (row[key] !== undefined) record[key] = row[key];
      }
      if (row.message !== undefined) record.message = observableMessage(row.message);
      bytes += Buffer.byteLength(JSON.stringify(record)) + 1;
      if (bytes > (32 << 20)) throw new Error('CONTEXT_TOO_LARGE');
      records.push(record);
    }
    if (!verified) throw new Error('CONTEXT_WORKSPACE');
    return records;
  } finally { await file.close(); }
}
