// One native DSH process per invocation. JSON lines on stdio are private IPC,
// never a public endpoint. Controls are dispatched while run() is awaiting the model.
import { createInterface } from 'node:readline';
import { lstat, mkdir, readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import * as DeepSeek from '@deepseek-ai/dsh-llm-deepseek-api-key';
import { createNativeHost } from './native-host.js';
import { DshNativeAdapter } from './dsh.js';
import type { HarnessPort, Model, RunResult } from './domain.js';
import { HostTools, type HostTool, type HostToolResult } from './host-tools.js';
import { saveContext, type ContextExportCommand } from './context-export.js';
import { loadDshPlugins, pluginCommand, type PluginCommand } from './dsh-plugins.js';

export const workerVersion = 'hb.dsh.stdio.v1';
export interface RunCommand {
  version: typeof workerVersion; method: 'run'; session: string; task: string;
  workspace: string; sessions_root: string; key_file: string; model: Model;
  text: string; max_tokens: number;
  tools?: HostTool[];
  plugin_profile?: string;
}
export interface ControlCommand {
  version: typeof workerVersion; method: 'control'; id: string;
  kind: 'cancel' | 'steer'; text?: string;
}
export interface ReconcileCommand {
  version: typeof workerVersion; method: 'reconcile'; session: string; task: string;
  workspace: string; sessions_root: string;
}
export async function exportDshContext(c: ContextExportCommand & { sessions_root: string }) {
  if (!isAbsolute(c.sessions_root) || !isAbsolute(c.workspace)) throw new Error('CONTEXT_PATH');
  const info = await lstat(c.sessions_root);
  if (!info.isDirectory() || (info.mode & 0o077)) throw new Error('CONTEXT_PRIVATE');
  const ctx = await createNativeHost(c.sessions_root);
  const native = new DshNativeAdapter(ctx);
  try { return await saveContext(c, 'dsh.events.observable.v1', await native.exportContext(c.session, c.workspace)); }
  finally { await native.close(); await ctx.fiber.dispose(); }
}
// Read-only recovery opens persistence without installing a remote model or host
// tools. In particular it must not validate/create/acquire/run a native agent.
export async function reconcileCommand(c: ReconcileCommand): Promise<RunResult> {
  if (!isAbsolute(c.sessions_root) || !isAbsolute(c.workspace) || !c.session || !c.task) throw new Error('PRIVATE_PATH');
  const info = await lstat(c.sessions_root);
  if (!info.isDirectory() || (info.mode & 0o077) !== 0) throw new Error('PRIVATE_STATE_MODE');
  const ctx = await createNativeHost(c.sessions_root);
  const native = new DshNativeAdapter(ctx);
  try {
    const existing = (await native.sessions()).find(s => s.id === c.session);
    if (!existing || existing.cwd !== c.workspace) throw new Error('WORKSPACE_MISMATCH');
    const result = await native.reconcile(c.session, c.task);
    if (!result || !['completed', 'failed', 'cancelled'].includes(result.state)) throw new Error('NATIVE_STATE_REQUIRES_REVIEW');
    return result;
  } finally { await native.close(); await ctx.fiber.dispose(); }
}
export async function privateKey(path: string): Promise<string> {
  if (!isAbsolute(path)) throw new Error('PRIVATE_KEY_PATH');
  const info = await lstat(path);
  if (!info.isFile() || (info.mode & 0o077) !== 0 || info.size > 16384) throw new Error('PRIVATE_KEY_MODE');
  const key = (await readFile(path, 'utf8')).trim();
  if (!key || /\s/.test(key)) throw new Error('PRIVATE_KEY_INVALID');
  return key;
}

// The injectable factory tests the same worker contract with the installed native
// Agent, loop and persistence, substituting only the remote model transport.
export class NativeWorker {
  private command?: RunCommand;
  private native?: HarnessPort;
  private cancelled = false;
  private started = false;
  constructor(private factory: (c: RunCommand) => Promise<{ native: HarnessPort; close(): Promise<void> }>, private observe?: (model: Model) => void) {}
  control(c: ControlCommand) {
    if (!this.command) throw new Error('NO_ACTIVITY');
    if (c.kind === 'cancel') {
      this.cancelled = true;
      if (this.started) this.native!.cancel(this.command.session);
    } else if (c.kind === 'steer' && this.started && !this.cancelled && c.text?.trim()) {
      this.native!.steer(this.command.session, this.command.task, c.text);
    } else throw new Error('CONTROL_NOT_READY');
  }
  async run(c: RunCommand): Promise<RunResult> {
    if (this.command) throw new Error('ALREADY_STARTED');
    this.command = c;
    let host: Awaited<ReturnType<NativeWorker['factory']>> | undefined;
    try {
      host = await this.factory(c);
      this.native = host.native;
      await this.native.validate(c.model);
      const existing = (await this.native.sessions()).find(s => s.id === c.session);
      if (existing && existing.cwd !== c.workspace) throw new Error('WORKSPACE_MISMATCH');
      if (!existing) await this.native.create(c.session, c.workspace, c.model);
      // A lost response is recovered by reading the native task id, never followup().
      const recovered = await this.native.reconcile(c.session, c.task);
      if (recovered) return recovered;
      await this.native.checkSession(c.session, c.workspace);
      if (this.cancelled) return { state: 'cancelled', text: '已在提交模型前取消。', textSource: 'system' };
      const running = this.native.run(c.session, c.task, c.text, c.model, model => this.observe?.(model));
      this.started = true;
      return await running;
    } finally { this.started = false; await host?.close(); }
  }
}

async function production(c: RunCommand, bridge: HostTools) {
  process.env.DEEPSEEK_API_KEY = await privateKey(c.key_file);
  if (!isAbsolute(c.sessions_root) || !isAbsolute(c.workspace)) throw new Error('PRIVATE_PATH');
  await mkdir(c.sessions_root, { recursive: true, mode: 0o700 });
  const info = await lstat(c.sessions_root);
  if (!info.isDirectory() || (info.mode & 0o077) !== 0) throw new Error('PRIVATE_STATE_MODE');
  const ctx = await createNativeHost(c.sessions_root, { bridge, definitions: c.tools ?? [] }, { nativePlugins: !!c.plugin_profile });
  try {
    if (c.plugin_profile) await loadDshPlugins(ctx, c.plugin_profile);
    await ctx.plugin(DeepSeek, {
      baseURL: 'https://api.deepseek.com/anthropic', apiKeyEnv: 'DEEPSEEK_API_KEY',
      maxTokens: c.max_tokens, modelsTimeoutMs: 10000,
      retryPolicy: { mode: 'normal', maxRetries: 0 },
    });
    const native = new DshNativeAdapter(ctx);
    return { native, async close() { await native.close(); await ctx.fiber.dispose(); } };
  } catch (error) { await ctx.fiber.dispose(); throw error; }
}

export function serveWorker(factory = production) {
  process.umask(0o077);
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const protocolWrite = process.stdout.write.bind(process.stdout);
  // Third-party plugins commonly use console/stdout for diagnostics. Keep them
  // off the private JSON protocol; the host discards native stderr.
  process.stdout.write = process.stderr.write.bind(process.stderr);
  const write = (data: object) => protocolWrite(JSON.stringify({ version: workerVersion, ...data }) + '\n');
  const tools = new HostTools(write);
  const worker = new NativeWorker(c => factory(c, tools), model => write({ type: 'model', model }));
  input.on('close', () => tools.close());
  let admitted = false;
  input.on('line', (line) => {
    try {
      if (Buffer.byteLength(line) > 524288) throw new Error('FRAME_TOO_LARGE');
      const c = JSON.parse(line) as PluginCommand | (ContextExportCommand & { version: typeof workerVersion; sessions_root: string }) | RunCommand | ReconcileCommand | ControlCommand | (HostToolResult & {version: string; method: 'tool_result'});
      if (c.version !== workerVersion) throw new Error('VERSION');
      if (c.method === 'plugins' && !admitted) {
        admitted = true;
        void pluginCommand(c).then(
          data => write({ type: 'plugins', data }), () => write({ type: 'error', code: 'PLUGIN_OPERATION_REQUIRES_REVIEW' }),
        ).finally(() => { input.close(); process.stdin.destroy(); });
      } else if (c.method === 'context' && !admitted) {
        admitted = true;
        void exportDshContext(c as unknown as ContextExportCommand & { sessions_root: string }).then(
          () => write({ type: 'context' }), () => write({ type: 'error', code: 'CONTEXT_UNAVAILABLE' }),
        ).finally(() => { input.close(); process.stdin.destroy(); });
      } else if (c.method === 'run' && !admitted) {
        admitted = true;
        void worker.run(c).then(
          result => write({ type: 'result', result }),
          () => write({ type: 'error', code: 'NATIVE_STATE_REQUIRES_REVIEW' }),
        ).finally(() => { input.close(); process.stdin.destroy(); });
      } else if (c.method === 'reconcile' && !admitted) {
        admitted = true;
        void reconcileCommand(c).then(
          result => write({ type: 'result', result }),
          () => write({ type: 'error', code: 'NATIVE_STATE_REQUIRES_REVIEW' }),
        ).finally(() => { input.close(); process.stdin.destroy(); });
      } else if (c.method === 'tool_result' && admitted) {
        tools.accept(c);
      } else if (c.method === 'control' && admitted) {
        try { worker.control(c); write({ type: 'control', id: c.id, ok: true }); }
        catch { write({ type: 'control', id: c.id, ok: false }); }
      } else throw new Error('METHOD');
    } catch { write({ type: 'error', code: 'INVALID_FRAME' }); input.close(); process.stdin.destroy(); }
  });
}
if (process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href) serveWorker();
