import { claudeActivity } from './claude-activity.js';
import { nativeFailure } from './native-errors.js';
import { readClaudeTranscript } from './claude-context.js';
import { claudeProgress } from './claude-progress.js';
// Pinned official SDK owns Claude Code's agent loop; Go owns scheduling,
// authorization, durable admission and delivery. This IPC is private to a turn.
import { query, type Query, type SDKResultMessage, type SDKUserMessage } from '@anthropic-ai/claude-agent-sdk';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { mkdir, open, rename, lstat } from 'node:fs/promises';
import { dirname, join, isAbsolute } from 'node:path';
import type { HostTool } from './host-tools.js';
import { saveContext, type ContextExportCommand } from './context-export.js';

export const claudeWorkerVersion = 'hb.claude-code.stdio.v1';
export const claudeNativeVersion = '2.1.237';
export const claudeRuntimes = { native: { version: claudeNativeVersion, cli: bundledCLI, query: async () => query }, node: { version: '2.1.112', cli: () => join(dirname(createRequire(import.meta.url).resolve('claude-agent-sdk-node-compat')), 'cli.js'), query: async () => (await import('claude-agent-sdk-node-compat')).query as unknown as typeof query } };
export type ClaudeRuntime = keyof typeof claudeRuntimes;
export function supportsNativeCPU(platform = process.platform, arch = process.arch, flags?: string) {
  if (platform !== 'linux' || arch !== 'x64') return true;
  try { flags ??= readFileSync('/proc/cpuinfo', 'utf8'); } catch { return false; }
  return /\bavx2\b/.test(flags);
}
export interface ClaudeRun {
  activity?: boolean;
  version: typeof claudeWorkerVersion; method: 'run'; task: string; attempt: string;
  fingerprint: string; session: string; run: string; resume: boolean;
  workspace: string; native_home: string; evidence: string; binary?: string;
  runtime?: ClaudeRuntime; text: string; model: string; effort?: 'low' | 'medium' | 'high' | 'max'; tools: HostTool[];
  operation?: 'compact';
}
export interface ClaudeControl { version: typeof claudeWorkerVersion; method: 'control'; id: string; kind: 'cancel' }

export async function exportClaudeContext(c: ContextExportCommand & { runtime: ClaudeRuntime; native_home: string }) {
  if (!isAbsolute(c.native_home) || process.env.CLAUDE_CONFIG_DIR !== c.native_home) throw new Error('CONTEXT_HOME');
  const native = c.runtime === 'node' ? await import('claude-agent-sdk-node-compat') : await import('@anthropic-ai/claude-agent-sdk');
  const info = await native.getSessionInfo(c.session, { dir: c.workspace });
  if (!info || info.cwd !== c.workspace || (info.fileSize ?? 0) > (64 << 20)) throw new Error('CONTEXT_SESSION');
  const records = await readClaudeTranscript(c.native_home, c.session, c.workspace);
  return saveContext(c, 'claude.transcript.observable.v1', records);
}
export interface ClaudeEvidence {
  version: typeof claudeWorkerVersion; task: string; attempt: string; fingerprint: string;
  workspace: string; session: string; run: string;
  outcome: { state: 'succeeded' | 'failed' | 'cancelled'; result: {
    output_source: 'model' | 'system'; output: { text: string }; native_session: string;
    native_run: string; model?: string; usage?: unknown; error_code?: string;
      effort?: string;
  } };
}

// A requested effort (including an environment variable) is not evidence of
// what the native runtime applied after model-support downgrades. Older SDKs
// omit this init field; preserve that uncertainty rather than guessing.
export function reportedClaudeEffort(value: unknown): string | undefined {
  const v = value as { type?: string; subtype?: string; effort?: unknown } | null;
  return v?.type === 'system' && v.subtype === 'init' && typeof v.effort === 'string' && ['low', 'medium', 'high', 'xhigh', 'max'].includes(v.effort) ? v.effort : undefined;
}
function bundledCLI() {
  const require = createRequire(import.meta.url);
  return require.resolve(`@anthropic-ai/claude-agent-sdk-${process.platform}-${process.arch}/claude`);
}
export async function saveClaudeEvidence(path: string, value: ClaudeEvidence) {
  // Persist proof before emitting a terminal IPC frame. Lost stdout is recoverable
  // by a fresh Go manager without starting another native process or API request.
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  const tmp = path + '.tmp';
  const file = await open(tmp, 'w', 0o600);
  try { await file.writeFile(JSON.stringify(value)); await file.sync(); } finally { await file.close(); }
  await rename(tmp, path);
  const dir = await open(dirname(path), 'r');
  try { await dir.sync(); } finally { await dir.close(); }
}
export function claudeOutcome(c: ClaudeRun, result: SDKResultMessage, cancelled: boolean): ClaudeEvidence {
  const success = result.subtype === 'success' && !result.is_error;
  const modelUsage = result.modelUsage ?? {};
  const models = Object.keys(modelUsage);
  const native = Object.values(modelUsage);
  const usage = native.length ? {
    inputTokens: native.reduce((n, v) => n + v.inputTokens + v.cacheReadInputTokens + v.cacheCreationInputTokens, 0),
    cachedInputTokens: native.reduce((n, v) => n + v.cacheReadInputTokens, 0),
    outputTokens: native.reduce((n, v) => n + v.outputTokens, 0),
    models: Object.fromEntries(Object.entries(modelUsage).map(([model, v]) => [model, { inputTokens: v.inputTokens, outputTokens: v.outputTokens, cacheReadInputTokens: v.cacheReadInputTokens, cacheCreationInputTokens: v.cacheCreationInputTokens }])),
  } : undefined;
  // An interrupt acknowledgement is not a terminal proof. Require the native
  // result to identify an aborted turn before attributing it to cancellation.
  const aborted = cancelled && ['aborted_streaming', 'aborted_tools'].includes(result.terminal_reason ?? '');
  const diagnostic = result.subtype === 'success' ? result.result : (result.errors ?? []).join('\n');
  const failure = nativeFailure(diagnostic);
  const contextLimit = !success && failure.code === "provider_context_limit";
  const text = success && result.subtype === 'success' ? result.result : aborted ? '任务已停止。' : contextLimit
    ? (c.operation === 'compact' ? '压缩请求仍超出模型上下文上限；原会话及历史保留，请查询本压缩任务，不要重跑工程任务。' : '上下文超出模型上限。请发送 /compact 压缩当前会话后继续；不要重复提交已执行的工程任务。')
    : c.operation === 'compact' ? '上下文压缩失败；原会话及历史保留，可查询本压缩任务。' : failure.text;
  return { version: claudeWorkerVersion, task: c.task, attempt: c.attempt, fingerprint: c.fingerprint,
    workspace: c.workspace, session: c.session, run: c.run,
    outcome: { state: aborted ? 'cancelled' : success ? 'succeeded' : 'failed', result: {
      output_source: success ? 'model' : 'system', output: { text }, native_session: c.session,
      native_run: c.run, ...(models.length === 1 ? { model: models[0] } : {}), ...(usage ? { usage } : {}),
      ...(!success && !aborted ? { error_code: contextLimit ? 'claude_context_limit' : failure.code !== 'provider_native_error' ? failure.code : result.subtype === 'success' ? 'claude_native_error_response' : 'claude_native_' + result.subtype } : {}),
    } } };
}
export function serveClaudeWorker() {
  process.umask(0o077);
  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  const write = (value: object) => process.stdout.write(JSON.stringify({ version: claudeWorkerVersion, ...value }) + '\n');
  let admitted = false, active: Query | undefined, cancelled = false, finished = false;
  const pending = new Map<string, { resolve(v: unknown): void; reject(e: Error): void }>();
  const controls = new Map<string, Promise<boolean>>();
  const abort = new AbortController();
  const close = () => { abort.abort(); active?.close(); for (const p of pending.values()) p.reject(new Error('HOST_CLOSED')); pending.clear(); };
  input.on('close', close);
  process.once('SIGTERM', close);
  async function run(c: ClaudeRun) {
    if (![c.workspace, c.native_home, c.evidence].every(isAbsolute) || !c.session || !c.run || !c.model) throw new Error('INVALID_RUN');
    const compact = c.operation === 'compact';
    if (c.operation && !compact || compact && (!c.resume || c.text !== '/compact' || c.tools.length)) throw new Error('INVALID_COMPACT');
    await mkdir(c.native_home, { recursive: true, mode: 0o700 });
    const info = await lstat(c.native_home);
    if (!info.isDirectory() || (info.mode & 0o077)) throw new Error('PRIVATE_STATE');
    const server = new McpServer({ name: 'harness-bridge', version: '1.0.0' }, { capabilities: { tools: {} } });
    server.server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: c.tools.map(d => ({ name: d.name, description: d.description, inputSchema: d.parameters as { type: 'object' } })) }));
    server.server.setRequestHandler(CallToolRequestSchema, async (request, extra) => {
      const id = 'mcp-' + String(extra.requestId);
      const onAbort = () => write({ type: 'tool_cancel', id });
      extra.signal.addEventListener('abort', onAbort, { once: true });
      let value: unknown;
      try { value = await new Promise((resolve, reject) => {
        pending.set(id, { resolve, reject });
        write({ type: 'tool_call', id, name: request.params.name, arguments: request.params.arguments ?? {} });
      }); } finally { extra.signal.removeEventListener('abort', onAbort); }
      return { content: [{ type: 'text', text: JSON.stringify(value) }] };
    });
    let lastModel: string | undefined;
    let appliedEffort: string | undefined;
    let compacted = false;
    const progress = claudeProgress();
    let release!: () => void;
    const hold = new Promise<void>(r => { release = r; });
    async function* prompt(): AsyncGenerator<SDKUserMessage> {
      yield { type: 'user', uuid: c.run as SDKUserMessage['uuid'], session_id: c.session, parent_tool_use_id: null, message: { role: 'user', content: c.text } };
      await hold;
    }
    try {
      const runtime = claudeRuntimes[c.runtime ?? 'native'];
      if (!runtime) throw new Error('RUNTIME');
      if ((c.runtime ?? 'native') === 'native' && !supportsNativeCPU()) throw new Error('NATIVE_CPU_UNSUPPORTED');
      const cli = c.binary ?? runtime.cli();
      if (execFileSync(cli.endsWith('.js') ? process.execPath : cli, cli.endsWith('.js') ? [cli, '--version'] : ['--version'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 }).trim() !== runtime.version + ' (Claude Code)') throw new Error('NATIVE_VERSION');
      const queryRuntime = await runtime.query();
      const activity=claudeActivity(c.session);
      active = queryRuntime({ prompt: prompt(), options: {
        includePartialMessages: c.activity === true,
        cwd: c.workspace, pathToClaudeCodeExecutable: cli,
        ...(c.resume ? { resume: c.session } : { sessionId: c.session }),
        model: c.model, ...(c.effort ? { effort: c.effort } : {}),
        permissionMode: 'bypassPermissions', allowDangerouslySkipPermissions: true,
        settingSources: compact ? [] : ['project', 'local'], strictMcpConfig: true,
        settings: { autoCompactEnabled: !compact },
        ...(compact ? { tools: [], thinking: { type: 'disabled' as const } } : {}),
        mcpServers: compact ? {} : { hb: { type: 'sdk', name: 'hb', instance: server } },
        // Project instructions and skills are retained; machine/user credentials,
        // arbitrary MCP configuration and background traffic are not inherited.
        env: { ...process.env, CLAUDE_CONFIG_DIR: c.native_home,
          // Existing overfull sessions also need room for the summary itself.
          // This applies only to the native /compact operation, not user turns.
          ...(compact ? { CLAUDE_CODE_MAX_OUTPUT_TOKENS: '8192', DISABLE_AUTO_COMPACT: '1' } : {}),
        }, stderr: () => {},
        abortController: abort,
      } });
      if (cancelled) await active.interrupt();
      for await (const message of active) {
        if(c.activity === true && activity(message)) write({type:"activity"});
        if (message.type === 'system' && message.subtype === 'api_retry') {
          if (message.session_id !== c.session) throw new Error('SESSION_MISMATCH');
          write({ type: 'diagnostic', code: nativeFailure(message.error).code });
        }
        if (message.type === 'assistant' && message.error && !message.parent_tool_use_id) {
          if (message.session_id !== c.session) throw new Error('SESSION_MISMATCH');
          const diagnostic = message.message.content.flatMap(b => b.type === 'text' ? [b.text] : []).join('\n');
          write({ type: 'diagnostic', code: nativeFailure(diagnostic + ' ' + message.error).code });
        }
        if (message.type === 'system' && message.subtype === 'compact_boundary') compacted = true;
        if (message.type === 'system' && message.subtype === 'init') {
          if (message.session_id !== c.session) throw new Error('SESSION_MISMATCH');
          write({ type: 'running', model: message.model });
          appliedEffort = reportedClaudeEffort(message);
        }
        if (message.type === 'assistant' && !message.parent_tool_use_id) {
          if (message.session_id !== c.session) throw new Error('SESSION_MISMATCH');
          if (message.message.model && !message.message.model.startsWith('<') && message.message.model !== lastModel) {
            lastModel = message.message.model; write({ type: 'model', model: lastModel });
          }
          const text = progress(message);
          if (text) write({ type: 'progress', model: lastModel, text });
        }
        if (message.type !== 'result') continue;
        if (message.session_id !== c.session || ('user_message_uuid' in message && message.user_message_uuid && message.user_message_uuid !== c.run)) throw new Error('RUN_MISMATCH');
        const proof = claudeOutcome(c, message, cancelled);
        if (compact && proof.outcome.state === 'succeeded') {
          if (!compacted) throw new Error('COMPACT_NOT_PROVEN');
          proof.outcome.result.output_source = 'system';
          proof.outcome.result.output.text = '上下文压缩完成；原始历史已保留，可以继续输入。';
        }
        if (lastModel) proof.outcome.result.model = lastModel;
        if (appliedEffort) proof.outcome.result.effort = appliedEffort;
        await saveClaudeEvidence(c.evidence, proof);
        write({ type: 'result', evidence: proof });
        finished = true;
        return;
      }
      throw new Error('NATIVE_UNKNOWN');
    } finally { release(); active?.close(); await server.close(); }
  }
  input.on('line', line => {
    try {
      if (Buffer.byteLength(line) > 524288) throw new Error('FRAME_SIZE');
      const c = JSON.parse(line);
      if (c.version !== claudeWorkerVersion) throw new Error('VERSION');
      if (c.method === 'context' && !admitted) {
        admitted = true;
        void exportClaudeContext(c).then(() => write({ type: 'context' }), () => write({ type: 'error', code: 'CONTEXT_UNAVAILABLE' })).finally(() => { input.close(); process.stdin.destroy(); });
      } else if (c.method === 'run' && !admitted) {
        admitted = true;
        void run(c).catch(() => write({ type: 'error', code: 'NATIVE_STATE_REQUIRES_REVIEW' })).finally(() => { finished = true; input.close(); process.stdin.destroy(); });
      } else if (c.method === 'tool_result' && admitted) {
        const p = pending.get(c.id); if (!p) throw new Error('UNKNOWN_TOOL');
        pending.delete(c.id); if (c.error) p.reject(new Error('HOST_TOOL_UNAVAILABLE')); else p.resolve(c.value);
      } else if (c.method === 'control' && c.kind === 'cancel' && admitted && !finished) {
        let operation = controls.get(c.id);
        if (!operation) { cancelled = true; operation = active ? active.interrupt().then(() => true, () => false) : Promise.resolve(true); controls.set(c.id, operation); }
        void operation.then(ok => write({ type: 'control', id: c.id, ok }));
      } else write({ type: 'control', id: c.id ?? '', ok: false });
    } catch { write({ type: 'error', code: 'INVALID_FRAME' }); close(); }
  });
}
if (process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href) {
  if (process.argv[2] === '--version') {
    const runtime = claudeRuntimes[(process.argv[3] ?? 'native') as ClaudeRuntime];
    if (!runtime) throw new Error('RUNTIME');
    if ((process.argv[3] ?? 'native') === 'native' && !supportsNativeCPU()) throw new Error('NATIVE_CPU_UNSUPPORTED');
    const cli = runtime.cli();
    const v = execFileSync(cli.endsWith('.js') ? process.execPath : cli, cli.endsWith('.js') ? [cli, '--version'] : ['--version'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000 }).trim();
    if (v !== runtime.version + ' (Claude Code)') process.exitCode = 1;
    else console.log(claudeWorkerVersion + ' ' + runtime.version);
  } else serveClaudeWorker();
}
