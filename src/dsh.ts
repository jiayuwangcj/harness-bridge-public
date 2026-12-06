import { nativeFailure } from './native-errors.js';
import type { Context } from '@deepseek-ai/cordis';
import type { AgentHandle } from '@deepseek-ai/dsh-agent';
import { MessageId, ReasoningEffortId, type UserMessage } from '@deepseek-ai/dsh-llm';
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session';
import type {} from '@deepseek-ai/dsh-session-persistence';
import { BridgeError, type HarnessPort, type Model, type ModelInfo, type RunResult } from './domain.js';
import { observableMessage } from './context-export.js';

const selection = (m: Model) => ({ provider: m.provider, model: m.model, ...(m.reasoningEffort ? { reasoningEffort: ReasoningEffortId(m.reasoningEffort) } : {}) });
const message = (id: string, text: string): UserMessage => ({ id: MessageId(id), role: 'user', content: [{ type: 'text', text }], source: { kind: 'user' } });

export function resultFromEvents(events: readonly SessionEvent[], task: string): RunResult | null {
  let turn: number | undefined;
  let currentTurn: number | undefined;
  for (const e of events) {
    if (e.type === 'turn/start') currentTurn = e.data.turn;
    if (e.type === 'user/message' && e.data.id === task) { turn = currentTurn; break; }
  }
  if (turn === undefined) return null;
  const end = events.find(e => e.type === 'turn/end' && e.data.turn === turn);
  if (!end || end.type !== 'turn/end') return null;
  const messages = events.filter(e => e.type === 'assistant/message' && e.data.turn === turn);
  const text = messages.flatMap(e => e.type === 'assistant/message' ? e.data.message.content.flatMap(b => b.type === 'text' ? [b.text] : []) : []).join('\n');
  let actualModel: Model | undefined;
  let inside = false;
  for (const e of events) {
    if (e.type === 'turn/start') inside = e.data.turn === turn;
    if (inside && e.type === 'request/header') actualModel = e.data.header.config;
  }
  const usage = messages.reduce<{ inputTokens: number; outputTokens: number } | undefined>((sum, e) => {
    if (e.type !== 'assistant/message' || !e.data.usage) return sum;
    return { inputTokens: (sum?.inputTokens ?? 0) + e.data.usage.inputTokens, outputTokens: (sum?.outputTokens ?? 0) + e.data.usage.outputTokens };
  }, undefined);
  const reason = end.data.reason;
  const textSource = text ? 'model' : 'system';
  if (reason.kind === 'completed') return { state: 'completed', text: text || '执行结束，无文本输出。', textSource, usage, actualModel };
  if (reason.kind === 'aborted') return { state: 'cancelled', text: text ? `${text}\nHB 提示：已中止；此前工具副作用可能已经发生。` : '已中止；此前工具副作用可能已经发生。', textSource, usage, actualModel };
  if (reason.kind === 'error') { const failure=nativeFailure(JSON.stringify(reason.error)); return { state: 'failed', text: failure.text, errorCode: failure.code, textSource: 'system', usage, actualModel }; }
  if (reason.kind === 'max-tokens') return { state: 'failed', text: `${text}\nHB 提示：输出达到模型上限，结果不完整。`, textSource, usage, actualModel };
  return { state: 'unknown', text: '原生活动未正常完成，需人工核对副作用；不会自动重跑。', textSource: 'system', usage, actualModel };
}

export class DshNativeAdapter implements HarnessPort {
  private handles = new Map<string, AgentHandle>();
  private opening = new Map<string, Promise<AgentHandle>>();
  private running = new Map<string, { task: string; cancelled: boolean; ready: boolean }>();
  constructor(private ctx: Context) {}
  async models(): Promise<ModelInfo[]> {
    const result: ModelInfo[] = [];
    for (const provider of this.ctx.llm.listProviders()) {
      for (const entry of await this.ctx.llm.listModels(provider.id)) {
        const exact = await this.ctx.llm.resolveModelInfo(provider.id, entry.id);
        result.push({ provider: provider.id, model: entry.id, efforts: exact.reasoning?.efforts.map(e => e.id) ?? [], images: exact.inputModalities?.includes('image') === true });
      }
    }
    return result;
  }
  async validate(model: Model) {
    const found = (await this.models()).find(m => m.provider === model.provider && m.model === model.model);
    if (!found || model.reasoningEffort && !found.efforts.includes(model.reasoningEffort)) throw new BridgeError('MODEL_INVALID', '模型或推理强度不在实际可用目录中，原设置保持不变。');
  }
  async create(id: string, cwd: string, model: Model) {
    const handle = await this.ctx.agents.create({ sessionId: SessionId(id), meta: { cwd }, agentOptions: selection(model) });
    this.handles.set(id, handle);
    await this.ctx.sessionPersistence.flush();
  }
  async sessions() {
    return (await this.ctx.sessionPersistence.list()).flatMap(s => s.header.cwd ? [{ id: s.header.id, cwd: s.header.cwd }] : []);
  }
  private async read(id: string) {
    const h = await this.ctx.sessionPersistence.open(SessionId(id), 'read');
    try { return { header: h.header, events: (await h.read()).events }; }
    finally { await h.close(); }
  }
  async exportContext(id: string, cwd: string) {
    const stored = await this.read(id);
    if (stored.header.cwd !== cwd) throw new Error('CONTEXT_WORKSPACE');
    return stored.events.flatMap<unknown>(event => {
      if (event.type === 'user/message') return [{ ...event, data: observableMessage(event.data) }];
      if (event.type === 'assistant/message') return [{ ...event, data: { ...event.data, message: observableMessage(event.data.message) } }];
      if (event.type === 'agent/inbox/spliced') return [{ ...event, data: { ...event.data, inserted: event.data.inserted?.map(m => observableMessage(m)) } }];
      if (event.type === 'tool/call' || event.type === 'tool/result' || event.type === 'turn/start' || event.type === 'turn/end') return [event];
      return [];
    });
  }
  async checkSession(id: string, cwd: string) {
    const live = this.handles.get(id)?.agent;
    const stored = live ? { header: live.session.header, events: live.session.snapshotEvents() } : await this.read(id);
    if (stored.header.cwd !== cwd) throw new BridgeError('CWD_MISMATCH', '原生会话目录与授权工作区不一致。');
    if (live && live.status !== 'idle') throw new BridgeError('SESSION_BUSY', '原生会话仍在运行。');
    let open = false;
    for (const e of stored.events) {
      if (e.type === 'turn/start') open = true;
      if (e.type === 'turn/end') open = false;
    }
    // Resume can wake a durable inbox. Inspect the native projection before allowing that side effect.
    const pending = { 'next-turn': [] as unknown[], 'next-step': [] as unknown[] };
    for (const e of stored.events) {
      if (e.type === 'agent/inbox/spliced') pending[e.data.target].splice(e.data.start, e.data.removedCount ?? 0, ...e.data.inserted);
    }
    if (open || pending['next-turn'].length || pending['next-step'].length) throw new BridgeError('SESSION_UNRECONCILED', '原生会话存在未完成活动或收件箱，须先人工核对，不自动恢复执行。');
  }
  private async acquire(id: string): Promise<AgentHandle> {
    const handle = this.handles.get(id);
    if (handle) return handle;
    const existing = this.opening.get(id);
    if (existing) return existing;
    const pending = this.ctx.agents.resume({ resumeSessionId: SessionId(id) });
    this.opening.set(id, pending);
    try { const h = await pending; this.handles.set(id, h); return h; }
    finally { this.opening.delete(id); }
  }
  async run(id: string, task: string, text: string, model: Model, onModel?: (model: Model) => void): Promise<RunResult> {
    if (this.running.has(id)) throw new BridgeError('SESSION_BUSY', '同一会话已有活动。');
    const activity = { task, cancelled: false, ready: false };
    let submitted = false;
    this.running.set(id, activity);
    try {
      const s = (await this.sessions()).find(s => s.id === id);
      if (!s) throw new BridgeError('SESSION_MISSING', '原生会话不存在。');
      await this.checkSession(id, s.cwd);
      const h = await this.acquire(id);
      await this.validate(model);
      if (activity.cancelled) return { state: 'cancelled', text: '已在提交模型前取消。', textSource: 'system' };
      const dispose = h.agent.ctx.on('session/event', (session, event) => {
        if (session.id === id && event.type === 'request/header') onModel?.(event.data.header.config);
      });
      try {
        h.agent.model.select(selection(model));
        submitted = true; // an exception during admission may still have durably queued input
        h.agent.followup(message(task, text));
        activity.ready = true;
        await h.agent.whenIdle();
        await this.ctx.sessionPersistence.flush();
        return resultFromEvents(h.agent.session.snapshotEvents(), task) ?? { state: 'unknown', text: '未找到任务结束记录，须人工核对。', textSource: 'system' };
      } finally { dispose(); }
    } catch (error) {
      if (!submitted) return { state: 'failed', text: error instanceof BridgeError ? error.publicMessage : '提交模型前原生准备失败，没有发送本轮输入。', textSource: 'system' };
      throw error;
    } finally { this.running.delete(id); }
  }
  cancel(session: string) {
    const activity = this.running.get(session);
    if (!activity) throw new BridgeError('NO_ACTIVITY', '没有可中止的原生活动。');
    activity.cancelled = true;
    if (activity.ready) this.handles.get(session)!.agent.cancel({ kind: 'user' });
  }
  steer(session: string, task: string, text: string) {
    const activity = this.running.get(session);
    if (!activity?.ready || activity.task !== task || activity.cancelled) throw new BridgeError('NO_ACTIVITY', '活动尚未就绪或已结束，补充方向未提交。');
    this.handles.get(session)!.agent.steer(message(`${task}-steer-${crypto.randomUUID()}`, text));
  }
  async reconcile(session: string, task: string) {
    const live = this.handles.get(session)?.agent;
    return resultFromEvents(live ? live.session.snapshotEvents() : (await this.read(session)).events, task);
  }
  async close() { for (const h of this.handles.values()) await h.dispose(); this.handles.clear(); }
}
