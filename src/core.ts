import { randomUUID } from 'node:crypto';
import { BridgeError, userKey, windowKey, type HarnessPort, type Inbound, type Model, type Session, type Task, type Transport } from './domain.js';
import { Policy, type Config } from './config.js';
import { Store } from './store.js';

const activeStates = new Set(['running', 'cancel_requested', 'queued', 'paused', 'unknown']);
const modelText = (m?: Model) => m ? `${m.provider}/${m.model}${m.reasoningEffort ? ` (${m.reasoningEffort})` : ''}` : '尚未请求模型';
export const HELP = `可用命令：
/topic <工作区代号> 启用当前已授权窗口
/workspaces 授权工作区
/sessions [页码] 本桥接器拥有的 DSH 历史会话
/bind <会话ID> 同目录、空闲、授权校验后绑定
/reset 解除当前窗口会话映射（保留原生会话）
/models 实际模型目录与推理强度
/model [provider model [effort]] 查看或保存下一轮设置
/status 窗口、队列、实际及待生效模型
/usage 最近任务实际 token 用量（余额/限额未接入）
/ps 本人当前窗口任务
/stop 中止本人当前窗口活动或最早排队请求
/cancel [任务ID] 取消本人排队/暂停请求
/steer <文本> 向本人当前活动补充方向
/resume [任务ID] 恢复确认从未提交的暂停任务
/reconcile <任务ID> 只核对原生记录，不重跑
/side 创建独立话题后由主机授权并用 /topic 绑定
/compact 当前未接入，不会报告压缩成功
/help 此帮助
普通消息按会话 FIFO 排队。图片、附件、历史消息读取、问题卡片当前未接入，发送后不会悄悄省略资源。`;

export class BridgeCore {
  readonly policy: Policy;
  private workers = new Map<string, Promise<void>>();
  private ingress = new Set<Promise<void>>();
  private windowChanges = new Map<string, Promise<void>>();
  private sessionChanges = new Set<string>();
  private delivering?: Promise<void>;
  private accepting = false;
  constructor(readonly store: Store, private harness: HarnessPort, private transport: Transport, config: Config) {
    this.policy = new Policy(config);
  }
  async start() {
    // Native state is read before any session can resume; uncertain effects never become new prompts.
    for (const t of this.store.tasks()) {
      if (t.state === 'running' || t.state === 'cancel_requested') {
        let result = null;
        try { result = await this.harness.reconcile(t.session, t.id); } catch { /* fail closed */ }
        this.store.finish(t, result ?? { state: 'unknown', text: '重启后无法确认真实执行状态；已阻止该会话继续运行，请核对。' });
      } else if (t.state === 'queued') {
        this.store.saveTask({ ...t, state: 'paused' });
      }
    }
    this.accepting = true;
  }
  // The SDK callback awaits this small, durable intake only, never the model or an outgoing API call.
  accept(e: Inbound): boolean {
    if (!this.accepting) throw new BridgeError('DRAINING', '实例正在排空，未入队。');
    this.policy.authorize(e.window, e.user);
    if (!this.store.receive(e)) return false;
    const work = this.handle(e).catch(error => {
      this.store.transaction(() => {
        this.store.reply(e, error instanceof BridgeError ? error.publicMessage : '处理失败，未确认入队。请用 /status 核对；不会自动重跑。');
        this.store.handled(e);
      });
    });
    this.ingress.add(work);
    void work.then(() => this.ingress.delete(work), () => this.ingress.delete(work));
    return true;
  }
  private respond(e: Inbound, text: string) {
    this.store.transaction(() => { this.store.reply(e, text); this.store.handled(e); });
  }
  private authorizedSession(e: Inbound): Session {
    this.policy.authorize(e.window, e.user);
    const b = this.store.binding(e.window);
    const s = b?.session ? this.store.session(b.session) : undefined;
    if (!s || !s.users.includes(userKey(e.window, e.user))) throw new BridgeError('NOT_BOUND', '当前窗口未启用或未获会话授权，未入队。请由主机配置授权后使用 /topic <工作区代号>，再重发任务。');
    return s;
  }
  private requireIdle(id: string) {
    if (this.workers.has(id) || this.sessionChanges.has(id) || this.store.tasks().some(t => t.session === id && activeStates.has(t.state))) throw new BridgeError('SESSION_BUSY', '会话仍有活动、排队或待核对任务，不能更改绑定。');
  }
  private async changeWindow(e: Inbound, action: () => Promise<void>) {
    const key = windowKey(e.window);
    if (this.windowChanges.has(key)) throw new BridgeError('BINDING_BUSY', '窗口绑定正在变更，请完成后重试。未入队。');
    const work = Promise.resolve().then(action);
    this.windowChanges.set(key, work);
    try { await work; } finally { this.windowChanges.delete(key); }
  }
  private async handle(e: Inbound) {
    if (e.unsupported) { this.respond(e, `当前未接入 ${e.unsupported}，未入队。请发送完整的文本任务。`); return; }
    const [raw, ...args] = e.text.trim().split(/\s+/);
    const command = raw?.startsWith('/') ? raw.slice(1).toLowerCase() : null;
    if (command === 'help') { this.respond(e, HELP); return; }
    if (command === 'workspaces') {
      const permitted = this.policy.config.windows.filter(g => g.window.app === e.window.app && g.window.tenant === e.window.tenant && g.users.includes(e.user)).map(g => g.workspace);
      this.respond(e, [...new Set(permitted)].join('\n') || '没有授权工作区。'); return;
    }
    if (command === 'models') {
      this.respond(e, (await this.harness.models()).map(m => `${modelText(m)} · 推理：${m.efforts.join(', ') || '服务商默认'} · 图片：${m.images ? '模型支持（桥接未接入）' : '未声明支持'}`).join('\n') || '实际模型目录为空，未就绪。'); return;
    }
    if (command === 'compact') { this.respond(e, 'compact 尚未接入；没有执行压缩。'); return; }
    if (command === 'side') { this.respond(e, '请创建独立话题，由主机授权该窗口后使用 /topic <工作区代号>。话题不构成独立成员权限边界。'); return; }
    if (command === 'sessions') {
      const page = args[0] ? Number(args[0]) : 1;
      if (!Number.isSafeInteger(page) || page < 1) throw new BridgeError('PAGE_INVALID', '页码须为正整数。');
      const grant = this.policy.authorize(e.window, e.user);
      const native = await this.harness.sessions();
      const ids = this.store.sessions().filter(s => s.cwd === this.policy.config.workspaces[grant.workspace] && s.users.includes(userKey(e.window, e.user)) && native.some(n => n.id === s.id && n.cwd === s.cwd));
      this.respond(e, `本桥接器已授权的 DSH 历史会话（第 ${page} 页）：\n${ids.slice((page - 1) * 10, page * 10).map(s => s.id).join('\n') || '无'}\n不列出未经授予访问权的原生会话。`); return;
    }
    if (command === 'bind' || command === 'reset') {
      await this.changeWindow(e, async () => {
        const grant = this.policy.authorize(e.window, e.user);
        const binding = this.store.binding(e.window);
        const current = binding?.session ? this.authorizedSession(e) : undefined;
        if (current) this.requireIdle(current.id);
        const target = command === 'bind' ? this.store.session(args[0] ?? '') : undefined;
        if (command === 'bind' && (!target || target.cwd !== this.policy.config.workspaces[grant.workspace] || !target.users.includes(userKey(e.window, e.user)))) throw new BridgeError('SESSION_DENIED', '目标会话未授权或目录不同，原绑定保持不变。');
        if (target && target.id !== current?.id) this.requireIdle(target.id);
        const ids = [...new Set([...(current ? [current.id] : []), ...(target ? [target.id] : [])])];
        ids.forEach(id => this.sessionChanges.add(id));
        try {
          if (target) await this.harness.checkSession(target.id, target.cwd);
          this.policy.authorize(e.window, e.user);
          this.store.transaction(() => { this.store.bind({ window: e.window, workspace: grant.workspace, session: target?.id ?? null }); this.store.reply(e, target ? '绑定已持久化并生效，保留目标会话模型设置。' : '已解除当前窗口映射，工作区和原生会话保留。'); this.store.handled(e); });
        } finally { ids.forEach(id => this.sessionChanges.delete(id)); }
      }); return;
    }
    if (command === 'topic') {
      await this.changeWindow(e, async () => {
        const grant = this.policy.authorize(e.window, e.user);
        if (args.length !== 1 || args[0] !== grant.workspace) throw new BridgeError('WORKSPACE_DENIED', '只能使用主机为当前窗口授权的工作区代号。');
        const old = this.store.binding(e.window);
        if (old?.session) { this.authorizedSession(e); this.respond(e, '当前窗口已绑定；用 /status 查看或 /reset 解除映射。'); return; }
        const id = randomUUID();
        const cwd = this.policy.config.workspaces[grant.workspace]!;
        const model = this.policy.config.defaultModel;
        await this.harness.validate(model);
        const beforeCreate = this.policy.authorize(e.window, e.user);
        if (beforeCreate.workspace !== grant.workspace || this.policy.config.workspaces[grant.workspace] !== cwd) throw new BridgeError('CONFIG_CHANGED', '工作区配置已变化，未绑定，请重试。');
        await this.harness.create(id, cwd, model);
        const afterCreate = this.policy.authorize(e.window, e.user);
        if (afterCreate.workspace !== grant.workspace || this.policy.config.workspaces[grant.workspace] !== cwd) throw new BridgeError('CONFIG_CHANGED', '工作区配置已变化，未绑定，请重试。');
        this.store.transaction(() => {
          this.store.saveSession({ id, workspace: grant.workspace, cwd, users: afterCreate.users.map(u => userKey(e.window, u)), model });
          this.store.bind({ window: e.window, workspace: grant.workspace, session: id });
          this.store.reply(e, '窗口绑定已持久化并生效；请发送任务。');
          this.store.handled(e);
        });
      }); return;
    }
    if (this.windowChanges.has(windowKey(e.window))) throw new BridgeError('BINDING_BUSY', '窗口绑定正在变更，未入队，请稍后重发。');
    const session = this.authorizedSession(e);
    const ownTasks = () => this.store.tasks().filter(t => t.session === session.id && windowKey(t.window) === windowKey(e.window) && t.owner === e.user);
    if (command === 'status') {
      const tasks = this.store.tasks().filter(t => t.session === session.id);
      const running = tasks.find(t => t.state === 'running' || t.state === 'cancel_requested');
      const last = [...tasks].reverse().find(t => t.actualModel);
      const failedDelivery = this.store.deliveries().filter(d => d.task && ownTasks().some(t => t.id === d.task) && d.state === 'pending').length;
      this.respond(e, `工作区：${session.workspace}\nDSH 会话：${session.id}\n实际模型：${modelText(running?.actualModel ?? last?.actualModel)}\n下一轮设置：${modelText(session.model)}\n活动：${running ? (running.owner === e.user && windowKey(running.window) === windowKey(e.window) ? running.id : '共享会话有活动') : '空闲'}\n排队：${tasks.filter(t => t.state === 'queued').length}\n待核对：${tasks.filter(t => t.state === 'unknown').length}\n本人待投递结果：${failedDelivery}\n权限：主机窗口白名单及会话 ACL\n原生工具/连接状态请查主机健康记录。`); return;
    }
    if (command === 'model') {
      if (!args.length) { this.respond(e, `下一轮设置：${modelText(session.model)}`); return; }
      if (args.length < 2 || args.length > 3) throw new BridgeError('MODEL_ARGS', '用法：/model provider model [effort]');
      const model: Model = { provider: args[0]!, model: args[1]!, ...(args[2] ? { reasoningEffort: args[2] } : {}) };
      await this.harness.validate(model);
      const current = this.authorizedSession(e);
      if (current.id !== session.id) throw new BridgeError('BINDING_CHANGED', '绑定已变化，请重试。');
      this.store.transaction(() => { this.store.saveSession({ ...current, model }); this.store.reply(e, `已保存下一轮设置：${modelText(model)}。当前活动保持原模型。`); this.store.handled(e); }); return;
    }
    if (command === 'ps') {
      this.respond(e, ownTasks().filter(t => activeStates.has(t.state)).map(t => `${t.id} ${t.state}`).join('\n') || '本人当前窗口没有待处理任务。'); return;
    }
    if (command === 'usage') {
      const last = [...ownTasks()].reverse().find(t => t.result);
      this.respond(e, last?.result?.usage ? `来源：DSH ${modelText(last.actualModel)}\n任务：${last.id}\n输入 tokens：${last.result.usage.inputTokens}\n输出 tokens：${last.result.usage.outputTokens}\n对应账户余额/限额未接入。` : '暂无原生用量记录；对应账户余额/限额未接入。'); return;
    }
    if (command === 'stop' || command === 'cancel') {
      const candidates = ownTasks();
      const running = candidates.find(t => t.state === 'running' || t.state === 'cancel_requested');
      const target = command === 'stop' && running ? running : candidates.find(t => ['queued', 'paused'].includes(t.state) && (!args[0] || t.id === args[0]));
      if (!target) throw new BridgeError('TASK_NOT_FOUND', '没有匹配的本人当前窗口任务。');
      if (target.state === 'running' || target.state === 'cancel_requested') {
        this.store.saveTask({ ...target, state: 'cancel_requested' });
        this.harness.cancel(session.id);
        this.respond(e, `已向原生活动发送中止请求：${target.id}，等待真实结束记录。`);
      } else {
        this.store.transaction(() => { this.store.saveTask({ ...target, state: 'cancelled' }); this.store.reply(e, `已取消尚未执行的请求：${target.id}`); this.store.handled(e); });
      }
      return;
    }
    if (command === 'steer') {
      const target = ownTasks().find(t => t.state === 'running');
      const text = args.join(' ');
      if (!target || !text) throw new BridgeError('NO_ACTIVITY', '需要本人当前窗口活动及补充文本。');
      this.harness.steer(session.id, target.id, text);
      this.respond(e, `已提交补充方向：${target.id}`); return;
    }
    if (command === 'resume') {
      const target = ownTasks().find(t => t.state === 'paused' && (!args[0] || t.id === args[0]));
      if (!target || target.result) throw new BridgeError('RESUME_UNSAFE', '只可恢复确认从未提交到原生 Agent 的暂停请求。已执行/未知任务需先核对，不自动重放。');
      this.store.transaction(() => { this.store.saveTask({ ...target, state: 'queued' }); this.store.reply(e, `已恢复排队：${target.id}`); this.store.handled(e); });
      this.kick(session.id); return;
    }
    if (command === 'reconcile') {
      const target = ownTasks().find(t => t.id === args[0] && t.state === 'unknown');
      if (!target) throw new BridgeError('TASK_NOT_FOUND', '没有匹配的本人待核对任务。');
      const result = await this.harness.reconcile(session.id, target.id);
      if (result && result.state !== 'unknown') this.store.finish(target, result);
      this.respond(e, result && result.state !== 'unknown' ? '已按原生结束记录核对，结果进入投递队列。' : '原生记录仍不足以证明执行完成，请由主机人工核对。');
      this.kick(session.id); return;
    }
    if (command) throw new BridgeError('UNKNOWN_COMMAND', '未知命令，未入队。用 /help 查看可用入口。');
    if (!e.text.trim()) throw new BridgeError('EMPTY', '文本为空，未入队。');
    if (this.sessionChanges.has(session.id)) throw new BridgeError('BINDING_BUSY', '会话绑定正在变更，未入队，请稍后重发。');
    const task: Task = { id: randomUUID(), session: session.id, window: e.window, owner: e.user, messageId: e.messageId, text: e.text, state: 'queued', created: Date.now() };
    this.store.transaction(() => { this.store.saveTask(task); this.store.reply(e, `已入队：${task.id}`); this.store.handled(e); });
    this.kick(session.id);
  }
  private kick(id: string) {
    if (!this.accepting || this.workers.has(id) || this.sessionChanges.has(id)) return;
    const work = Promise.resolve().then(() => this.drain(id));
    this.workers.set(id, work);
    void work.then(() => {
      this.workers.delete(id);
      const tasks = this.store.tasks().filter(t => t.session === id);
      if (!tasks.some(t => ['unknown', 'running', 'cancel_requested'].includes(t.state)) && tasks.find(t => t.state === 'queued' || t.state === 'paused')?.state === 'queued') this.kick(id);
    }, () => { this.workers.delete(id); /* restart reconciliation owns uncertain state */ });
  }
  private async drain(id: string) {
    while (this.accepting) {
      const tasks = this.store.tasks().filter(t => t.session === id);
      if (tasks.some(t => ['unknown', 'running', 'cancel_requested'].includes(t.state))) return;
      const task = tasks.find(t => t.state === 'queued' || t.state === 'paused');
      if (!task || task.state === 'paused') return;
      const session = this.store.session(id)!;
      try {
        this.policy.authorize(task.window, task.owner);
        if (!session.users.includes(userKey(task.window, task.owner))) throw new Error('SESSION_ACL');
      } catch { this.store.finish(task, { state: 'failed', text: '执行前授权校验失败，没有提交模型。' }); continue; }
      const running: Task = { ...task, state: 'running' };
      this.store.saveTask(running);
      try {
        const result = await this.harness.run(id, task.id, task.text, session.model, model => {
          const current = this.store.task(task.id)!;
          if (!current.actualModel) this.store.transaction(() => {
            this.store.saveTask({ ...current, actualModel: model });
            this.store.reply({ window: task.window, user: task.owner, messageId: task.messageId, text: '' }, `[running] ${task.id}\n实际模型：${modelText(model)}`, task.id);
          });
        });
        this.store.finish(this.store.task(task.id)!, result);
      }
      catch { this.store.finish(this.store.task(task.id)!, { state: 'unknown', text: '原生调用异常，无法确认是否执行；不会自动重跑，须核对。' }); }
    }
  }
  async flushDeliveries(now = Date.now()) {
    if (this.delivering) return this.delivering;
    this.delivering = (async () => {
      const blocked = new Set<string>();
      for (const d of this.store.deliveries()) {
        if (d.state !== 'pending') continue;
        if (d.nextAttempt > now) { blocked.add(d.group); continue; }
        if (blocked.has(d.group)) continue;
        try {
          this.policy.authorize(d.window, d.user);
          await this.transport.send(d);
          this.store.delivery({ ...d, state: 'sent', attempts: d.attempts + 1 });
        } catch {
          blocked.add(d.group);
          this.store.delivery({ ...d, attempts: d.attempts + 1, nextAttempt: now + Math.min(300000, 1000 * 2 ** Math.min(d.attempts, 8)) });
        }
      }
    })();
    try { await this.delivering; } finally { this.delivering = undefined; }
  }
  reload(config: Config) {
    if (config.appId !== this.policy.config.appId || config.botOpenId !== this.policy.config.botOpenId || config.stateDir !== this.policy.config.stateDir) throw new BridgeError('RESTART_REQUIRED', '应用身份与状态目录变更需重新启动。');
    for (const s of this.store.sessions()) if (config.workspaces[s.workspace] !== s.cwd) throw new BridgeError('CWD_IMMUTABLE', '已使用的工作区目录不可热修改。');
    for (const b of this.store.bindings()) {
      const grant = config.windows.find(g => windowKey(g.window) === windowKey(b.window));
      if (grant && grant.workspace !== b.workspace) throw new BridgeError('CWD_IMMUTABLE', '已绑定窗口的工作区不可热修改。');
    }
    this.policy.config = config;
  }
  health() {
    return { accepting: this.accepting, runningSessions: this.workers.size, pendingDeliveries: this.store.deliveries().filter(d => d.state === 'pending').length, unknownTasks: this.store.tasks().filter(t => t.state === 'unknown').length };
  }
  async settleIngress() { await Promise.all([...this.ingress]); }
  async waitForIdle() {
    do { await this.settleIngress(); await Promise.all([...this.workers.values()]); } while (this.ingress.size || this.workers.size);
  }
  async close() {
    this.accepting = false;
    await this.settleIngress();
    for (const t of this.store.tasks().filter(t => t.state === 'running')) { try { this.harness.cancel(t.session); } catch { /* reconciliation handles uncertainty */ } }
    await Promise.all([...this.workers.values()]);
    if (this.delivering) await this.delivering;
    await this.harness.close();
  }
}
