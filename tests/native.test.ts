import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LlmAdapter, createUserMessage, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm';
import { SessionId, SessionSeq } from '@deepseek-ai/dsh-session';
import type {} from '@deepseek-ai/dsh-session-persistence';
import { createNativeHost } from '../src/native-host.js';
import { DshNativeAdapter } from '../src/dsh.js';
import { Store } from '../src/store.js';
import { BridgeCore } from '../src/core.js';
import type { Config } from '../src/config.js';
import type { Window } from '../src/domain.js';

// An independent deterministic provider; the Agent, loop and JSONL storage are real npm packages.
class ProbeProvider extends LlmAdapter {
  requests: GenerateOptions[] = [];
  entered = Promise.withResolvers<void>();
  release = Promise.withResolvers<void>();
  override async listModels(provider: string) { return ['waiting', 'ready'].map(id => ({ provider, id, name: id })); }
  override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options);
    if (options.model === 'waiting') {
      this.entered.resolve();
      await new Promise<void>((resolve, reject) => {
        const abort = () => reject(new Error('probe aborted'));
        if (options.signal?.aborted) return abort();
        options.signal?.addEventListener('abort', abort, { once: true });
        void this.release.promise.then(() => { options.signal?.removeEventListener('abort', abort); resolve(); });
      });
    }
    yield { type: 'block-start', index: 0, blockType: 'text' };
    yield { type: 'text-delta', index: 0, text: 'probe result' };
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'probe result' } };
    yield { type: 'usage', usage: { inputTokens: 7, outputTokens: 3 } };
    yield { type: 'finish', reason: { kind: 'stop' } };
  }
}

async function host(root: string, provider: ProbeProvider) {
  const ctx = await createNativeHost(root);
  ctx.llm.registerAdapter(['bridge-probe'], provider);
  return ctx;
}

test('pinned native Agent: two sessions, isolated cancel, steer, model boundary, durable same-ID resume', { timeout: 15000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-native-'));
  const provider = new ProbeProvider();
  const ctx = await host(root, provider);
  try {
    const a = await ctx.agents.create({ sessionId: SessionId('probe-a'), meta: { cwd: root }, agentOptions: { provider: 'bridge-probe', model: 'waiting' } });
    const b = await ctx.agents.create({ sessionId: SessionId('probe-b'), meta: { cwd: root }, agentOptions: { provider: 'bridge-probe', model: 'ready' } });
    a.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'wait' }], source: { kind: 'user' } }));
    await provider.entered.promise;
    a.agent.steer(createUserMessage({ content: [{ type: 'text', text: 'direction' }], source: { kind: 'user' } }));
    assert.equal(a.agent.inbox.nextStep.length, 1);
    b.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'independent' }], source: { kind: 'user' } }));
    await b.agent.whenIdle();
    a.agent.cancel({ kind: 'user' });
    await a.agent.whenIdle();
    assert.equal(b.agent.status, 'idle');
    assert.equal(a.agent.inbox.nextStep.length, 0);
    assert.ok(b.agent.session.snapshotEvents().some(e => e.type === 'assistant/message'));
    a.agent.model.select({ provider: 'bridge-probe', model: 'ready' });
    a.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'second round' }], source: { kind: 'user' } }));
    await a.agent.whenIdle();
    await ctx.sessionPersistence.flush();
    const before = a.agent.session.snapshotEvents();
    const listed = await ctx.sessionPersistence.list();
    assert.ok(listed.some(s => s.header.id === 'probe-a' && s.header.cwd === root));
    await a.dispose();
    const restored = await ctx.agents.resume({ resumeSessionId: SessionId('probe-a') });
    assert.equal(restored.agent.id, 'probe-a');
    assert.equal(restored.agent.session.header.cwd, root);
    assert.deepEqual(restored.agent.session.snapshotEvents().slice(0, before.length), before);
    assert.equal(restored.agent.session.snapshotEvents().at(-1)?.type, 'session/end-seed');
    assert.equal(restored.agent.model.current()?.model, 'ready');
    assert.equal(provider.requests.length, 3, 'resume must not run another model request');
    await restored.dispose();
    await b.dispose();
  } finally {
    await ctx.fiber.dispose();
    await rm(root, { recursive: true, force: true });
  }
});

test('cold native inbox is inspected without resume or implicit inference', { timeout: 15000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-inbox-'));
  const provider = new ProbeProvider();
  const ctx = await host(root, provider);
  const adapter = new DshNativeAdapter(ctx);
  try {
    const h = await ctx.agents.create({ sessionId: SessionId('fake-pending'), meta: { cwd: root }, agentOptions: { provider: 'bridge-probe', model: 'ready' } });
    await ctx.sessionPersistence.flush();
    await h.dispose();
    // Graceful disposal clears the inbox. Build the durable pending state a crash could leave
    // through the actual persistence contract, without invoking a live loop.
    const persisted = await ctx.sessionPersistence.open(SessionId('fake-pending'), 'write');
    const existing = (await persisted.read()).events;
    await persisted.append([{ type: 'agent/inbox/spliced', seq: SessionSeq(existing.length), time: Date.now(), data: { target: 'next-turn', start: 0, inserted: [createUserMessage({ content: [{ type: 'text', text: 'pending context' }], source: { kind: 'user' } })] } }]);
    await persisted.close();
    const beforeExport = await ctx.sessionPersistence.open(SessionId('fake-pending'), 'read');
    const originalEvents = (await beforeExport.read()).events; await beforeExport.close();
    const records = await adapter.exportContext('fake-pending', root);
    assert.equal(provider.requests.length, 0, 'offline export inferred');
    assert.equal(ctx.agents.get(SessionId('fake-pending')), undefined, 'offline export acquired agent');
    const afterExport = await ctx.sessionPersistence.open(SessionId('fake-pending'), 'read');
    assert.deepEqual((await afterExport.read()).events, originalEvents);await afterExport.close();
    assert.ok(Array.isArray(records));
    await assert.rejects(() => adapter.exportContext('fake-pending', '/foreign'), /CONTEXT_WORKSPACE/);
    await assert.rejects(() => adapter.checkSession('fake-pending', root), /SESSION_UNRECONCILED/);
    const result = await adapter.run('fake-pending', 'fake-task', 'must not execute', { provider: 'bridge-probe', model: 'ready' });
    assert.equal(result.state, 'failed');
    assert.equal(provider.requests.length, 0);
    assert.equal(ctx.agents.get(SessionId('fake-pending')), undefined);
  } finally { await adapter.close(); await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }); }
});

test('bridge through installed native adapter: actual models/usage, deferred switch, immediate cancel and disk restart', { timeout: 15000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-e2e-'));
  let provider = new ProbeProvider();
  let ctx = await host(join(root, 'sessions'), provider);
  let store = new Store(join(root, 'bridge.sqlite'));
  const window: Window = { platform: 'feishu', app: 'fake-app', tenant: 'fake-tenant', kind: 'p2p', chat: 'fake-chat', topic: null };
  const config: Config = { stateDir: root, appId: 'fake-app', botOpenId: 'fake-bot', workspaces: { demo: root }, windows: [{ window, workspace: 'demo', users: ['fake-user'], continuous: false }], defaultModel: { provider: 'bridge-probe', model: 'waiting' } };
  let core = new BridgeCore(store, new DshNativeAdapter(ctx), { async send() {} }, config);
  let sequence = 0;
  const send = async (text: string) => { core.accept({ window, user: 'fake-user', messageId: `fake-native-${++sequence}`, text }); await core.settleIngress(); };
  try {
    await core.start();
    await send('/topic demo');
    const session = store.binding(window)!.session!;
    await send('first');
    await provider.entered.promise;
    assert.equal(store.tasks()[0]!.actualModel?.model, 'waiting');
    await send('second');
    await send('/model bridge-probe ready');
    assert.equal(ctx.agents.get(SessionId(session))?.model.current()?.model, 'waiting', 'saving bridge config must not call native next-step selection');
    await send('/steer added context');
    await send('/stop');
    await core.waitForIdle();
    assert.deepEqual(store.tasks().map(t => t.state), ['cancelled', 'completed']);
    assert.equal(store.tasks()[1]!.actualModel?.model, 'ready');
    assert.deepEqual(store.tasks()[1]!.result?.usage, { inputTokens: 7, outputTokens: 3 });
    assert.equal(provider.requests.length, 2);
    await core.close(); store.close(); await ctx.fiber.dispose();
    provider = new ProbeProvider(); ctx = await host(join(root, 'sessions'), provider);
    store = new Store(join(root, 'bridge.sqlite'));
    core = new BridgeCore(store, new DshNativeAdapter(ctx), { async send() {} }, config);
    await core.start(); await core.flushDeliveries();
    assert.equal(provider.requests.length, 0, 'recovering deliveries does not dispatch inference');
    await send('third after restart'); await core.waitForIdle();
    assert.equal(store.binding(window)!.session, session);
    assert.equal(store.tasks()[2]!.state, 'completed');
    assert.equal(provider.requests.length, 1);
  } finally { await core.close(); store.close(); await ctx.fiber.dispose(); await rm(root, { recursive: true, force: true }); }
});
