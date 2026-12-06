import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';
import type { Config } from '../src/config.js';
import { BridgeCore } from '../src/core.js';
import { Store } from '../src/store.js';
import { BridgeError, type Delivery, type HarnessPort, type Inbound, type Model, type RunResult, type Transport, type Window } from '../src/domain.js';

const windowA: Window = { platform: 'feishu', app: 'fake-app', tenant: 'fake-tenant', chat: 'fake-chat', kind: 'group', topic: 'fake-topic-a' };
const windowB: Window = { ...windowA, topic: 'fake-topic-b' };
function config(): Config {
  return { stateDir: '/fake-private-state', appId: 'fake-app', botOpenId: 'fake-bot', workspaces: { demo: '/fake-workspace' }, defaultModel: { provider: 'fake', model: 'one' }, windows: [windowA, windowB].map(window => ({ window, workspace: 'demo', users: ['fake-user', 'fake-other'], continuous: true })) };
}
let sequence = 0;
const event = (text: string, window = windowA, user = 'fake-user'): Inbound => ({ window, text, user, messageId: `fake-${++sequence}` });

class Harness implements HarnessPort {
  catalog = ['one', 'two'];
  native = new Map<string, string>();
  calls: { session: string; task: string; text: string; model: Model }[] = [];
  active = new Map<string, ReturnType<typeof Promise.withResolvers<RunResult>>>();
  results = new Map<string, RunResult>();
  cancellations: string[] = [];
  directions: string[] = [];
  hold = false;
  async models() { return this.catalog.map(model => ({ provider: 'fake', model, efforts: [], images: false })); }
  async validate(m: Model) { if (m.provider !== 'fake' || !this.catalog.includes(m.model) || m.reasoningEffort) throw new BridgeError('MODEL_INVALID', '模型无效'); }
  async create(id: string, cwd: string) { this.native.set(id, cwd); }
  async checkSession(id: string, cwd: string) { if (this.native.get(id) !== cwd || this.active.has(id)) throw new Error('NOT_IDLE_OR_WRONG_CWD'); }
  async sessions() { return [...this.native].map(([id, cwd]) => ({ id, cwd })); }
  async run(session: string, task: string, text: string, model: Model) {
    assert.equal(this.active.has(session), false, 'no overlapping runs in a shared session');
    this.calls.push({ session, task, text, model });
    if (!this.hold) return { state: 'completed' as const, text: `result: ${text}`, actualModel: model };
    const pending = Promise.withResolvers<RunResult>();
    this.active.set(session, pending);
    try { return await pending.promise; } finally { this.active.delete(session); }
  }
  cancel(session: string) { this.cancellations.push(session); this.active.get(session)?.resolve({ state: 'cancelled', text: 'cancelled' }); }
  steer(session: string, task: string, text: string) { assert.ok(this.active.has(session)); this.directions.push(`${task}: ${text}`); }
  async reconcile(_session: string, task: string) { return this.results.get(task) ?? null; }
  complete(session: string) { this.active.get(session)!.resolve({ state: 'completed', text: 'done' }); }
  async close() {}
}
class TransportStub implements Transport {
  sent: Delivery[] = [];
  fail = false;
  async send(d: Delivery) { if (this.fail) throw new Error('FAKE_SECRET_MUST_NOT_BE_SAVED'); this.sent.push(d); }
}
async function fixture() {
  const store = new Store(':memory:');
  const harness = new Harness();
  const transport = new TransportStub();
  const core = new BridgeCore(store, harness, transport, config());
  await core.start();
  const send = async (text: string, window = windowA, user = 'fake-user') => { core.accept(event(text, window, user)); await core.settleIngress(); };
  await send('/topic demo');
  return { store, harness, transport, core, send, close: async () => { await core.close(); store.close(); } };
}
async function until(predicate: () => boolean) {
  for (let i = 0; i < 100 && !predicate(); i++) await new Promise(resolve => setImmediate(resolve));
  assert.ok(predicate(), 'condition did not settle');
}

test('FIFO, duplicate intake, deferred model settings and invalid model preservation', async () => {
  const f = await fixture();
  try {
    f.harness.hold = true;
    const first = event('first');
    assert.equal(f.core.accept(first), true);
    assert.equal(f.core.accept(first), false);
    await until(() => f.harness.calls.length === 1);
    await f.send('second');
    await f.send('/model fake two');
    await f.send('/model fake nonexistent');
    assert.equal(f.store.sessions()[0]!.model.model, 'two');
    assert.equal(f.harness.calls[0]!.model.model, 'one');
    f.harness.complete(f.store.sessions()[0]!.id);
    await until(() => f.harness.calls.length === 2);
    assert.equal(f.harness.calls[1]!.model.model, 'two');
    f.harness.complete(f.store.sessions()[0]!.id);
    await f.core.waitForIdle();
    assert.deepEqual(f.store.tasks().map(t => t.text), ['first', 'second']);
    assert.ok(f.store.tasks().every(t => t.state === 'completed'));
  } finally { await f.close(); }
});

test('control bypasses reasoning and cannot cancel another window or user', async () => {
  const f = await fixture();
  try {
    await f.send('/topic demo', windowB);
    f.harness.hold = true;
    await f.send('long-a'); await f.send('long-b', windowB);
    await until(() => f.harness.active.size === 2);
    const a = f.store.binding(windowA)!.session!;
    const b = f.store.binding(windowB)!.session!;
    await f.send('/stop', windowA, 'fake-other');
    assert.equal(f.harness.cancellations.length, 0);
    await f.send('/steer focus');
    assert.equal(f.harness.directions.length, 1);
    await f.send('/stop');
    await until(() => !f.harness.active.has(a));
    assert.ok(f.harness.active.has(b));
    assert.deepEqual(f.harness.cancellations, [a]);
    f.harness.complete(b);
    await f.core.waitForIdle();
  } finally { await f.close(); }
});

test('shared-session windows serialize, share model settings and reset only their own mapping', async () => {
  const f = await fixture();
  try {
    await f.send('/topic demo', windowB);
    const a = f.store.binding(windowA)!.session!;
    await f.send(`/bind ${a}`, windowB);
    assert.equal(f.store.binding(windowB)!.session, a);
    await f.send('/model fake two', windowB);
    f.harness.hold = true;
    await f.send('one'); await f.send('two', windowB);
    await until(() => f.harness.calls.length === 1);
    await f.send('/stop', windowB);
    assert.equal(f.harness.cancellations.length, 0, 'other-window activity cannot be cancelled');
    assert.equal(f.store.tasks()[1]!.state, 'cancelled', 'stop can cancel own queued task');
    f.harness.complete(a); await f.core.waitForIdle();
    assert.equal(f.harness.calls[0]!.model.model, 'two');
    await f.send('/reset', windowB);
    assert.equal(f.store.binding(windowA)!.session, a);
    assert.equal(f.store.binding(windowB)!.session, null);
    assert.ok(f.harness.native.has(a));
    await f.send('/sessions', windowB);
    await f.send(`/bind ${a}`, windowB);
    assert.equal(f.store.binding(windowB)!.session, a, 'reset must leave discovery and rebinding available');
  } finally { await f.close(); }
});

test('failed bind retains original mapping; unbound/unsupported input never becomes a task', async () => {
  const f = await fixture();
  try {
    const original = f.store.binding(windowA)!.session;
    await f.send('/bind fake-unowned-session');
    assert.equal(f.store.binding(windowA)!.session, original);
    f.core.accept({ ...event('caption'), unsupported: 'image' });
    await f.core.settleIngress();
    assert.equal(f.harness.calls.length, 0);
    assert.equal(f.store.tasks().length, 0);
    await f.send('unbound', windowB);
    assert.equal(f.store.tasks().length, 0);
    assert.ok(f.store.deliveries().some(d => d.text.includes('未入队')));
  } finally { await f.close(); }
});

test('a failed long-reply segment blocks later segments while delivery retries never execute inference', async () => {
  const f = await fixture();
  try {
    await f.send('大段输出\n'.repeat(3000)); await f.core.waitForIdle();
    const result = f.store.deliveries().filter(d => d.task);
    assert.ok(result.length > 2);
    f.transport.fail = true;
    await f.core.flushDeliveries();
    const attempted = f.store.deliveries().filter(d => d.task);
    assert.equal(attempted[0]!.attempts, 1);
    assert.ok(attempted.slice(1).every(d => d.attempts === 0));
    f.transport.fail = false;
    await f.core.flushDeliveries(Date.now() + 400000);
    assert.deepEqual(f.transport.sent.filter(d => d.task).map(d => d.id), result.map(d => d.id));
    assert.equal(f.harness.calls.length, 1);
  } finally { await f.close(); }
});

test('outbox failure and restart retry do not rerun model tasks', async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-outbox-'));
  const path = join(root, 'test.sqlite');
  const harness = new Harness();
  const transport = new TransportStub();
  transport.fail = true;
  let store = new Store(path);
  let core = new BridgeCore(store, harness, transport, config());
  try {
    await core.start();
    core.accept(event('/topic demo')); await core.settleIngress();
    const e = event('only once'); core.accept(e); await core.waitForIdle();
    assert.equal(harness.calls.length, 1);
    await core.flushDeliveries();
    assert.ok(store.deliveries().every(d => d.state === 'pending'));
    const ids = store.deliveries().map(d => d.id);
    await core.close(); store.close();
    store = new Store(path); core = new BridgeCore(store, harness, transport, config()); await core.start();
    assert.equal(core.accept(e), false);
    transport.fail = false;
    await core.flushDeliveries(Date.now() + 400000);
    assert.deepEqual(transport.sent.map(d => d.id), ids);
    assert.equal(harness.calls.length, 1);
    assert.ok(store.deliveries().every(d => d.state === 'sent'));
  } finally { await core.close(); store.close(); await rm(root, { recursive: true, force: true }); }
});

test('restart reconciles completed work, blocks unknown effects, pauses never-dispatched queue', async () => {
  const store = new Store(':memory:');
  const h = new Harness(); const t = new TransportStub();
  const s = { id: 'fake-session', workspace: 'demo', cwd: '/fake-workspace', users: ['["feishu","fake-app","fake-tenant","fake-user"]'], model: { provider: 'fake', model: 'one' } };
  store.saveSession(s); store.bind({ window: windowA, workspace: 'demo', session: s.id });
  for (const [id, state] of [['fake-completed', 'running'], ['fake-uncertain', 'running'], ['fake-queued', 'queued']] as const) store.saveTask({ id, session: s.id, window: windowA, owner: 'fake-user', text: 'side effect', messageId: `fake-${id}`, state, created: 1 });
  h.results.set('fake-completed', { state: 'completed', text: 'durable result' });
  const core = new BridgeCore(store, h, t, config());
  try {
    await core.start();
    assert.equal(store.task('fake-completed')!.state, 'completed');
    assert.equal(store.task('fake-uncertain')!.state, 'unknown');
    assert.equal(store.task('fake-queued')!.state, 'paused');
    core.accept(event('new work')); await core.waitForIdle();
    assert.equal(h.calls.length, 0);
    assert.equal(store.tasks().at(-1)!.state, 'queued');
  } finally { await core.close(); store.close(); }
});

test('private scope authorization, hot additions during activity, immutable workspace and revocation before execution', async () => {
  const f = await fixture();
  try {
    assert.throws(() => f.core.accept(event('denied', { ...windowA, tenant: 'fake-other-tenant' })), /UNAUTHORIZED/);
    assert.throws(() => f.core.accept(event('denied', windowA, 'fake-stranger')), /UNAUTHORIZED/);
    f.harness.hold = true;
    await f.send('first'); await until(() => f.harness.active.size === 1);
    await f.send('revoked queued');
    const next = config(); next.workspaces.more = '/fake-other-workspace';
    next.windows.push({ window: { ...windowA, topic: 'fake-topic-c' }, workspace: 'more', users: ['fake-user'], continuous: true });
    f.core.reload(next);
    await f.send('/topic more', next.windows[2]!.window);
    assert.equal(f.store.sessions().length, 2);
    assert.throws(() => f.core.reload({ ...next, workspaces: { ...next.workspaces, demo: '/changed' } }), /CWD_IMMUTABLE/);
    f.core.reload({ ...next, windows: next.windows.filter(g => g.window.topic !== windowA.topic) });
    f.harness.complete(f.store.binding(windowA)!.session!);
    await f.core.waitForIdle();
    assert.equal(f.harness.calls.length, 1);
    assert.equal(f.store.tasks()[1]!.state, 'failed');
  } finally { await f.close(); }
});

test('one state writer per database and lock release after close', async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-lock-'));
  const path = join(root, 'lock.sqlite');
  const first = new Store(path);
  try { assert.throws(() => new Store(path), /STATE_WRITER_ALREADY_ACTIVE/); }
  finally { first.close(); }
  const next = new Store(path); next.close();
  await rm(root, { recursive: true, force: true });
});
