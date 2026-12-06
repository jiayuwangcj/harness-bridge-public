import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LlmAdapter, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm';
import { DshNativeAdapter } from '../src/dsh.js';
import { createNativeHost } from '../src/native-host.js';
import { NativeWorker, workerVersion, reconcileCommand, exportDshContext, type RunCommand } from '../src/dsh-worker.js';

class Probe extends LlmAdapter {
  calls = 0;
  entered = Promise.withResolvers<void>();
  waiting = false;
  failing = false;
  failureMessage='synthetic upstream failure';
  override async listModels(provider: string) { return [{ provider, id: 'test-model', name: 'test-model' }]; }
  override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.calls++; this.entered.resolve();
    if (this.failing) throw new Error(this.failureMessage);
    if (this.waiting) await new Promise<void>((_, reject) => {
      if (options.signal?.aborted) reject(new Error('aborted'));
      else options.signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
    });
    yield { type: 'block-start', index: 0, blockType: 'text' };
    yield { type: 'text-delta', index: 0, text: 'native worker result' };
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'native worker result' } };
    yield { type: 'usage', usage: { inputTokens: 9, outputTokens: 4 } };
    yield { type: 'finish', reason: { kind: 'stop' } };
  }
}
async function setup() {
  const root = await mkdtemp(join(tmpdir(), 'hb-native-worker-'));
  const probe = new Probe();
  const command: RunCommand = { version: workerVersion, method: 'run', session: 'synthetic-session', task: 'synthetic-attempt', workspace: root, sessions_root: join(root, 'sessions'), key_file: '', model: { provider: 'worker-probe', model: 'test-model' }, text: 'hello', max_tokens: 128 };
  const factory = async () => {
    const ctx = await createNativeHost(command.sessions_root);
    ctx.llm.registerAdapter(['worker-probe'], probe);
    const native = new DshNativeAdapter(ctx);
    return { native, async close() { await native.close(); await ctx.fiber.dispose(); } };
  };
  return { root, probe, command, factory };
}
test('fresh read-only worker recovers each instance without credentials, model, tools or persistence changes', { timeout: 15000 }, async () => {
  for (const instance of ['first', 'second']) {
    const s = await setup();
    try {
      await new NativeWorker(s.factory).run(s.command);
      const snapshot = async () => {
        const files = await readdir(s.command.sessions_root, {recursive: true, withFileTypes: true});
        return Promise.all(files.filter(f => f.isFile()).map(async f => [join(f.parentPath, f.name), (await readFile(join(f.parentPath, f.name))).toString('base64')]));
      };
      const before = await snapshot();
      const c = { version: workerVersion as typeof workerVersion, method: 'reconcile' as const, session: s.command.session, task: s.command.task, workspace: s.root, sessions_root: s.command.sessions_root };
      for (let i = 0; i < 2; i++) {
        const result = await reconcileCommand(c);
        assert.equal(result.text, 'native worker result', instance);
        assert.equal(result.textSource, 'model', 'recovery must retain actual authorship');
      }
      await assert.rejects(reconcileCommand({...c, task: 'missing-attempt'}));
      await assert.rejects(reconcileCommand({...c, workspace: join(s.root, 'foreign')}));
      const context = await exportDshContext({ method:'context', session:c.session,workspace:c.workspace,workspace_id:'fake-workspace',sessions_root:c.sessions_root,evidence:join(s.root,'export-proof.json'),fingerprint:'fake-export' });
      const original = JSON.stringify(context.records);
      assert.ok(original.includes('hello') && original.includes('native worker result'));
      await assert.rejects(exportDshContext({method:'context',session:c.session,workspace:join(s.root,'foreign'),workspace_id:'fake-workspace',sessions_root:c.sessions_root,evidence:join(s.root,'bad-proof.json'),fingerprint:'foreign'}));
      assert.deepEqual(await snapshot(), before, 'recovery changed native history');
      assert.equal(s.probe.calls, 1, 'recovery called the model');
    } finally { await rm(s.root, {recursive: true, force: true}); }
  }
});
test('native worker restores completed attempt without another model call', { timeout: 15000 }, async () => {
  const s = await setup();
  try {
    const first = await new NativeWorker(s.factory).run(s.command);
    assert.equal(first.state, 'completed'); assert.equal(first.text, 'native worker result');
    assert.equal(first.textSource, 'model');
    assert.deepEqual(first.usage, { inputTokens: 9, outputTokens: 4 });
    assert.equal((await new NativeWorker(s.factory).run(s.command)).state, 'completed');
    assert.equal(s.probe.calls, 1, 'response recovery must not replay inference');
    assert.equal((await new NativeWorker(s.factory).run({ ...s.command, task: 'next-attempt' })).state, 'completed');
    assert.equal(s.probe.calls, 2);
  } finally { await rm(s.root, { recursive: true, force: true }); }
});
test('native failure explanation is program text even when a model was selected', { timeout: 15000 }, async () => {
  const s = await setup();
  try {
    s.probe.failing = true;
    const result = await new NativeWorker(s.factory).run(s.command);
    assert.equal(result.state, 'failed');
    assert.equal(result.textSource, 'system');
    assert.equal(result.actualModel?.model, 'test-model');
    assert.equal(s.probe.calls, 1);
  } finally { await rm(s.root, { recursive: true, force: true }); }
});
test('native worker early cancel and running controls have native completion proof', { timeout: 15000 }, async () => {
  const s = await setup();
  try {
    let worker = new NativeWorker(s.factory);
    let running = worker.run(s.command);
    worker.control({ version: workerVersion, method: 'control', id: 'early', kind: 'cancel' });
    const cancelled = await running;
    assert.equal(cancelled.state, 'cancelled'); assert.equal(cancelled.textSource, 'system'); assert.equal(s.probe.calls, 0);
    s.probe.waiting = true;
    worker = new NativeWorker(s.factory); running = worker.run({ ...s.command, task: 'waiting-attempt' });
    await s.probe.entered.promise;
    worker.control({ version: workerVersion, method: 'control', id: 'steer', kind: 'steer', text: 'direction' });
    worker.control({ version: workerVersion, method: 'control', id: 'cancel', kind: 'cancel' });
    assert.equal((await running).state, 'cancelled'); assert.equal(s.probe.calls, 1);
  } finally { await rm(s.root, { recursive: true, force: true }); }
});

test('DSH context rejection survives fresh offline reconciliation without inference', {timeout:15000},async()=>{
 const s=await setup();try{
  s.probe.failing=true;s.probe.failureMessage='maximum context length exceeded; private upstream diagnostic';
  const result=await new NativeWorker(s.factory).run(s.command);
  assert.equal(result.state,'failed');assert.equal(result.errorCode,'provider_context_limit');
  assert.ok(!JSON.stringify(result).includes('private upstream diagnostic'));
  const calls=s.probe.calls;
  const recovered=await reconcileCommand({...s.command,method:'reconcile'});
  assert.equal(recovered?.errorCode,'provider_context_limit');assert.equal(s.probe.calls,calls);
 }finally{await rm(s.root,{recursive:true,force:true})}
});
