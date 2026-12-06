import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LlmAdapter, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm';
import { SessionId } from '@deepseek-ai/dsh-session';
import { createNativeHost } from '../src/native-host.js';
import { DshNativeAdapter } from '../src/dsh.js';
import { HostTools, type HostTool } from '../src/host-tools.js';

const definition: HostTool = { name: 'synthetic_read', description: 'Synthetic read.', parameters: { type: 'object', properties: {} } };
const legacyDefinition: HostTool = { ...definition, name: 'synthetic_legacy' };
const model = { provider: 'series-probe', model: 'probe' };

class Probe extends LlmAdapter {
  requests: GenerateOptions[] = [];
  allowedTools: string[] = [];
  override async listModels(provider: string) {
    return [{ provider, id: 'probe', name: 'probe', toolUpdate: 'addition-only' as const, systemPromptUpdate: 'in-history' as const }];
  }
  override async resolveModel(provider: string, id: string) {
    return { provider, id, name: id, toolUpdate: 'addition-only' as const, systemPromptUpdate: 'in-history' as const };
  }
  override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options);
    // The native LLM service has already applied its provider projection.
    assert.ok(!options.tools?.length || options.tools.some(tool => !tool.deferLoading), 'provider must have a non-deferred baseline');
    assert.deepEqual(options.tools?.map(tool => tool.name) ?? [], this.allowedTools, 'provider must not retain revoked tools');
    if (this.allowedTools.length) {
      assert.match(JSON.stringify(options.messages), /Permissions are per tool/, 'resumed sessions must receive current per-tool capability guidance');
    }
    yield { type: 'block-start', index: 0, blockType: 'text' };
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'OK' } };
    yield { type: 'finish', reason: { kind: 'stop' } };
  }
}

for (const [failedHeader, oldTools] of [[false, false], [true, false], [true, true]]) {
  test(`native tool declaration migration preserves history${failedHeader ? ' after an old failed request' : ''}${oldTools ? ' with revoked baseline tools' : ''}`, { timeout: 15000 }, async () => {
    const root = await mkdtemp(join(tmpdir(), 'hb-tool-series-'));
    const bridge = new HostTools(() => { throw new Error('unexpected tool execution'); });
    const probe = new Probe();
    probe.allowedTools = oldTools ? [legacyDefinition.name] : [];
    let ctx = await createNativeHost(root, oldTools ? { bridge, definitions: [legacyDefinition] } : undefined);
    let native = new DshNativeAdapter(ctx);
    ctx.llm.registerAdapter(['series-probe'], probe);
    try {
      await native.create('series-session', root, model);
      assert.equal((await native.run('series-session', 'before', 'Remember synthetic history.', model)).state, 'completed');
      const session = ctx.agents.get(SessionId('series-session'))!.session;
      const original = session.snapshotEvents().slice();
      await native.close(); await ctx.fiber.dispose();
      probe.allowedTools = [definition.name];
      if (failedHeader) {
        // Reproduce the previous host's policy using a real rejected native
        // turn, including its committed header and tool-addition history.
        ctx = await createNativeHost(root, { bridge, definitions: [definition] });
        ctx.on('agent/pre-step', async (_payload, next) => {
          const decision = await next();
          if (decision.kind !== 'enter') return decision;
          const { startsRequestSeries: _ignored, ...legacy } = decision;
          return legacy;
        }, { prepend: true });
        ctx.llm.registerAdapter(['series-probe'], probe); native = new DshNativeAdapter(ctx);
        assert.equal((await native.run('series-session', 'old-failed', 'Synthetic rejected request.', model)).state, 'failed');
        const failed = ctx.agents.get(SessionId('series-session'))!.session;
        assert.equal(failed.requestHeader()!.tools!.length, 1);
        assert.equal(failed.toolHistory().tools.length, oldTools ? 1 : 0);
        await native.close(); await ctx.fiber.dispose();
      }
      ctx = await createNativeHost(root, { bridge, definitions: [definition] });
      ctx.llm.registerAdapter(['series-probe'], probe); native = new DshNativeAdapter(ctx);
      assert.equal((await native.run('series-session', 'with-tools', 'Continue without calling tools.', model)).state, 'completed');
      const resumed = ctx.agents.get(SessionId('series-session'))!.session;
      assert.deepEqual(resumed.snapshotEvents().slice(0, original.length), original);
      assert.ok(probe.requests[failedHeader ? 2 : 1]!.toolHistory?.tools.some(tool => tool.name === definition.name && !tool.deferLoading));
      const resets = () => resumed.snapshotEvents().filter(event => event.type === 'request/header' && (event.data.reason === 'series' || event.data.startsSeries)).length;
      const count = resets();
      assert.ok(count > 0);
      assert.equal((await native.run('series-session', 'stable-tools', 'Continue.', model)).state, 'completed');
      assert.equal(resets(), count, 'unchanged tools must keep the current series');
      await native.close(); await ctx.fiber.dispose();
      probe.allowedTools = [];
      ctx = await createNativeHost(root); ctx.llm.registerAdapter(['series-probe'], probe); native = new DshNativeAdapter(ctx);
      assert.equal((await native.run('series-session', 'revoked-tools', 'Continue without tools.', model)).state, 'completed');
      assert.equal(probe.requests.length, failedHeader ? 5 : 4, 'resume and migration must not replay any turn');
      assert.match(JSON.stringify(probe.requests.at(-1)!.messages), /Remember synthetic history/);
      assert.equal(probe.requests.at(-1)!.tools?.length ?? 0, 0);
    } finally { await native.close(); await ctx.fiber.dispose(); bridge.close(); await rm(root, { recursive: true, force: true }); }
  });
}
