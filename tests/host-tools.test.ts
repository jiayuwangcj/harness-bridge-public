import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LlmAdapter, ToolCallId, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm';
import { createNativeHost } from '../src/native-host.js';
import { HostTools } from '../src/host-tools.js';
import { DshNativeAdapter } from '../src/dsh.js';

test('native Agent executes host tool and persists result without replay', { timeout: 15000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'hb-host-tools-'));
  let calls = 0;
  const bridge = new HostTools(frame => {
    const f = frame as { type: string; id: string; name: string; arguments: unknown };
    assert.equal(f.type, 'tool_call'); assert.equal(f.name, 'synthetic_lookup');
    assert.deepEqual(f.arguments, { query: 'hello' }); calls++;
    queueMicrotask(() => bridge.accept({ id: f.id, value: { ok: true, text: 'tool result' } }));
  });
  const ctx = await createNativeHost(root, { bridge, definitions: [{ name: 'synthetic_lookup', description: 'Synthetic read.', parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] } }] });
  class Probe extends LlmAdapter {
    requests = 0;
    override async listModels(provider: string) { return [{ provider, id: 'test-model', name: 'test-model' }]; }
    override async *stream(o: GenerateOptions): AsyncIterable<StreamChunk> {
      this.requests++;
      if (this.requests === 1) {
        assert.ok(o.tools?.some(t => t.name === 'synthetic_lookup'));
        yield { type: 'block-start', index: 0, blockType: 'tool-call' };
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: ToolCallId('call-synthetic'), name: 'synthetic_lookup', arguments: '{"query":"hello"}' } };
        yield { type: 'finish', reason: { kind: 'tool-calls' } };
      } else {
        assert.match(JSON.stringify(o.messages), /tool result/);
        yield { type: 'block-start', index: 0, blockType: 'text' };
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'read confirmed' } };
        yield { type: 'finish', reason: { kind: 'stop' } };
      }
    }
  }
  const probe = new Probe(); ctx.llm.registerAdapter(['host-probe'], probe);
  const native = new DshNativeAdapter(ctx);
  try {
    await native.create('session-synthetic', root, { provider: 'host-probe', model: 'test-model' });
    const result = await native.run('session-synthetic', 'attempt-synthetic', 'Use the read tool.', { provider: 'host-probe', model: 'test-model' });
    assert.equal(result.state, 'completed'); assert.equal(result.text, 'read confirmed');
    assert.equal(calls, 1); assert.equal(probe.requests, 2);
    assert.equal((await native.reconcile('session-synthetic', 'attempt-synthetic'))?.state, 'completed');
    assert.equal(calls, 1);
  } finally { await native.close(); await ctx.fiber.dispose(); bridge.close(); await rm(root, { recursive: true, force: true }); }
});

test('tool cancellation waits for host settlement and targets only the pending call', async () => {
  const frames: Record<string, unknown>[] = [];
  const bridge = new HostTools(f => frames.push(f as Record<string, unknown>));
  const a = new AbortController(), b = new AbortController();
  const first = bridge.call('read', {}, a.signal);
  const second = bridge.call('read', {}, b.signal);
  const rejected = assert.rejects(first);
  a.abort();
  assert.deepEqual(frames[2], { type: 'tool_cancel', id: 'tool-1' });
  bridge.accept({ id: 'tool-2', value: 'independent' });
  assert.equal(await second, 'independent');
  bridge.accept({ id: 'tool-1', error: 'cancelled', value: null });
  await rejected;
});
