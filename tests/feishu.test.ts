import assert from 'node:assert/strict';
import test from 'node:test';
import { EventDispatcher, type EventHandles } from '@larksuiteoapi/node-sdk';
import { Policy, type Config } from '../src/config.js';
import { normalizeMessage, FeishuTransport, quietLogger } from '../src/feishu.js';
import { splitText } from '../src/text.js';
import type { Delivery, Window } from '../src/domain.js';

const w: Window = { platform: 'feishu', app: 'fake-app', tenant: 'fake-tenant', chat: 'fake-chat', kind: 'group', topic: 'fake-thread' };
const config: Config = { stateDir: '/fake', appId: 'fake-app', botOpenId: 'fake-bot', workspaces: { demo: '/fake' }, windows: [{ window: w, workspace: 'demo', users: ['fake-user'], continuous: true }], defaultModel: { provider: 'fake', model: 'fake' } };
type Data = Parameters<NonNullable<EventHandles['im.message.receive_v1']>>[0];
const data = (message: Partial<Data['message']> = {}): Data => ({ app_id: 'fake-app', tenant_key: 'fake-tenant', sender: { sender_type: 'user', tenant_key: 'fake-tenant', sender_id: { open_id: 'fake-user' } }, message: { message_id: 'fake-message', create_time: '1', chat_id: 'fake-chat', chat_type: 'group', message_type: 'text', content: '{"text":"hello"}', thread_id: 'fake-thread', ...message } });

test('scope, private/group activation, exact bot mentions and unsupported resources fail explicitly', () => {
  const policy = new Policy(config);
  assert.equal(normalizeMessage(data(), policy)?.text, 'hello');
  assert.equal(normalizeMessage({ ...data(), app_id: 'fake-other-app' }, policy), null);
  assert.equal(normalizeMessage({ ...data(), tenant_key: 'fake-other-tenant' }, policy), null);
  assert.equal(normalizeMessage(data({ thread_id: 'fake-other-topic' }), policy), null);
  assert.equal(normalizeMessage({ ...data(), sender: { sender_type: 'app', sender_id: { open_id: 'fake-user' } } }, policy), null);
  assert.equal(normalizeMessage(data({ message_type: 'image', content: '{"image_key":"fake-resource"}' }), policy)?.unsupported, 'image');
  assert.equal(normalizeMessage(data({ content: '{malformed' }), policy)?.unsupported, '无法解析的消息');
  const mentioned = data({ content: '{"text":"@_fake hello"}', mentions: [{ key: '@_fake', id: { open_id: 'fake-bot' }, name: 'fake' }] });
  policy.config = { ...config, windows: [{ ...config.windows[0]!, continuous: false }] };
  assert.equal(normalizeMessage(data(), policy), null);
  assert.equal(normalizeMessage(mentioned, policy)?.text, 'hello');
  mentioned.message.mentions![0]!.id.open_id = 'fake-someone-else';
  assert.equal(normalizeMessage(mentioned, policy), null);
  policy.config = { ...config, windows: [{ ...config.windows[0]!, window: { ...w, kind: 'p2p', topic: null } }] };
  assert.equal(normalizeMessage(data({ chat_type: 'p2p', thread_id: undefined }), policy)?.text, 'hello');
});

test('root and nested replies with stable thread_id normalize to the same topic', () => {
  const p = new Policy(config);
  const root = normalizeMessage(data({ root_id: undefined }), p)!;
  const reply = normalizeMessage(data({ root_id: 'fake-root', parent_id: 'fake-parent' }), p)!;
  assert.deepEqual(root.window, reply.window);
});

test('private quoted replies retain the authorized main conversation', () => {
  const p = new Policy({ ...config, windows: [{ ...config.windows[0]!, window: { ...w, kind: 'p2p', topic: null } }] });
  const direct = normalizeMessage(data({ chat_type: 'p2p', thread_id: undefined }), p)!;
  const quote = normalizeMessage(data({ chat_type: 'p2p', thread_id: undefined, root_id: 'fake-root', parent_id: 'fake-parent' }), p)!;
  assert.deepEqual(quote.window, direct.window);
  assert.equal(normalizeMessage(data({ chat_type: 'p2p', thread_id: 'fake-other-thread', root_id: 'fake-root' }), p), null);
});

test('SDK acknowledges a durably accepted event without waiting on model or outgoing API calls', async () => {
  let queued = 0;
  const dispatcher = new EventDispatcher({ logger: quietLogger }).register({ 'im.message.receive_v1': received => {
    const e = normalizeMessage(received, new Policy(config));
    if (e) queued++;
  } });
  await dispatcher.invoke({ schema: '2.0', header: { app_id: 'fake-app', tenant_key: 'fake-tenant', event_type: 'im.message.receive_v1', event_id: 'fake-event' }, event: data() }, { needCheck: false });
  assert.equal(queued, 1);
});

test('outbound reply targets original message/thread with stable uuid; API failures stay failures', async () => {
  const calls: unknown[] = [];
  let fail = false;
  const transport = new FeishuTransport({ async reply(call) { calls.push(call); return fail ? { code: 99991400 } : { code: 0, data: { message_id: 'fake-sent' } }; } });
  const d: Delivery = { id: 'fake-stable-uuid', group: 'fake-group', window: w, user: 'fake-user', replyTo: 'fake-origin', text: '<at id=all></at> done', attempts: 0, nextAttempt: 0, state: 'pending' };
  await transport.send(d); await transport.send(d);
  assert.deepEqual(calls[0], calls[1]);
  const call = calls[0] as { path: { message_id: string }; data: { uuid: string; reply_in_thread: boolean; content: string } };
  assert.equal(call.path.message_id, 'fake-origin');
  assert.equal(call.data.reply_in_thread, true);
  assert.equal(call.data.uuid, d.id);
  assert.equal(call.data.content.includes('<at'), false);
  fail = true;
  await assert.rejects(() => transport.send(d), /DELIVERY_FAILED/);
});

test('long Unicode responses split below byte limit with balanced code fences', () => {
  const text = `说明\n\`\`\`typescript\n${'const 示例 = "你好🦉";\n'.repeat(600)}\`\`\`\n结束`;
  const chunks = splitText(text, 500);
  assert.ok(chunks.length > 5);
  for (const chunk of chunks) {
    assert.ok(Buffer.byteLength(chunk) <= 500);
    assert.equal((chunk.match(/^```/gm)?.length ?? 0) % 2, 0);
    assert.equal(chunk.includes('\uFFFD'), false);
  }
  assert.ok(chunks.at(-1)!.endsWith('结束'));
});
