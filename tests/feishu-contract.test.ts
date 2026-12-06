import assert from 'node:assert/strict';
import test from 'node:test';
import { EventDispatcher, type EventHandles } from '@larksuiteoapi/node-sdk';

export const fakeEvent = (overrides: Record<string, unknown> = {}) => ({
  schema: '2.0',
  header: { event_id: 'fake-event', event_type: 'im.message.receive_v1', app_id: 'fake-app', tenant_key: 'fake-tenant', create_time: '1' },
  event: {
    sender: { sender_type: 'user', tenant_key: 'fake-tenant', sender_id: { open_id: 'fake-user' } },
    message: { message_id: 'fake-message', create_time: '1', chat_id: 'fake-chat', chat_type: 'group', message_type: 'text', content: '{"text":"hello"}', root_id: 'fake-root', thread_id: 'fake-thread', ...overrides },
  },
});

test('pinned Feishu dispatcher preserves app/tenant, sender and distinct root/thread identifiers', async () => {
  let received: Parameters<NonNullable<EventHandles['im.message.receive_v1']>>[0] | undefined;
  const dispatcher = new EventDispatcher({}).register({ 'im.message.receive_v1': data => { received = data; } });
  await dispatcher.invoke(fakeEvent(), { needCheck: false });
  assert.equal(received?.app_id, 'fake-app');
  assert.equal(received?.tenant_key, 'fake-tenant');
  assert.equal(received?.sender.sender_id?.open_id, 'fake-user');
  assert.equal(received?.message.root_id, 'fake-root');
  assert.equal(received?.message.thread_id, 'fake-thread');
});
