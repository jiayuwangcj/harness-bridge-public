import { AppType, Client, Domain, EventDispatcher, WSClient, defaultHttpInstance, type EventHandles, type Logger, type HttpInstance } from '@larksuiteoapi/node-sdk';
import { BridgeError, type Delivery, type Inbound, type Transport, type Window } from './domain.js';
import type { BridgeCore } from './core.js';
import type { Policy } from './config.js';

type ReceivedMessage = Parameters<NonNullable<EventHandles['im.message.receive_v1']>>[0];
// Do not let the SDK log payloads, auth errors, URLs, tokens or real conversation IDs.
export const quietLogger: Logger = { error() {}, warn() {}, info() {}, debug() {}, trace() {} };

export function normalizeMessage(data: ReceivedMessage, policy: Policy): Inbound | null {
  const c = policy.config;
  const m = data.message;
  const tenant = data.tenant_key;
  const user = data.sender?.sender_id?.open_id;
  if (data.app_id !== c.appId || !tenant || !user || data.sender.sender_type !== 'user' || data.sender.tenant_key && data.sender.tenant_key !== tenant || !m?.message_id || !m.chat_id || !['p2p', 'group'].includes(m.chat_type)) return null;
  // A DM quote's root_id is a message reference, not a topic. Actual thread_id
  // stays explicit; retain the legacy root fallback only for group topics.
  const window: Window = { platform: 'feishu', app: c.appId, tenant, chat: m.chat_id, kind: m.chat_type as Window['kind'], topic: m.thread_id || (m.chat_type === 'group' ? m.root_id : null) || null };
  let grant;
  try { grant = policy.authorize(window, user); } catch { return null; }
  const botMentions = m.mentions?.filter(mention => mention.id.open_id === c.botOpenId) ?? [];
  if (window.kind === 'group' && !botMentions.length && !(window.topic && grant.continuous)) return null;
  if (m.message_type !== 'text') return { window, user, messageId: m.message_id, text: '', unsupported: m.message_type };
  let content: unknown;
  try { content = JSON.parse(m.content); } catch { return { window, user, messageId: m.message_id, text: '', unsupported: '无法解析的消息' }; }
  if (!content || typeof content !== 'object' || !('text' in content) || typeof content.text !== 'string') return { window, user, messageId: m.message_id, text: '', unsupported: '非文本内容' };
  let text = content.text;
  for (const mention of botMentions) text = text.replaceAll(mention.key, '');
  return { window, user, messageId: m.message_id, text: text.trim() };
}

export interface ReplyApi {
  reply(input: { path: { message_id: string }; data: { content: string; msg_type: 'interactive'; reply_in_thread?: boolean; uuid: string } }): Promise<{ code?: number; data?: { message_id?: string } }>;
}
export class FeishuTransport implements Transport {
  constructor(private api: ReplyApi) {}
  async send(d: Delivery) {
    const response = await this.api.reply({
      path: { message_id: d.replyTo },
      data: {
        uuid: d.id,
        msg_type: 'interactive',
        ...(d.window.topic ? { reply_in_thread: true } : {}),
        content: JSON.stringify({ config: { wide_screen_mode: true }, elements: [{ tag: 'markdown', content: d.text.replace(/<at\b/giu, '＜at') }] }),
      },
    });
    if (response.code !== 0 || !response.data?.message_id) throw new BridgeError('DELIVERY_FAILED', '飞书未确认投递；保留 outbox 待重试。');
  }
}

export function createFeishuClient(appId: string, appSecret: string) {
  // Retain the SDK's response/token interceptors while bounding each API call, including token acquisition.
  // The SDK default interceptor returns the decoded body; its exported Axios type does not reflect this.
  const sdkHttp = defaultHttpInstance as unknown as HttpInstance;
  const http: HttpInstance = {
    request: options => sdkHttp.request({ ...options, timeout: 15000 }),
    get: (url, options) => sdkHttp.get(url, { ...options, timeout: 15000 }),
    delete: (url, options) => sdkHttp.delete(url, { ...options, timeout: 15000 }),
    head: (url, options) => sdkHttp.head(url, { ...options, timeout: 15000 }),
    options: (url, options) => sdkHttp.options(url, { ...options, timeout: 15000 }),
    post: (url, data, options) => sdkHttp.post(url, data, { ...options, timeout: 15000 }),
    put: (url, data, options) => sdkHttp.put(url, data, { ...options, timeout: 15000 }),
    patch: (url, data, options) => sdkHttp.patch(url, data, { ...options, timeout: 15000 }),
  };
  return new Client({ appId, appSecret, appType: AppType.SelfBuild, domain: Domain.Feishu, logger: quietLogger, httpInstance: http });
}

export class FeishuAdapter {
  private ws: WSClient;
  readonly dispatcher: EventDispatcher;
  constructor(core: BridgeCore, appSecret: string) {
    this.dispatcher = new EventDispatcher({ logger: quietLogger }).register({
      'im.message.receive_v1': data => {
        const event = normalizeMessage(data, core.policy);
        if (event) core.accept(event);
        // Returning here acknowledges durable intake without waiting for reasoning or API delivery.
      },
    });
    this.ws = new WSClient({ appId: core.policy.config.appId, appSecret, domain: Domain.Feishu, logger: quietLogger, handshakeTimeoutMs: 15000 });
  }
  async start() { await this.ws.start({ eventDispatcher: this.dispatcher }); }
  health() { return this.ws.getConnectionStatus().state; }
  close() { this.ws.close({ force: true }); }
}
