import { join } from 'node:path';
import type { Context } from '@deepseek-ai/cordis';
import { loadConfig, prepareStateDir } from './config.js';
import { BridgeCore } from './core.js';
import { DshNativeAdapter } from './dsh.js';
import { createFeishuClient, FeishuAdapter, FeishuTransport } from './feishu.js';
import { Store } from './store.js';

export const name = 'harness-bridge';
export const inject = ['agents', 'llm', 'sessionPersistence'];
export interface PluginConfig { configFile: string }
const log = (event: string, fields: Record<string, string | number | boolean> = {}) => process.stdout.write(JSON.stringify({ event, ...fields }) + '\n');

export async function apply(ctx: Context, options: PluginConfig) {
  if (!options.configFile) throw new Error('CONFIG_FILE_REQUIRED');
  const config = await loadConfig(options.configFile);
  const secret = process.env.FEISHU_APP_SECRET;
  if (!secret) throw new Error('FEISHU_APP_SECRET_REQUIRED');
  await prepareStateDir(config.stateDir);
  const store = new Store(join(config.stateDir, 'bridge.sqlite'));
  const native = new DshNativeAdapter(ctx);
  const client = createFeishuClient(config.appId, secret);
  const core = new BridgeCore(store, native, new FeishuTransport(client.im.message), config);
  const feishu = new FeishuAdapter(core, secret);
  let tick: NodeJS.Timeout | undefined;
  let heartbeat: NodeJS.Timeout | undefined;
  let reloading = false;
  const reload = async () => {
    if (reloading) return;
    reloading = true;
    try {
      const candidate = await loadConfig(options.configFile);
      await native.validate(candidate.defaultModel);
      core.reload(candidate);
      log('config_applied');
    }
    catch { log('config_rejected'); }
    finally { reloading = false; }
  };
  const onReload = () => { void reload(); };
  const cleanup = async () => {
    if (tick) clearInterval(tick);
    if (heartbeat) clearInterval(heartbeat);
    process.off('SIGHUP', onReload);
    feishu.close();
    await core.close();
    store.close();
  };
  // Register cleanup before starting network work so a failed startup is reversible.
  ctx.effect(() => cleanup);
  await native.validate(config.defaultModel);
  await core.start();
  process.on('SIGHUP', onReload);
  tick = setInterval(() => { void core.flushDeliveries().catch(() => log('outbox_error')); }, 1000);
  heartbeat = setInterval(() => log('health', { ...core.health(), feishu: feishu.health() }), 30000);
  await feishu.start();
  log('transport_started', { feishu: feishu.health(), ...core.health() });
}
