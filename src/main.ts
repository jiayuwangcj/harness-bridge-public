import { resolve, join } from 'node:path';
import type { Context } from '@deepseek-ai/cordis';
import * as DeepSeek from '@deepseek-ai/dsh-llm-deepseek-api-key';
import { loadConfig, prepareStateDir } from './config.js';
import { createNativeHost } from './native-host.js';
import * as Bridge from './plugin.js';

// Development host: the actual DSH kernel and durable sessions, without filesystem/shell tools.
// The exported plugin can also be hosted in a separately configured native DSH profile.
process.umask(0o077);
const configFile = process.env.HARNESS_BRIDGE_CONFIG;
if (!configFile || !process.env.DEEPSEEK_API_KEY || !process.env.FEISHU_APP_SECRET) {
  process.stderr.write('启动失败：需要 HARNESS_BRIDGE_CONFIG、FEISHU_APP_SECRET、DEEPSEEK_API_KEY。\n');
  process.exitCode = 1;
} else {
  let ctx: Context | undefined;
  const shutdown = async () => { await ctx?.fiber.dispose(); };
  let stopping = false;
  const signal = () => {
    if (stopping) return;
    stopping = true;
    void shutdown().then(() => { process.exitCode = 0; }, () => { process.exitCode = 1; });
  };
  process.once('SIGINT', signal);
  process.once('SIGTERM', signal);
  try {
    const config = await loadConfig(resolve(configFile));
    await prepareStateDir(config.stateDir);
    ctx = await createNativeHost(join(config.stateDir, 'dsh-home', 'sessions'));
    if (stopping) throw new Error('STARTUP_CANCELLED');
    await ctx.plugin(DeepSeek);
    await ctx.plugin(Bridge, { configFile: resolve(configFile) });
  } catch {
    process.stderr.write('启动失败：配置、原生宿主或平台未就绪；未输出凭据和上游错误正文。\n');
    await shutdown().catch(() => {});
    process.exitCode = 1;
  }
}
