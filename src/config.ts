import { mkdir, readFile, realpath, stat } from 'node:fs/promises';
import { isAbsolute, resolve } from 'node:path';
import { BridgeError, type Model, type Window, windowKey } from './domain.js';

export interface WindowGrant { window: Window; workspace: string; users: string[]; continuous: boolean }
export interface Config {
  stateDir: string;
  appId: string;
  botOpenId: string;
  workspaces: Record<string, string>;
  windows: WindowGrant[];
  defaultModel: Model;
}

export async function loadConfig(file: string): Promise<Config> {
  const mode = (await stat(file)).mode;
  if (process.platform !== 'win32' && (mode & 0o077) !== 0) throw new BridgeError('CONFIG_MODE', '实例配置须仅限属主读取（chmod 600）。');
  const raw: unknown = JSON.parse(await readFile(file, 'utf8'));
  if (!raw || typeof raw !== 'object') throw new Error('CONFIG_INVALID');
  const c = raw as Config;
  if (typeof c.stateDir !== 'string' || !isAbsolute(c.stateDir) || typeof c.appId !== 'string' || !c.appId || typeof c.botOpenId !== 'string' || !c.botOpenId || !c.workspaces || typeof c.workspaces !== 'object' || Array.isArray(c.workspaces) || !Array.isArray(c.windows) || typeof c.defaultModel?.provider !== 'string' || !c.defaultModel.provider || typeof c.defaultModel.model !== 'string' || !c.defaultModel.model || c.defaultModel.reasoningEffort !== undefined && typeof c.defaultModel.reasoningEffort !== 'string') throw new Error('CONFIG_INVALID');
  const canonical: Record<string, string> = {};
  for (const [id, path] of Object.entries(c.workspaces)) {
    if (!/^[a-zA-Z0-9_-]+$/.test(id) || typeof path !== 'string' || !isAbsolute(path)) throw new Error('WORKSPACE_INVALID');
    canonical[id] = await realpath(path);
    if (!(await stat(canonical[id]!)).isDirectory()) throw new Error('WORKSPACE_INVALID');
  }
  const seen = new Set<string>();
  for (const g of c.windows) {
    const w = g.window;
    if (!w || w.platform !== 'feishu' || w.app !== c.appId || typeof w.tenant !== 'string' || !w.tenant || typeof w.chat !== 'string' || !w.chat || !['p2p', 'group'].includes(w.kind) || !(w.topic === null || typeof w.topic === 'string' && w.topic.length > 0) || !canonical[g.workspace] || !Array.isArray(g.users) || !g.users.length || g.users.some(u => typeof u !== 'string' || !u) || typeof g.continuous !== 'boolean') throw new Error('WINDOW_GRANT_INVALID');
    if (seen.has(windowKey(w))) throw new Error('WINDOW_GRANT_DUPLICATE');
    seen.add(windowKey(w));
  }
  return { ...c, workspaces: canonical };
}

export async function prepareStateDir(path: string) {
  await mkdir(path, { recursive: true, mode: 0o700 });
  if (await realpath(path) !== resolve(path) || (await stat(path)).mode & 0o077) throw new Error('STATE_DIR_NOT_PRIVATE');
}

export class Policy {
  constructor(public config: Config) {}
  authorize(w: Window, user: string): WindowGrant {
    const grant = this.config.windows.find(g => windowKey(g.window) === windowKey(w) && g.users.includes(user));
    if (!grant) throw new BridgeError('UNAUTHORIZED', '未授权，未入队。');
    return grant;
  }
}
