import assert from 'node:assert/strict';
import { chmod, mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { loadConfig, prepareStateDir } from '../src/config.js';

test('configuration canonicalizes host workspaces, rejects loose permissions, duplicate scopes and chat paths', async () => {
  const root = await mkdtemp(join(tmpdir(), 'harness-bridge-config-'));
  const file = join(root, 'instance.json');
  const workspace = join(root, 'workspace');
  await mkdir(workspace);
  const input = { stateDir: join(root, 'state'), appId: 'fake-app', botOpenId: 'fake-bot', workspaces: { demo: workspace }, defaultModel: { provider: 'fake', model: 'fake' }, windows: [{ window: { platform: 'feishu', app: 'fake-app', tenant: 'fake-tenant', chat: 'fake-chat', kind: 'p2p', topic: null }, workspace: 'demo', users: ['fake-user'], continuous: false }] };
  const save = async (value: unknown) => { await writeFile(file, JSON.stringify(value), { mode: 0o600 }); };
  try {
    await save(input);
    assert.equal((await loadConfig(file)).workspaces.demo, workspace);
    await chmod(file, 0o644);
    await assert.rejects(() => loadConfig(file), /CONFIG_MODE/);
    await chmod(file, 0o600);
    await save({ ...input, windows: [...input.windows, ...input.windows] });
    await assert.rejects(() => loadConfig(file), /WINDOW_GRANT_DUPLICATE/);
    await save({ ...input, workspaces: { demo: '../chat-supplied-path' } });
    await assert.rejects(() => loadConfig(file), /WORKSPACE_INVALID/);
    await save({ ...input, windows: [{ ...input.windows[0], workspace: '/chat-supplied-path' }] });
    await assert.rejects(() => loadConfig(file), /WINDOW_GRANT_INVALID/);
    await prepareStateDir(input.stateDir);
    const linked = join(root, 'linked-state');
    await symlink(input.stateDir, linked);
    await assert.rejects(() => prepareStateDir(linked), /STATE_DIR_NOT_PRIVATE/);
    await chmod(input.stateDir, 0o755);
    await assert.rejects(() => prepareStateDir(input.stateDir), /STATE_DIR_NOT_PRIVATE/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test('development entrypoint fails closed without credentials and prints no environment values', () => {
  const result = spawnSync(process.execPath, ['dist/src/main.js'], { env: { PATH: process.env.PATH, PRIVATE_FAKE_SENTINEL: 'do-not-log-fake-secret' }, encoding: 'utf8', timeout: 5000 });
  assert.equal(result.status, 1);
  assert.ok(result.stderr.includes('HARNESS_BRIDGE_CONFIG'));
  assert.equal((result.stdout + result.stderr).includes('do-not-log-fake-secret'), false);
});
