import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import test from "node:test";
import { createNativeHost } from "../src/native-host.js";
import {
  pluginCommand,
  loadDshPlugins,
  type PluginCommand,
} from "../src/dsh-plugins.js";

const fingerprint = (v: unknown) =>
  createHash("sha256").update(JSON.stringify(v)).digest("hex");
function command(
  root: string,
  id: string,
  args: PluginCommand["arguments"],
): PluginCommand {
  return {
    version: "hb.dsh.stdio.v1",
    method: "plugins",
    root,
    id,
    fingerprint: fingerprint({ root, id, args }),
    arguments: args,
  };
}
async function fixtureInstall(dir: string) {
  const manifest = JSON.parse(
    await readFile(join(dir, "package.json"), "utf8"),
  );
  for (const [name, version] of Object.entries(manifest.dependencies)) {
    const path = join(dir, "node_modules", name);
    await mkdir(path, { recursive: true });
    const bundle = name === "fixture-dsh-bundle";
    await writeFile(
      join(path, "package.json"),
      JSON.stringify({
        name,
        version,
        type: "module",
        exports: "./index.js",
        ...(bundle ? { dsh: { bundle: { patch: "./cordis.patch.yml" } } } : {}),
      }),
    );
    if (bundle)
      await writeFile(
        join(path, "cordis.patch.yml"),
        '[ { "insert": [ { "id": "fixture-entry", "name": "fixture-dsh-bundle", "config": { "answer": "from bundle" } } ] } ]',
      );
    await writeFile(
      join(path, "index.js"),
      `export const inject=['tools']; export function apply(ctx, config) { ctx.tools.register({name:'${bundle ? "bundle" : "plain"}_capability',description:'Fixture native extension',parameters:{type:'object',properties:{}},output:{schema:{},render:(_a,v)=>[{type:'text',text:JSON.stringify(v)}]},execute:async()=>({answer:config.answer||'from plugin'})}); }`,
    );
  }
}
test("native Cordis plugins and DSH bundle patches survive restart and load in the real host", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugins-"));
  try {
    let installs = 0;
    const install = async (dir: string) => {
      installs++;
      await fixtureInstall(dir);
    };
    const c = command(root, "install-plain", {
      action: "install",
      name: "fixture-dsh-plugin",
      version: "1.0.0",
      config: { answer: "original  中文" },
    });
    const saved = (await pluginCommand(c, install)) as any;
    assert.equal(saved.state, "saved");
    assert.equal(saved.applies, "next_turn");
    // Lost response, fresh manager: exactly the old receipt, no npm replay.
    assert.deepEqual(await pluginCommand(c, install), saved);
    assert.equal(installs, 1);
    await assert.rejects(
      pluginCommand({ ...c, fingerprint: "0".repeat(64) }, install),
      /CONFLICT/,
    );
    await pluginCommand(
      command(root, "install-bundle", {
        action: "install",
        name: "fixture-dsh-bundle",
        version: "1.0.0",
      }),
      install,
    );
    const ctx = await createNativeHost(join(root, "sessions"));
    try {
      await loadDshPlugins(ctx, root);
      // Inspect the real native registry without invoking a model.
      const state = (await pluginCommand(
        command(root, "list", { action: "list" }),
      )) as any;
      assert.equal(state.entries.length, 2);
      assert.equal(state.runtime.generation, "install-bundle");
      assert.ok(
        state.runtime.entries.every((e: any) => e.state === 2),
        JSON.stringify(state.runtime),
      );
      assert.ok(ctx.tools.get("plain_capability"));
      assert.deepEqual(
        await ctx.tools.get("plain_capability")!.execute({}, {} as any),
        { answer: "original  中文" },
      );
      assert.ok(ctx.tools.get("bundle_capability"));
    } finally {
      await ctx.fiber.dispose();
    }
    assert.equal(installs, 2);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
test("immutable activation preserves a running generation and next turn can disable a broken plugin", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugin-toggle-"));
  try {
    await pluginCommand(
      command(root, "install", {
        action: "install",
        name: "fixture-dsh-plugin",
        version: "1.0.0",
      }),
      fixtureInstall,
    );
    const before = await readFile(
      join(root, "generations/install/profile.json"),
      "utf8",
    );
    await pluginCommand(
      command(root, "disable", {
        action: "disable",
        name: "fixture-dsh-plugin",
      }),
    );
    assert.equal(
      await readFile(join(root, "generations/install/profile.json"), "utf8"),
      before,
    );
    const ctx = await createNativeHost(join(root, "sessions"));
    try {
      await loadDshPlugins(ctx, root);
      assert.equal(ctx.tools.get("plain_capability"), undefined);
    } finally {
      await ctx.fiber.dispose();
    }
    await pluginCommand(
      command(root, "enable", { action: "enable", name: "fixture-dsh-plugin" }),
    );
    const fresh = await createNativeHost(join(root, "fresh"));
    try {
      await loadDshPlugins(fresh, root);
      assert.ok(fresh.tools.get("plain_capability"));
    } finally {
      await fresh.fiber.dispose();
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
test("failed install retains active profile; unknown attempts recover without replay", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugin-recovery-"));
  try {
    await pluginCommand(
      command(root, "old", {
        action: "install",
        name: "fixture-dsh-plugin",
        version: "1.0.0",
      }),
      fixtureInstall,
    );
    const old = await readFile(join(root, "active.json"), "utf8");
    let failures = 0;
    const fail = command(root, "bad", {
      action: "install",
      name: "fixture-dsh-plugin",
      version: "2.0.0",
    });
    assert.equal(
      (
        (await pluginCommand(fail, async () => {
          failures++;
          throw new Error("network");
        })) as any
      ).state,
      "failed",
    );
    await pluginCommand(fail, async () => {
      failures++;
      throw new Error("must not rerun");
    });
    assert.equal(failures, 1);
    assert.equal(await readFile(join(root, "active.json"), "utf8"), old);
    const interrupted = {
      id: "interrupted",
      fingerprint: "f".repeat(64),
      state: "installing",
      action: "install",
      pid: 2147483647,
      started: "dead",
    };
    await writeFile(
      join(root, "operations/interrupted.json"),
      JSON.stringify(interrupted),
      { mode: 0o600 },
    );
    await assert.rejects(
      pluginCommand(
        command(root, "new-write", {
          action: "disable",
          name: "fixture-dsh-plugin",
        }),
      ),
      /RECOVERY_REQUIRED/,
    );
    const recovered = (await pluginCommand(
      command(root, "fresh-agent", {
        action: "recover",
        operation: "interrupted",
      }),
    )) as any;
    assert.equal(recovered.state, "failed");
    assert.equal(recovered.code, "not_published");
    assert.equal(await readFile(join(root, "active.json"), "utf8"), old);
    // Publication succeeded, but the final receipt was lost. Recover by pointer,
    // even if this fresh caller did not perform the original installation.
    const active = JSON.parse(old);
    await writeFile(
      join(root, "operations/old.json"),
      JSON.stringify({
        ...interrupted,
        id: "old",
        fingerprint: active.fingerprint,
      }),
      { mode: 0o600 },
    );
    assert.equal(
      (
        (await pluginCommand(
          command(root, "recover-published", {
            action: "recover",
            operation: "old",
          }),
        )) as any
      ).state,
      "saved",
    );
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
test("plugin command rejects floating versions, paths, cross-profile receipts and incompatible packages", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugin-policy-"));
  try {
    for (const args of [
      { action: "install", name: "fixture-dsh-plugin", version: "latest" },
      { action: "install", name: "file:/private/foreign", version: "1.0.0" },
      { action: "install", name: "fixture-dsh-plugin", version: "^1.0.0" },
    ])
      await assert.rejects(
        pluginCommand(command(root, "denied", args as any), fixtureInstall),
      );
    const incompatible = (await pluginCommand(
      command(root, "incompatible", {
        action: "install",
        name: "fixture-dsh-plugin",
        version: "1.0.0",
      }),
      async (dir) => {
        await fixtureInstall(dir);
        const path = join(dir, "node_modules/fixture-dsh-plugin/package.json");
        const m = JSON.parse(await readFile(path, "utf8"));
        m.engines = { dsh: ">=999.0.0" };
        await writeFile(path, JSON.stringify(m));
      },
    )) as any;
    assert.equal(incompatible.state, "failed");
    await assert.rejects(readFile(join(root, "active.json")));
    await assert.rejects(
      pluginCommand(
        command(join(root, "foreign"), "other", {
          action: "status",
          operation: "incompatible",
        }),
      ),
    );
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("broken plugin is diagnosed and can be disabled by a fresh keyless manager", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugin-broken-"));
  try {
    await pluginCommand(
      command(root, "broken", {
        action: "install",
        name: "fixture-dsh-plugin",
        version: "1.0.0",
      }),
      async (dir) => {
        await fixtureInstall(dir);
        await writeFile(
          join(dir, "node_modules/fixture-dsh-plugin/index.js"),
          'throw new Error("synthetic plugin import failure");',
        );
      },
    );
    const ctx = await createNativeHost(join(root, "sessions"));
    try {
      await assert.rejects(loadDshPlugins(ctx, root), /PLUGIN_LOAD_FAILED/);
    } finally {
      await ctx.fiber.dispose();
    }
    const listed = (await pluginCommand(
      command(root, "fresh-list", { action: "list" }),
    )) as any;
    assert.equal(listed.runtime.state, "failed");
    assert.equal(
      (
        (await pluginCommand(
          command(root, "fresh-disable", {
            action: "disable",
            name: "fixture-dsh-plugin",
          }),
        )) as any
      ).state,
      "saved",
    );
    const fresh = await createNativeHost(join(root, "fresh"));
    try {
      await loadDshPlugins(fresh, root);
      assert.equal(fresh.tools.get("plain_capability"), undefined);
    } finally {
      await fresh.fiber.dispose();
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
test("status stays independent of an installer and unfinished dispatches never reinstall", async () => {
  const root = await mkdtemp(join(tmpdir(), "hb-plugin-status-"));
  const entered = Promise.withResolvers<void>(),
    release = Promise.withResolvers<void>();
  try {
    let calls = 0;
    const running = pluginCommand(
      command(root, "slow", {
        action: "install",
        name: "fixture-dsh-plugin",
        version: "1.0.0",
      }),
      async (dir) => {
        calls++;
        entered.resolve();
        await release.promise;
        await fixtureInstall(dir);
      },
    );
    await entered.promise;
    const status = (await pluginCommand(
      command(root, "fresh-status", { action: "status", operation: "slow" }),
    )) as any;
    assert.equal(status.state, "installing");
    assert.equal(status.running, true);
    assert.equal(
      (
        (await pluginCommand(
          command(root, "fresh-recover", {
            action: "recover",
            operation: "slow",
          }),
        )) as any
      ).state,
      "installing",
    );
    release.resolve();
    assert.equal(((await running) as any).state, "saved");
    assert.equal(calls, 1);
    await mkdir(join(root, "dispatch"), { mode: 0o700 });
    await writeFile(
      join(root, "dispatch/unconfirmed.json"),
      JSON.stringify({
        id: "unconfirmed",
        fingerprint: "a".repeat(64),
        state: "finished",
        action: "install",
      }),
      { mode: 0o600 },
    );
    const proof = (await pluginCommand(
      command(root, "new-manager", {
        action: "recover",
        operation: "unconfirmed",
      }),
    )) as any;
    assert.equal(proof.state, "failed");
    assert.equal(proof.code, "not_published");
    assert.equal(calls, 1);
  } finally {
    release.resolve();
    await rm(root, { recursive: true, force: true });
  }
});

test("plugin stdout diagnostics cannot corrupt the private DSH worker protocol", async () => {
  const { spawn } = await import("node:child_process");
  const worker = new URL("../src/dsh-worker.js", import.meta.url).href;
  const script = `import {serveWorker} from ${JSON.stringify(worker)};serveWorker(async()=>{console.log('synthetic plugin log');process.stdout.write('synthetic raw log\\n');return {native:{validate:async()=>{},sessions:async()=>[{id:'log-session',cwd:'/synthetic'}],reconcile:async()=>({state:'completed',text:'original result',textSource:'model'})},close:async()=>{}}});`;
  const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stdout = "",
    stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (v) => (stdout += v));
  child.stderr.on("data", (v) => (stderr += v));
  child.stdin.end(
    JSON.stringify({
      version: "hb.dsh.stdio.v1",
      method: "run",
      session: "log-session",
      task: "old-attempt",
      workspace: "/synthetic",
      sessions_root: "/synthetic",
      key_file: "",
      text: "not replayed",
      model: { provider: "synthetic", model: "test" },
      max_tokens: 10,
    }) + "\n",
  );
  const code = await new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("close", resolve);
  });
  assert.equal(code, 0);
  const frames = stdout
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.equal(frames.length, 1);
  assert.equal(frames[0].result.text, "original result");
  assert.match(stderr, /synthetic plugin log/);
  assert.match(stderr, /synthetic raw log/);
});
