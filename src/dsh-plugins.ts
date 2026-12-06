// Host-owned, scope-isolated plugin profiles. Installs never mutate a running
// generation. Recovery reads receipts/pointers and never replays npm or code.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { lstat, mkdir, readFile, readdir, symlink } from "node:fs/promises";
import { dirname, isAbsolute, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { Context } from "@deepseek-ai/cordis";
import * as Include from "@deepseek-ai/cordis-plugin-include";
import Loader, {
  Group,
  type EntryOptions,
} from "@deepseek-ai/cordis-plugin-loader";
import {
  composeEntries,
  evaluatePluginCompatibility,
  loadProfileDirectory,
} from "@deepseek-ai/dsh-app-boot";
import { withFileLock, writeFileAtomic } from "@deepseek-ai/dsh-atomic-write";

export const pluginVersion = "hb.dsh-plugins.v1";
const idPattern = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
const namePattern = /^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*$/;
const versionPattern =
  /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;
const anchor = fileURLToPath(new URL("../../package.json", import.meta.url));
const hostDependencies = Object.fromEntries(
  Object.entries(
    createRequire(import.meta.url)("../../package.json").dependencies as Record<
      string,
      string
    >,
  ).filter(
    ([name]) =>
      name === "@deepseek-ai/cordis" || name.startsWith("@deepseek-ai/dsh-"),
  ),
);
interface Entry {
  name: string;
  version: string;
  enabled: boolean;
  bundle: boolean;
  config: Record<string, unknown>;
}
interface Profile {
  entries: Entry[];
}
interface Active {
  id: string;
  fingerprint: string;
}
interface Receipt {
  id: string;
  fingerprint: string;
  state: "installing" | "saved" | "failed";
  action: string;
  name?: string;
  version?: string;
  pid: number;
  started: string;
  code?: string;
  applies?: string;
}
export interface PluginArguments {
  action:
    | "list"
    | "status"
    | "recover"
    | "install"
    | "enable"
    | "disable"
    | "search";
  operation?: string;
  name?: string;
  version?: string;
  config?: Record<string, unknown>;
  query?: string;
}
export interface PluginCommand {
  version: string;
  method: "plugins";
  root: string;
  id: string;
  fingerprint: string;
  arguments: PluginArguments;
}
const hash = (text: string) => createHash("sha256").update(text).digest("hex");
async function json(path: string, limit = 1 << 20): Promise<any> {
  const info = await lstat(path);
  if (!info.isFile() || info.isSymbolicLink() || info.size > limit)
    throw new Error("PLUGIN_STATE_INVALID");
  return JSON.parse(await readFile(path, "utf8"));
}
async function optional(path: string): Promise<any> {
  try {
    return await json(path);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw e;
  }
}
async function save(path: string, value: unknown) {
  await writeFileAtomic(path, JSON.stringify(value) + "\n", {
    mode: 0o600,
    dirMode: 0o700,
  });
}
async function privateRoot(root: string) {
  if (!isAbsolute(root)) throw new Error("PLUGIN_PATH");
  await mkdir(root, { recursive: true, mode: 0o700 });
  const s = await lstat(root);
  if (!s.isDirectory() || s.isSymbolicLink() || s.mode & 0o077)
    throw new Error("PLUGIN_PRIVATE");
}
async function active(root: string): Promise<Active | undefined> {
  const a = await optional(join(root, "active.json"));
  if (a && (!idPattern.test(a.id) || typeof a.fingerprint !== "string"))
    throw new Error("PLUGIN_ACTIVE_INVALID");
  return a;
}
async function profile(root: string, a?: Active): Promise<Profile> {
  if (!a) return { entries: [] };
  const p = await json(join(root, "generations", a.id, "profile.json"));
  if (!Array.isArray(p.entries) || p.entries.length > 64)
    throw new Error("PLUGIN_PROFILE_INVALID");
  return p;
}
async function started(pid: number) {
  try {
    return (await readFile(`/proc/${pid}/stat`, "utf8"))
      .split(") ")
      .at(-1)!
      .split(" ")[19]!;
  } catch {
    return "";
  }
}
async function alive(r: Receipt) {
  if (r.started) {
    return (await started(r.pid)) === r.started;
  }
  try {
    process.kill(r.pid, 0);
    return true;
  } catch {
    return false;
  }
}
function publicReceipt(r: Receipt) {
  return {
    id: r.id,
    state: r.state,
    action: r.action,
    name: r.name,
    version: r.version,
    code: r.code,
    applies: r.applies,
  };
}
async function inspectReceipt(root: string, id: string, recover: boolean) {
  if (!idPattern.test(id)) throw new Error("PLUGIN_OPERATION");
  const path = join(root, "operations", id + ".json");
  let r = (await optional(path)) as Receipt | undefined;
  if (!r) {
    const dispatch = await json(join(root, "dispatch", id + ".json"));
    if (dispatch.id !== id) throw new Error("PLUGIN_RECEIPT_INVALID");
    if (recover && dispatch.state === "finished") {
      const failed = {
        ...dispatch,
        state: "failed",
        code: "not_published",
        pid: 0,
        started: "",
      };
      await save(path, failed);
      return publicReceipt(failed);
    }
    return {
      id,
      state: "unknown",
      code: "dispatch_unconfirmed",
      recovery:
        "No installer receipt; do not automatically reinstall. Dispatch state: " +
        dispatch.state,
    };
  }
  if (r.id !== id) throw new Error("PLUGIN_RECEIPT_INVALID");
  if (r.state === "installing" && recover) {
    const a = await active(root);
    if (a?.id === r.id && a.fingerprint === r.fingerprint) {
      r.state = "saved";
      r.applies = "next_turn";
      await save(path, r);
    } else if (!(await alive(r))) {
      r.state = "failed";
      r.code = "not_published";
      await save(path, r);
    }
  }
  return {
    ...publicReceipt(r),
    ...(r.state === "installing"
      ? {
          running: await alive(r),
          recovery:
            "Use recover with this operation ID; no automatic reinstall.",
        }
      : {}),
  };
}
async function packageRun(dir: string) {
  const log = join(dir, "npm.log");
  let bytes = 0;
  const output: Buffer[] = [];
  const npm = process.env.HB_DSH_PLUGIN_NPM || "npm";
  const child = spawn(
    npm,
    [
      "install",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "--save-exact",
      "--registry=https://registry.npmjs.org/",
    ],
    {
      cwd: dir,
      env: {
        PATH: process.env.PATH,
        HOME: join(dir, "home"),
        LANG: "C.UTF-8",
        npm_config_cache: join(dirname(dirname(dir)), "npm-cache"),
        npm_config_userconfig: join(dir, "empty.npmrc"),
        npm_config_globalconfig: join(dir, "empty-global.npmrc"),
        npm_config_fetch_retries: "0",
        npm_config_fetch_timeout: "20000",
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const capture = (b: Buffer) => {
    if (bytes < 262144) {
      const part = b.subarray(0, 262144 - bytes);
      output.push(part);
      bytes += part.length;
    }
  };
  child.stdout.on("data", capture);
  child.stderr.on("data", capture);
  const timer = setTimeout(() => child.kill("SIGKILL"), 120000);
  try {
    const code = await new Promise<number | null>((resolve, reject) => {
      child.on("error", reject);
      child.on("close", resolve);
    });
    await writeFileAtomic(log, Buffer.concat(output), { mode: 0o600 });
    if (code !== 0) throw new Error("PLUGIN_INSTALL_FAILED");
  } finally {
    clearTimeout(timer);
  }
}
function validateEntry(e: Entry) {
  if (
    !namePattern.test(e.name) ||
    !versionPattern.test(e.version) ||
    typeof e.enabled !== "boolean" ||
    typeof e.bundle !== "boolean" ||
    !e.config ||
    Array.isArray(e.config) ||
    typeof e.config !== "object"
  )
    throw new Error("PLUGIN_ENTRY_INVALID");
}
export async function pluginCommand(
  c: PluginCommand,
  install = packageRun,
): Promise<unknown> {
  if (
    c.version !== "hb.dsh.stdio.v1" ||
    !idPattern.test(c.id) ||
    !/^[0-9a-f]{64}$/.test(c.fingerprint)
  )
    throw new Error("PLUGIN_COMMAND");
  await privateRoot(c.root);
  const a = c.arguments;
  if (
    !a ||
    ![
      "list",
      "status",
      "recover",
      "install",
      "enable",
      "disable",
      "search",
    ].includes(a.action)
  )
    throw new Error("PLUGIN_ACTION");
  if (a.action === "status" || a.action === "recover") {
    if (!a.operation) throw new Error("PLUGIN_OPERATION");
    return inspectReceipt(c.root, a.operation, a.action === "recover");
  }
  if (a.action === "list") {
    const current = await active(c.root),
      p = await profile(c.root, current);
    const names = await readdir(join(c.root, "operations")).catch((e) => {
      if (e.code === "ENOENT") return [] as string[];
      throw e;
    });
    const dispatched = await readdir(join(c.root, "dispatch")).catch((e) => {
      if (e.code === "ENOENT") return [] as string[];
      throw e;
    });
    const all = [
      ...new Set([...names, ...dispatched].filter((n) => n.endsWith(".json"))),
    ];
    const ordered = await Promise.all(
      all.map(async (n) => ({
        name: n,
        time: (
          await lstat(
            join(c.root, names.includes(n) ? "operations" : "dispatch", n),
          )
        ).mtimeMs,
      })),
    );
    ordered.sort((a, b) => b.time - a.time);
    const operations = await Promise.all(
      ordered
        .slice(0, 20)
        .map((n) => inspectReceipt(c.root, n.name.slice(0, -5), false)),
    );
    const runtime = await optional(join(c.root, "runtime.json"));
    return {
      version: pluginVersion,
      generation: current?.id,
      entries: p.entries.map(({ config, ...e }) => ({
        ...e,
        configured: Object.keys(config).length > 0,
      })),
      operations,
      operations_truncated: ordered.length > 20,
      runtime: runtime?.generation === current?.id ? runtime : undefined,
      install_scripts: false,
      activation: "next_turn",
    };
  }
  if (a.action === "search") return searchMarket(a.query ?? "");
  if (
    !a.name ||
    !namePattern.test(a.name) ||
    (a.config && (typeof a.config !== "object" || Array.isArray(a.config))) ||
    Buffer.byteLength(JSON.stringify(a.config ?? {})) > 65536
  )
    throw new Error("PLUGIN_ARGUMENTS");
  if (a.action === "install" && (!a.version || !versionPattern.test(a.version)))
    throw new Error("PLUGIN_EXACT_VERSION_REQUIRED");
  return withFileLock(
    join(c.root, "writer"),
    async () => {
      const receiptPath = join(c.root, "operations", c.id + ".json");
      const old = await optional(receiptPath);
      if (old) {
        if (old.fingerprint !== c.fingerprint)
          throw new Error("PLUGIN_OPERATION_CONFLICT");
        return inspectReceipt(c.root, c.id, false);
      }
      const opNames = await readdir(join(c.root, "operations")).catch((e) => {
        if (e.code === "ENOENT") return [] as string[];
        throw e;
      });
      for (const n of opNames.filter((n) => n.endsWith(".json"))) {
        const r = await json(join(c.root, "operations", n));
        if (r.state === "installing")
          throw new Error("PLUGIN_RECOVERY_REQUIRED");
      }
      const current = await active(c.root),
        p = await profile(c.root, current);
      p.entries.forEach(validateEntry);
      const entry = p.entries.find((e) => e.name === a.name);
      if (a.action !== "install" && !entry)
        throw new Error("PLUGIN_NOT_INSTALLED");
      const r: Receipt = {
        id: c.id,
        fingerprint: c.fingerprint,
        state: "installing",
        action: a.action,
        name: a.name,
        version: a.version,
        pid: process.pid,
        started: await started(process.pid),
      };
      await save(receiptPath, r);
      try {
        const generation = join(c.root, "generations", c.id);
        await mkdir(generation, { recursive: true, mode: 0o700 });
        if (a.action === "install") {
          if (Object.hasOwn(hostDependencies, a.name!))
            throw new Error("PLUGIN_CORE_PACKAGE");
          if (entry) {
            entry.version = a.version!;
            entry.config = a.config ?? entry.config;
            entry.enabled = true;
          } else {
            if (p.entries.length >= 64) throw new Error("PLUGIN_LIMIT");
            p.entries.push({
              name: a.name!,
              version: a.version!,
              config: a.config ?? {},
              bundle: false,
              enabled: true,
            });
          }
          await save(join(generation, "package.json"), {
            name: "hb-private-dsh-profile",
            private: true,
            type: "module",
            dependencies: {
              ...hostDependencies,
              ...Object.fromEntries(p.entries.map((e) => [e.name, e.version])),
            },
          });
          await install(generation);
          for (const e of p.entries) {
            const m = await json(
              join(generation, "node_modules", e.name, "package.json"),
            );
            if (m.name !== e.name || m.version !== e.version)
              throw new Error("PLUGIN_VERSION_MISMATCH");
            if (evaluatePluginCompatibility(m))
              throw new Error("PLUGIN_INCOMPATIBLE");
            e.bundle = !!m.dsh?.bundle;
          }
        } else {
          entry!.enabled = a.action === "enable";
          if (a.config) entry!.config = a.config;
          const original = join(c.root, "generations", current!.id);
          await symlink(
            join(original, "node_modules"),
            join(generation, "node_modules"),
            "dir",
          );
        }
        if (
          p.entries.some((e) => e.bundle && Object.keys(e.config).length > 0)
        ) {
          throw new Error("PLUGIN_BUNDLE_CONFIG_UNSUPPORTED");
        }
        const manifest = {
          name: "hb-private-dsh-profile",
          private: true,
          type: "module",
          dependencies: {
            ...hostDependencies,
            ...Object.fromEntries(p.entries.map((e) => [e.name, e.version])),
          },
          dsh: {
            profile: {
              bundles: p.entries
                .filter((e) => e.bundle && e.enabled)
                .map((e) => e.name),
            },
          },
        };
        await save(join(generation, "package.json"), manifest);
        await save(join(generation, "profile.json"), p);
        // Validate bundle metadata and patch grammar without evaluating plugin JavaScript.
        const native = loadProfileDirectory("hb", generation, anchor);
        if (native.skippedBundles.length)
          throw new Error("PLUGIN_BUNDLE_INCOMPATIBLE");
        composeEntries(native.layers.map((l) => l.patches));
        await save(join(c.root, "active.json"), {
          id: c.id,
          fingerprint: c.fingerprint,
        });
        r.state = "saved";
        r.applies = "next_turn";
        await save(receiptPath, r);
        return publicReceipt(r);
      } catch (error) {
        // A lost receipt write after publication is reconciled from the exact pointer.
        const latest = await active(c.root);
        r.state =
          latest?.id === c.id && latest.fingerprint === c.fingerprint
            ? "saved"
            : "failed";
        const safeCodes = new Set([
          "PLUGIN_INSTALL_FAILED",
          "PLUGIN_INCOMPATIBLE",
          "PLUGIN_VERSION_MISMATCH",
          "PLUGIN_CORE_PACKAGE",
          "PLUGIN_BUNDLE_CONFIG_UNSUPPORTED",
          "PLUGIN_BUNDLE_INCOMPATIBLE",
          "PLUGIN_LIMIT",
        ]);
        r.code =
          r.state === "failed"
            ? error instanceof Error && safeCodes.has(error.message)
              ? error.message
              : "install_or_validation_failed"
            : undefined;
        r.applies = r.state === "saved" ? "next_turn" : undefined;
        await save(receiptPath, r);
        return publicReceipt(r);
      }
    },
    { waitMs: 50 },
  );
}
export async function loadDshPlugins(ctx: Context, root: string) {
  await privateRoot(root);
  const current = await active(root);
  if (!current) return;
  const p = await profile(root, current);
  p.entries.forEach(validateEntry);
  try {
    const generation = join(root, "generations", current.id);
    const native = loadProfileDirectory("hb", generation, anchor);
    if (native.skippedBundles.length) throw new Error("PLUGIN_BUNDLE_INVALID");
    const entries = composeEntries(native.layers.map((l) => l.patches));
    for (const e of p.entries.filter((e) => !e.bundle && e.enabled))
      entries.push({
        id: "hb-" + hash(e.name).slice(0, 24),
        name: e.name,
        config: e.config,
      });
    const require = createRequire(join(generation, "package.json"));
    // Use the official Loader for injection, config schemas and lifecycle. Resolve
    // modules in this immutable generation, never in a chat-selected directory.
    await ctx.plugin(Loader, { baseUrl: pathToFileURL(generation + "/").href });
    ctx.loader.builtins.group = Group;
    ctx.loader.builtins.include = Include;
    const prepare = async (rows: EntryOptions[]) => {
      for (const e of rows) {
        if (e.disabled === true) continue;
        if (e.name === "cordis:group") {
          await prepare(e.config ?? []);
          continue;
        }
        if (e.name.startsWith("cordis:")) continue;
        const key = "hb-" + hash(e.name).slice(0, 24);
        ctx.loader.builtins[key] = await import(
          pathToFileURL(require.resolve(e.name)).href
        );
        e.name = "cordis:" + key;
      }
    };
    await prepare(entries);
    await ctx.loader.root.update(entries);
    await ctx.loader.await();
    const rows = [...ctx.loader.entries()].map((e) => ({
      id: e.id,
      state: e.fiber?.state ?? 0,
      status: [
        "pending",
        "loading",
        "active",
        "failed",
        "disposed",
        "unloading",
      ][e.fiber?.state ?? 0],
      disabled: e.disabled,
    }));
    await save(join(root, "runtime.json"), {
      generation: current.id,
      updated: new Date().toISOString(),
      entries: rows,
    });
  } catch {
    await save(join(root, "runtime.json"), {
      generation: current.id,
      updated: new Date().toISOString(),
      state: "failed",
      code: "plugin_load_failed",
      recovery:
        "Disable the plugin with the independent plugins management endpoint.",
    });
    throw new Error("PLUGIN_LOAD_FAILED");
  }
}
async function searchMarket(query: string) {
  if (query.length > 200) throw new Error("PLUGIN_QUERY");
  const response = await fetch(
    "https://cdn.jsdelivr.net/npm/dsh-plugin-catalog/index.json",
    { signal: AbortSignal.timeout(15000) },
  );
  if (!response.ok) throw new Error("PLUGIN_MARKET_UNAVAILABLE");
  const reader = response.body!.getReader();
  let length = 0;
  const chunks: Uint8Array[] = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    length += value.length;
    if (length > 4 << 20) {
      await reader.cancel();
      throw new Error("PLUGIN_MARKET_SIZE");
    }
    chunks.push(value);
  }
  const catalog = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (catalog.format !== 1 || !Array.isArray(catalog.plugins))
    throw new Error("PLUGIN_MARKET_FORMAT");
  const words = query.toLowerCase().split(/\s+/).filter(Boolean);
  const hits = catalog.plugins
    .filter((p: any) =>
      words.every((w) =>
        JSON.stringify([p.name, p.title, p.description, p.metadata?.keywords])
          .toLowerCase()
          .includes(w),
      ),
    )
    .slice(0, 10)
    .map((p: any) => ({
      name: p.name,
      title: p.title,
      description: p.description,
      versions: p.versions?.slice(-5),
    }));
  return {
    source: "dsh-plugin-catalog",
    format: 1,
    items: hits,
    install_requires_exact_npm_version: true,
  };
}
