import { Context } from '@deepseek-ai/cordis';
import Agents from '@deepseek-ai/dsh-agent';
import AgentLoop from '@deepseek-ai/dsh-agent-loop';
import Llm from '@deepseek-ai/dsh-llm';
import Sessions, { canonicalHeader, headerEquals } from '@deepseek-ai/dsh-session';
import * as Persistence from '@deepseek-ai/dsh-session-persistence-jsonl';
import Projections from '@deepseek-ai/dsh-session-projection';
import SystemPrompt from '@deepseek-ai/dsh-system-prompt';
import Tools from '@deepseek-ai/dsh-tools';
import * as Executor from '@deepseek-ai/dsh-tool-executor-native';
import type { HostTools, HostTool } from './host-tools.js';

export async function createNativeHost(sessionsRoot: string, hostTools?: { bridge: HostTools; definitions: HostTool[] }, options?: { nativePlugins?: boolean }): Promise<Context> {
  const ctx = new Context();
  try {
    await ctx.plugin(Llm);
    await ctx.plugin(Sessions);
    await ctx.plugin(Projections);
    const persona = hostTools?.definitions.length || options?.nativePlugins
      ? 'You are a helpful assistant. Use only the tools explicitly provided by this host. Tool identities and permissions are bound to this conversation. Permissions are per tool: a read-only CLI or container root filesystem does not make other provided tools read-only. Use conversation_card for cards, conversation_group to create/rename groups or update announcements directly on ordinary user requests (no / prefix or extra management-model confirmation), and botfather for bot creation when provided; do not try those writes through a read-only CLI. Current tool definitions supersede old statements in conversation history about available capabilities. Read the relevant skill/help before using a CLI. A successful read does not authorize writes. Report missing permissions honestly. Never claim a tool action without its result.'
      : 'You are a helpful assistant. This development host has no filesystem or shell tools. Never claim to have executed a tool.';
    await ctx.plugin(SystemPrompt, { includeHarnessIdentity: false, includeRuntimeContext: false, personaPrefix: persona });
    await ctx.plugin(Tools);
    await ctx.plugin(Executor);
    hostTools?.bridge.install(ctx, hostTools.definitions);
    await ctx.plugin(Agents);
    ctx.on('agent/pre-step', async ({ agent }, next) => {
      const decision = await next();
      if (decision.kind !== 'enter') return decision;
      const previous = agent.session.requestHeader();
      if (!previous) return decision;
      const tools = ctx.tools.schemas(agent);
      const current = canonicalHeader({ ...previous, tools });
      const changed = !headerEquals(previous, current);
      // An old failed request can already contain the new schemas while its
      // declaration baseline remains old. An empty baseline defers every tool,
      // which DeepSeek rejects; an old nonempty baseline can retain revoked
      // tools. Let the native loop commit a new declaration series while
      // retaining the session, messages and model settings.
      const baseline = canonicalHeader({ ...previous, tools: [...agent.session.toolHistory().tools] });
      return changed || !headerEquals(baseline, current) ? { ...decision, startsRequestSeries: true } : decision;
    });
    await ctx.plugin(Persistence, { root: sessionsRoot, compression: 'none' });
    await ctx.plugin(AgentLoop, { agents: [] });
    return ctx;
  } catch (error) { await ctx.fiber.dispose(); throw error; }
}
