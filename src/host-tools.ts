import type { Context } from '@deepseek-ai/cordis';
import type { ToolDefinition } from '@deepseek-ai/dsh-tools';

export interface HostTool {
  name: string; description: string; parameters: Record<string, unknown>;
}
export interface HostToolResult { id: string; value: unknown; error?: string }
// The transport carries only a host-admitted schema and parsed arguments.
// Credentials, source identity and account selection never cross to the model.
export class HostTools {
  private sequence = 0;
  private pending = new Map<string, { resolve(v: unknown): void; reject(e: Error): void }>();
  constructor(private write: (frame: object) => void) {}
  install(ctx: Context, definitions: readonly HostTool[]) {
    for (const definition of definitions) {
      const tool: ToolDefinition = {
        ...definition,
        output: {
          schema: {},
          render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        execute: (args, exec) => this.call(definition.name, args, exec.signal),
      };
      ctx.tools.register(tool);
    }
  }
  async call(name: string, args: unknown, signal: AbortSignal): Promise<unknown> {
    signal.throwIfAborted();
    const id = `tool-${++this.sequence}`;
    const waiting = new Promise((resolve, reject) => { this.pending.set(id, { resolve, reject }); });
    const abort = () => this.write({ type: 'tool_cancel', id });
    signal.addEventListener('abort', abort, { once: true });
    try {
      this.write({ type: 'tool_call', id, name, arguments: args });
      // Settle only after the host confirms the subprocess has stopped.
      const result = await waiting;
      signal.throwIfAborted();
      return result;
    } finally { signal.removeEventListener('abort', abort); this.pending.delete(id); }
  }
  accept(frame: HostToolResult) {
    const call = this.pending.get(frame.id);
    if (!call) throw new Error('UNKNOWN_TOOL_RESPONSE');
    if (frame.error) call.reject(new Error('HOST_TOOL_FAILED'));
    else call.resolve(frame.value);
    this.pending.delete(frame.id);
  }
  close() {
    for (const call of this.pending.values()) call.reject(new Error('HOST_TRANSPORT_CLOSED'));
    this.pending.clear();
  }
}
