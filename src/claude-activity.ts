import type { SDKMessage } from '@anthropic-ai/claude-agent-sdk';

// Native evidence only: never synthesize a timer heartbeat for a silent worker.
// The boolean crosses IPC; reasoning, tool names/arguments/results and partial
// final answers remain in the native session. This does not extend the deadline.
export function claudeActivity(session: string, clock = () => performance.now()) {
  let last = -Infinity;
  return (message: SDKMessage): boolean => {
    const m = message as SDKMessage & { isReplay?: boolean; aborted?: boolean };
    if (m.isReplay) return false;
    let active = false;
    if (m.type === 'assistant') active = !m.error && !m.aborted && !!m.message.model && !m.message.model.startsWith('<');
    if (m.type === 'user') active = Array.isArray(m.message.content) && m.message.content.some(b => b.type === 'tool_result');
    if (m.type === 'tool_progress' || m.type === 'tool_use_summary') active = true;
    if (m.type === 'system') active = m.subtype === 'compact_boundary' || m.subtype === 'thinking_tokens' || m.subtype === 'status' && (m.status === 'compacting' || m.status === 'requesting');
    if (m.type === 'stream_event') active = ['message_start', 'message_delta', 'message_stop', 'content_block_start', 'content_block_delta', 'content_block_stop'].includes(m.event.type);
    if (!active) return false;
    if (m.session_id !== session) throw new Error('SESSION_MISMATCH');
    const now = clock(); if (now - last < 1000) return false;
    last = now; return true;
  };
}
