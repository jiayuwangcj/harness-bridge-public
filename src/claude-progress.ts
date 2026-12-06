import type { SDKAssistantMessage } from '@anthropic-ai/claude-agent-sdk';

// The SDK can emit one completed content block at a time, with no stop reason.
// Hold observable text until a tool block proves this is commentary, rather
// than forwarding the final answer twice. Never expose thinking or tool input.
export function claudeProgress() {
  let messageID = '', pending = '', lastUUID = '';
  return (event: SDKAssistantMessage): string | undefined => {
    if (event.parent_tool_use_id || event.error || event.aborted || !event.message.model || event.message.model.startsWith('<')) return;
    if (event.message.id !== messageID) {
      messageID = event.message.id; pending = ''; lastUUID = '';
    }
    if (event.uuid === lastUUID) return;
    lastUUID = event.uuid;
    const blocks = event.message.content;
    const text = blocks.filter(b => b.type === 'text').map(b => b.text).join('\n');
    pending = [...(pending + (pending && text ? '\n' : '') + text)].slice(0, 1500).join('');
    if (event.message.stop_reason === 'end_turn') { pending = ''; return; }
    if (event.message.stop_reason !== 'tool_use' && !blocks.some(b => b.type === 'tool_use')) return;
    const progress = pending.trim(); pending = '';
    return progress || undefined;
  };
}
