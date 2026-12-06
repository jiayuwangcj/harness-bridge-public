import test from 'node:test';
import assert from 'node:assert/strict';
import type { SDKAssistantMessage } from '@anthropic-ai/claude-agent-sdk';
import { claudeProgress } from '../src/claude-progress.js';

function message(id: string, uuid: string, content: unknown[], extra: object = {}) {
  return { type: 'assistant', uuid, parent_tool_use_id: null, session_id: 'synthetic-session',
    message: { id, model: 'synthetic-model', content, stop_reason: null }, ...extra } as SDKAssistantMessage;
}
test('Claude commentary waits for tool proof, excludes reasoning, tool input, subagents and final answers', () => {
  const read = claudeProgress();
  const text = message('first', 'block-1', [{ type: 'text', text: 'Checking the configured workspace.' }]);
  assert.equal(read(text), undefined);
  assert.equal(read(text), undefined, 'duplicate block was buffered twice');
  assert.equal(read(message('child', 'child-1', [{ type: 'text', text: 'private subagent text' }], { parent_tool_use_id: 'parent' })), undefined);
  assert.equal(read(message('first', 'block-2', [{ type: 'thinking', thinking: 'private reasoning' }])), undefined);
  assert.equal(read(message('first', 'block-3', [{ type: 'tool_use', name: 'Bash', input: { command: 'private argument' } }])), 'Checking the configured workspace.');
  assert.equal(read(message('first', 'block-4', [{ type: 'tool_use', name: 'Bash', input: {} }])), undefined);
  assert.equal(read(message('final', 'block-5', [{ type: 'text', text: 'Final answer.' }])), undefined);
  assert.equal(read(message('next', 'block-6', [{ type: 'tool_use', name: 'Bash', input: {} }])), undefined, 'previous final answer leaked');
  assert.equal(read(message('aborted', 'block-7', [{ type: 'text', text: 'incomplete' }], { aborted: true })), undefined);
});
test('Claude observable commentary handles complete messages and bounds Unicode text', () => {
  const read = claudeProgress();
  const complete = message('complete', 'block-1', [{ type: 'text', text: '中'.repeat(2000) }]);
  complete.message.stop_reason = 'tool_use';
  const text = read(complete)!;
  assert.equal([...text].length, 1500);
  assert.ok(Buffer.byteLength(text) <= 6000);
  assert.equal(read(complete), undefined);
  const final = message('final', 'block-2', [{ type: 'text', text: 'Final answer.' }]);
  final.message.stop_reason = 'end_turn';
  assert.equal(read(final), undefined);
});
