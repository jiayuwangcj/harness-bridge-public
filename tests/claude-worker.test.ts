import { nativeFailure } from '../src/native-errors.js';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer, type ServerResponse } from 'node:http';
import { mkdtemp, mkdir, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline';
import { claudeWorkerVersion as version, claudeOutcome, reportedClaudeEffort, supportsNativeCPU, type ClaudeRun, type ClaudeRuntime } from '../src/claude-worker.js';
import { readClaudeTranscript } from '../src/claude-context.js';
import type { SDKResultMessage } from '@anthropic-ai/claude-agent-sdk';

function stream(res: ServerResponse, content: unknown[], stop = 'end_turn', inputTokens = 17) {
  res.writeHead(200, { 'content-type': 'text/event-stream' });
  const send = (type: string, value: object) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...value })}\n\n`);
  send('message_start', { message: { id: 'msg_fake_' + randomUUID(), type: 'message', role: 'assistant', model: 'synthetic-model', content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: inputTokens, output_tokens: 0 } } });
  content.forEach((block: any, index) => {
    send('content_block_start', { index, content_block: block.type === 'text' ? { type: 'text', text: '' } : { ...block, input: {} } });
    send('content_block_delta', { index, delta: block.type === 'text' ? { type: 'text_delta', text: block.text } : { type: 'input_json_delta', partial_json: JSON.stringify(block.input) } });
    send('content_block_stop', { index });
  });
  send('message_delta', { delta: { stop_reason: stop, stop_sequence: null }, usage: { output_tokens: 5 } }); send('message_stop', {}); res.end();
}
async function fixture(t: any, mode: 'tools' | 'cancel' | 'plain' | 'parallel' | 'compact' | 'compact-manual' | 'context-error' | 'streaming' = 'plain', runtime: ClaudeRuntime = 'native') {
  const root = await mkdtemp(join(tmpdir(), 'hb-claude-test-')); const workspace = join(root, 'workspace'); await mkdir(workspace, { mode: 0o700 });
  let requests = 0, toolName = '', sawResume = false, compactRequests = 0;
  const parallel: ServerResponse[] = [];
  let seen!: () => void; const started = new Promise<void>(r => { seen = r; });
  const server = createServer(async (req, res) => {
    let raw = ''; for await (const chunk of req) raw += chunk;
    const body = raw ? JSON.parse(raw) : {};
    if (!req.url?.split('?')[0]?.endsWith('/messages')) { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ input_tokens: 10 })); return; }
    assert.equal(body.model, 'synthetic-model');
    assert.equal(req.headers.authorization, 'Bearer fake-test-key');
    requests++; seen();
    if(mode==='streaming') {
      res.writeHead(200,{'content-type':'text/event-stream'});
      const send=(type:string,value:object)=>res.write(`event: ${type}\ndata: ${JSON.stringify({type,...value})}\n\n`);
      send('message_start',{message:{id:'msg_streaming',type:'message',role:'assistant',model:'synthetic-model',content:[],stop_reason:null,stop_sequence:null,usage:{input_tokens:17,output_tokens:0}}});
      send('content_block_start',{index:0,content_block:{type:'text',text:''}});
      send('content_block_delta',{index:0,delta:{type:'text_delta',text:'Synthetic final '}});
      await new Promise(r=>setTimeout(r,1200));
      send('content_block_delta',{index:0,delta:{type:'text_delta',text:'answer.'}});
      send('content_block_stop',{index:0});
      send('message_delta',{delta:{stop_reason:'end_turn',stop_sequence:null},usage:{output_tokens:5}});
      send('message_stop',{});res.end();return;
    }
    if (mode === 'context-error') {
      res.writeHead(400, {'content-type':'application/json'});
      res.end(JSON.stringify({type:'error',error:{type:'invalid_request_error',message:"This model's maximum context length is 128000 tokens; private upstream diagnostic"}})); return;
    }
    if (mode === 'compact' || mode === 'compact-manual') {
      if (requests === 1) {
        stream(res, [{ type: 'tool_use', id: 'toolu_precompact', name: 'Bash', input: { command: 'pwd', description: 'Read synthetic directory once.' } }], 'tool_use');
      } else if (requests === 2) {
        // A completed earlier turn can be summarized on resume. The newer
        // runtime protects the current turn from reactive compaction.
        stream(res, [{ type: 'text', text: 'synthetic previous answer' }], 'end_turn', mode === 'compact-manual' ? 1020498 : 800000);
      } else if (requests === 3) {
        assert.match(JSON.stringify(body.messages.filter((m: any) => m.role === 'user').at(-1)), /summar|compact/i, 'runtime continued inference above the configured window instead of compacting');
        compactRequests++;
        if (mode === 'compact-manual') {
          assert.ok(body.max_tokens <= 8192, 'summary reserved the same oversized output budget as the failed turn');
          assert.ok(1020498 + body.max_tokens < 1048576, 'summary cannot fit the provider context window');
        }
        stream(res, [{ type: 'text', text: 'Synthetic summary: directory read completed; continue without rerunning it.' }]);
      } else {
        if (mode === 'compact-manual') {
          assert.equal(body.max_tokens, 32000, 'maintenance output cap leaked into the next engineering turn');
          assert.ok(body.tools?.some((tool: any) => tool.name === 'Bash'), 'maintenance disabled tools in the next engineering turn');
        }
        stream(res, [{ type: 'text', text: 'synthetic answer' }]);
      }
      return;
    }
    if (mode === 'cancel') { req.on('close', () => res.end()); return; }
    if (mode === 'parallel') {
      const scopes = new Set([...JSON.stringify(body.messages).matchAll(/synthetic-scope-[0-4]/g)].map(v => v[0]));
      assert.equal(scopes.size, 1, 'another directory history entered this request');
      parallel.push(res);
      // All five native sessions must reach inference together before any
      // finishes. A serialized worker or shared session will time out.
      if (parallel.length === 5) for (const response of parallel) stream(response, [{ type: 'text', text: 'synthetic independent answer' }]);
      return;
    }
    toolName = body.tools?.find((v: any) => v.name.includes('synthetic_read'))?.name ?? '';
    const hadToolResult = body.messages.some((m: any) => Array.isArray(m.content) && m.content.some((v: any) => v.type === 'tool_result'));
    sawResume ||= body.messages.length > 1;
    if (mode === 'tools' && !hadToolResult) { assert.ok(toolName); stream(res, [{ type: 'text', text: 'Checking the synthetic workspace.' }, { type: 'tool_use', id: 'toolu_builtin', name: 'Bash', input: { command: 'pwd', description: 'Read synthetic working directory.' } }, { type: 'tool_use', id: 'toolu_fake', name: toolName, input: { value: 'hello' } }], 'tool_use'); }
    else {
      if (mode === 'tools') { const native = body.messages.flatMap((m: any) => Array.isArray(m.content) ? m.content : []).find((v: any) => v.type === 'tool_result' && v.tool_use_id === 'toolu_builtin'); assert.ok(JSON.stringify(native).includes(workspace)); }
      stream(res, [{ type: 'text', text: 'synthetic answer' }]);
    }
  });
  await new Promise<void>(r => server.listen(0, '127.0.0.1', r));
  t.after(() => { server.closeAllConnections(); server.close(); });
  async function run(resume = false, session: string = randomUUID(), selectedWorkspace = workspace, operation?: 'compact', activity=true) {
    await mkdir(selectedWorkspace, { recursive: true, mode: 0o700 });
    const child = spawn(process.execPath, [resolve('dist/src/claude-worker.js')], { stdio: ['pipe', 'pipe', 'pipe'], env: { ...process.env,
      ANTHROPIC_BASE_URL: `http://127.0.0.1:${(server.address() as any).port}`, ANTHROPIC_AUTH_TOKEN: 'fake-test-key',
      ANTHROPIC_API_KEY: '', CLAUDE_CODE_OAUTH_TOKEN: '', ANTHROPIC_MODEL: 'synthetic-model',
      ANTHROPIC_DEFAULT_OPUS_MODEL: 'synthetic-model', ANTHROPIC_DEFAULT_SONNET_MODEL: 'synthetic-model', ANTHROPIC_DEFAULT_HAIKU_MODEL: 'synthetic-model',
      CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1', CLAUDE_CODE_SKIP_MODEL_VALIDATION: '1',
      ...((mode === 'compact' || mode === 'compact-manual') ? { CLAUDE_CODE_AUTO_COMPACT_WINDOW: '786432' } : {}),
    } });
    t.after(() => child.kill('SIGKILL'));
    const stderr: Buffer[] = []; child.stderr.on('data', b => stderr.push(b));
    const command: ClaudeRun = { version, method: 'run', activity, runtime, task: 'fake-task-' + randomUUID(), attempt: 'fake-attempt', fingerprint: 'fake-fingerprint', session, run: randomUUID(), resume, workspace: selectedWorkspace,
      native_home: join(root, 'native'), evidence: join(root, randomUUID() + '.json'), model: mode === 'compact' || mode === 'compact-manual' ? 'synthetic-model[1m]' : 'synthetic-model',
      // Give the native fixed-prefix guard enough observable history to see
      // that compaction can help: an 800K usage report on a tiny prompt would
      // imply an uncompressible hidden system prefix, which 2.1.237 rejects.
      text: operation === 'compact' ? '/compact' : mode === 'parallel' ? 'synthetic-scope-' + selectedWorkspace.slice(-1) : 'synthetic prompt' + (mode === 'compact' || mode === 'compact-manual' ? '\n' + 'Synthetic original context. '.repeat(8000) : ''),
      ...(operation ? { operation } : {}),
      tools: mode === 'tools' ? [{ name: 'synthetic_read', description: 'Synthetic read.', parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'], additionalProperties: false } }] : [] };
    const frames: any[] = []; let toolCalls = 0;
    const done = new Promise<any>((ok, fail) => {
      const timer = setTimeout(() => { child.kill('SIGKILL'); fail(new Error('native timeout')); }, 20000);
      child.on('error', fail); child.on('exit', code => { if (!frames.some(f => f.type === 'result')) { clearTimeout(timer); fail(new Error('native exit ' + code + ': ' + Buffer.concat(stderr).toString())); } });
      createInterface({ input: child.stdout }).on('line', line => {
        const f = JSON.parse(line); frames.push(f);
        if (f.type === 'tool_call') { toolCalls++; child.stdin.write(JSON.stringify({ version, method: 'tool_result', id: f.id, value: { synthetic: true } }) + '\n'); }
        if (f.type === 'result') { clearTimeout(timer); ok(f.evidence); }
        if (f.type === 'error') { clearTimeout(timer); fail(new Error(f.code)); }
      });
    });
    child.stdin.write(JSON.stringify(command) + '\n');
    if (mode === 'cancel') { await started; child.stdin.write(JSON.stringify({ version, method: 'control', id: 'fake-cancel', kind: 'cancel' }) + '\n'); }
    const evidence = await done;
    assert.deepEqual(JSON.parse(await readFile(command.evidence, 'utf8')), evidence);
    assert.equal(evidence.run, command.run); assert.equal(evidence.session, session);
    return { evidence, command, frames, toolCalls };
  }
  return { run, workspace, counts: () => ({ requests, sawResume, compactRequests }) };
}

const runtimes: ClaudeRuntime[] = process.env.HB_CLAUDE_TEST_RUNTIME === 'node' ? ['node'] : ['native', 'node'];
for (const runtime of runtimes) {
test(runtime + ': manual compact fits an already overfull session and does not rerun its tools', { timeout: 30000 }, async t => {
  const f = await fixture(t, 'compact-manual', runtime);
  const first = await f.run();
  const r = await f.run(true, first.command.session, f.workspace, 'compact');
  assert.equal(r.evidence.outcome.state, 'succeeded');
  assert.equal(r.evidence.outcome.result.output_source, 'system');
  assert.match(r.evidence.outcome.result.output.text, /压缩完成/);
  assert.equal(r.command.session, first.command.session);
  assert.equal(f.counts().compactRequests, 1);
  let records: any[] = [];
  for (let attempt = 0; attempt < 60; attempt++) {
    records = await readClaudeTranscript(r.command.native_home, r.command.session, r.command.workspace) as any[];
    if (records.some(row => row.subtype === 'compact_boundary')) break;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  assert.ok(records.some(row => row.subtype === 'compact_boundary'));
  assert.equal(records.flatMap(row => Array.isArray(row.message?.content) ? row.message.content : []).filter(part => part.type === 'tool_use' && part.id === 'toolu_precompact').length, 1);
  const continued = await f.run(true, r.command.session);
  assert.equal(continued.evidence.outcome.state, 'succeeded');
  assert.equal(continued.evidence.outcome.result.output.text, 'synthetic answer');
});
test(runtime + ': explicit auto-compact window compacts before the next step and preserves the native session history', { timeout: 30000 }, async t => {
  const f = await fixture(t, 'compact', runtime);
  const first = await f.run();
  assert.equal(first.evidence.outcome.state, 'succeeded');
  const r = await f.run(true, first.command.session);
  assert.equal(r.evidence.outcome.state, 'succeeded');
  assert.equal(r.evidence.outcome.result.output.text, 'synthetic answer');
  assert.equal(f.counts().compactRequests, 1);
  let records: any[] = [];
  // The SDK result and its transcript writer have independent flush timing.
  // Read the durable boundary rather than assuming result stdout flushed it.
  for (let attempt = 0; attempt < 60; attempt++) {
    records = await readClaudeTranscript(r.command.native_home, r.command.session, r.command.workspace) as any[];
    if (records.some(row => row.type === 'system' && row.subtype === 'compact_boundary')) break;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  assert.ok(records.some(row => row.type === 'system' && row.subtype === 'compact_boundary'));
  assert.ok(JSON.stringify(records).includes('synthetic prompt'), 'compaction erased the original user history');
  const uses = records.flatMap(row => row.message?.content instanceof Array ? row.message.content : []).filter(part => part.type === 'tool_use' && part.id === 'toolu_precompact');
  assert.equal(uses.length, 1, 'compaction reran the old command');
});
test(runtime + ': five directories reach inference concurrently with independent native histories', { timeout: 30000 }, async t => {
  const f = await fixture(t, 'parallel', runtime);
  const results = await Promise.all(Array.from({ length: 5 }, (_, i) => f.run(false, randomUUID(), join(f.workspace, 'directory-' + i))));
  assert.equal(f.counts().requests, 5);
  assert.equal(new Set(results.map(r => r.evidence.session)).size, 5);
  assert.equal(new Set(results.map(r => r.evidence.workspace)).size, 5);
  for (const r of results) {
    assert.equal(r.evidence.outcome.state, 'succeeded');
    assert.equal(r.evidence.outcome.result.output.text, 'synthetic independent answer');
  }
});
test(runtime + ': pinned Claude SDK executes host tools, persists proof before stdout, resumes only its native session', { timeout: 45000 }, async t => {
  const f = await fixture(t, 'tools', runtime); const first = await f.run();
  assert.equal(first.evidence.outcome.state, 'succeeded'); assert.equal(first.toolCalls, 1);
  assert.ok(first.frames.some(f=>f.type==='activity'));
  for(const frame of first.frames.filter(f=>f.type==='activity')) assert.deepEqual(Object.keys(frame).sort(),['type','version']);
  assert.equal(first.evidence.outcome.result.model, 'synthetic-model');
  assert.equal(first.evidence.outcome.result.output_source, 'model');
  assert.ok(first.evidence.outcome.result.usage.inputTokens >= 17);
  assert.ok(!JSON.stringify(first.evidence.outcome.result.usage).includes("costUSD"));
  assert.ok(!JSON.stringify(first.evidence.outcome.result.usage).includes("firstParty"));
  assert.ok(first.frames.some(f => f.type === 'model' && f.model === 'synthetic-model'));
  assert.deepEqual(first.frames.filter(f => f.type === 'progress').map(f => f.text), ['Checking the synthetic workspace.']);
  assert.ok(first.frames.findIndex(f => f.type === 'progress') < first.frames.findIndex(f => f.type === 'result'));
  // A new, keyless worker reads the SDK's persisted conversation. Neither the
  // CLI nor an old/query agent is involved, even with the API offline.
  const before = f.counts().requests;
  const exportPath = join(first.command.native_home, 'export-proof.json');
  const child = spawn(process.execPath, [resolve('dist/src/claude-worker.js')], { stdio: ['pipe', 'pipe', 'pipe'], env: {
    PATH: process.env.PATH, HOME: process.env.HOME, CLAUDE_CONFIG_DIR: first.command.native_home,
  } });
  t.after(() => child.kill('SIGKILL'));
  const output = await new Promise<string>((ok, fail) => {
    let text = ''; const timer = setTimeout(() => {child.kill('SIGKILL');fail(new Error('export timeout'));}, 10000);
    child.stdout.on('data', b => text += b);
    child.on('error', fail);child.on('exit', () => {clearTimeout(timer);ok(text);});
    child.stdin.end(JSON.stringify({ version, method: 'context', runtime, session: first.command.session, workspace:first.command.workspace,workspace_id:'fake-workspace',native_home:first.command.native_home,evidence:exportPath,fingerprint:'fake-export' })+'\n');
  });
  assert.equal(JSON.parse(output).type, 'context');
  const proof = JSON.parse(await readFile(exportPath,'utf8'));
  assert.equal(proof.fingerprint,'fake-export');
  const messages = JSON.stringify(proof.snapshot.records);
  assert.ok(messages.includes('synthetic prompt') && messages.includes('synthetic answer'));
  assert.ok(messages.includes('toolu_fake') && messages.includes('toolu_builtin'));
  assert.equal(f.counts().requests, before, 'export started inference');
  const second = await f.run(true, first.command.session);
  assert.equal(second.evidence.outcome.state, 'succeeded'); assert.notEqual(second.command.run, first.command.run);
  assert.equal(second.toolCalls, 0); assert.ok(f.counts().sawResume);
});
test(runtime + ': native interrupt produces terminal cancellation proof without a second model request', { timeout: 30000 }, async t => {
  const f = await fixture(t, 'cancel', runtime); const r = await f.run();
  assert.equal(r.evidence.outcome.state, 'cancelled');
  assert.ok(r.frames.some(f => f.type === 'control' && f.ok)); assert.equal(f.counts().requests, 1);
});
}
test('success subtype with native is_error is a failure and never a model reply', () => {
  const c = { task: 'task', attempt: 'attempt', fingerprint: 'fp', workspace: '/fake', session: 'session', run: 'run' } as ClaudeRun;
  const e = claudeOutcome(c, { subtype: 'success', is_error: true, result: 'private diagnostic', modelUsage: {} } as SDKResultMessage, false);
  assert.equal(e.outcome.state, 'failed'); assert.equal(e.outcome.result.output_source, 'system');
  assert.ok(!JSON.stringify(e).includes('private diagnostic'));
});

test('context limit diagnostics give compact guidance without leaking the upstream error', () => {
  const c = { task: 'task', attempt: 'attempt', fingerprint: 'fp', workspace: '/fake', session: 'session', run: 'run' } as ClaudeRun;
  const e = claudeOutcome(c, { subtype: 'success', is_error: true, result: 'API Error 400: maximum context length is exceeded. private request identity', modelUsage: {} } as SDKResultMessage, false);
  assert.equal(e.outcome.result.error_code, 'claude_context_limit');
  assert.match(e.outcome.result.output.text, /\/compact/);
  assert.ok(!JSON.stringify(e).includes('private request identity'));
});

test('native CPU preflight rejects non-AVX virtual CPUs before offering execution', () => {
  assert.equal(supportsNativeCPU('linux', 'x64', 'flags: sse sse2'), false);
  assert.equal(supportsNativeCPU('linux', 'x64', 'flags: sse avx2'), true);
  assert.equal(supportsNativeCPU('linux', 'arm64', ''), true);
});

test('Claude effort evidence comes only from the native applied field, never an inferred request/default', () => {
  assert.equal(reportedClaudeEffort({ type: 'system', subtype: 'init', effort: 'high' }), 'high');
  for (const value of [{ type: 'system', subtype: 'init', effort: null }, { type: 'system', subtype: 'init' }, { type: 'assistant', effort: 'max' }, { type: 'system', subtype: 'init', effort: 'unknown' }, { requested_effort: 'max' }]) assert.equal(reportedClaudeEffort(value), undefined);
});

for (const runtime of ['native','node'] as const) {
 test(runtime+': upstream context rejection terminates with accurate durable diagnosis', {timeout:30000}, async t=>{
  if(runtime==='native' && !supportsNativeCPU()){t.skip('native binary needs supported CPU');return}
  const f=await fixture(t,'context-error',runtime);const r=await f.run();
  assert.equal(r.evidence.outcome.state,'failed');
  assert.equal(r.evidence.outcome.result.error_code,'claude_context_limit');
  assert.ok(r.frames.some((f:any)=>f.type==='diagnostic' && f.code==='provider_context_limit'),'native failure was hidden until final result');
  assert.ok(!JSON.stringify(r.frames).includes('private upstream diagnostic'));
  assert.equal(r.toolCalls,0);
  const saved=JSON.parse(await readFile(r.command.evidence,'utf8'));
  assert.deepEqual(saved,r.evidence);
 });
}

test('native diagnostic categories redact provider content and distinguish causes',()=>{
 for(const [message,code] of [
  ['context_length_exceeded','provider_context_limit'],['prompt is too long','provider_context_limit'],
  ['insufficient_balance','provider_balance_insufficient'],['authentication_failed','provider_authentication_failed'],
  ['rate_limit','provider_rate_limited'],['model_not_found','provider_model_unavailable'],['arbitrary exception','provider_native_error']]){
   const result=nativeFailure(message+' private-secret');assert.equal(result.code,code);assert.ok(!JSON.stringify(result).includes('private-secret'));
 }
});

for(const runtime of ['native','node'] as const){
 test(runtime+': streaming final output supplies activity without publishing partial text',{timeout:30000},async t=>{
  if(runtime==='native'&&!supportsNativeCPU()){t.skip('native binary needs supported CPU');return}
  const f=await fixture(t,'streaming',runtime);const r=await f.run();
  assert.equal(r.evidence.outcome.state,'succeeded');assert.equal(r.evidence.outcome.result.output.text,'Synthetic final answer.');
  assert.ok(r.frames.filter(f=>f.type==='activity').length>=2,'stream was silently buffered');
  assert.equal(r.frames.filter(f=>f.type==='progress').length,0,'partial final answer became commentary');
  for(const frame of r.frames.filter(f=>f.type==='activity')) assert.deepEqual(Object.keys(frame).sort(),['type','version']);
 });
}

for(const runtime of ['native','node'] as const){
 test(runtime+': legacy caller receives no unnegotiated activity frames',{timeout:30000},async t=>{
  if(runtime==='native'&&!supportsNativeCPU()){t.skip('native binary needs supported CPU');return}
  const f=await fixture(t,'plain',runtime);const r=await f.run(false,undefined,undefined,undefined,false);
  assert.equal(r.evidence.outcome.state,'succeeded');assert.equal(r.frames.filter(f=>f.type==='activity').length,0);
 });
}
