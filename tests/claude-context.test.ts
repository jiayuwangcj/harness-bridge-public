import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, writeFile, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { readClaudeTranscript } from '../src/claude-context.js';

test('Claude transcript export preserves pre-compaction originals, tool records and branch pointers without modifying the file', async t => {
  const home=await mkdtemp(join(tmpdir(),'hb-claude-history-'));t.after(()=>rm(home,{recursive:true,force:true}));
  const project=join(home,'projects','synthetic-project');await mkdir(project,{recursive:true,mode:0o700});const id=randomUUID(),cwd='/fake/authorized',path=join(project,id+'.jsonl');
  const rows=[
    {type:'user',sessionId:id,cwd,uuid:'first',parentUuid:null,message:{role:'user',content:'早期未完成目标\n保持  两个空格'}},
    {type:'assistant',sessionId:id,cwd,uuid:'tool',parentUuid:'first',message:{role:'assistant',content:[{type:'thinking',thinking:'hidden internal reasoning'},{type:'tool_use',id:'call',name:'edit',input:{text:'original <&>'}}]}},
    {type:'user',sessionId:id,cwd,uuid:'result',parentUuid:'tool',message:{role:'user',content:[{type:'tool_result',tool_use_id:'call',content:'already changed file'}]}},
    {type:'system',subtype:'compact_boundary',sessionId:id,cwd,uuid:'compact',parentUuid:null,logicalParentUuid:'result'},
    {type:'user',sessionId:id,cwd,uuid:'later',parentUuid:'compact',isCompactSummary:true,message:{role:'user',content:'native summary is not a replacement for originals'}},
  ];
  const original=rows.map(v=>JSON.stringify(v)).join('\n')+'\n';await writeFile(path,original,{mode:0o600});
  const records=await readClaudeTranscript(home,id,cwd);const got=JSON.stringify(records);
  assert.equal(records.length,5);assert.ok(got.includes('早期未完成目标'));assert.ok(got.includes('already changed file'));assert.ok(got.includes('logicalParentUuid'));assert.ok(!got.includes('hidden internal reasoning'));
  assert.equal(await readFile(path,'utf8'),original);
  await assert.rejects(()=>readClaudeTranscript(home,id,'/foreign'),/CONTEXT_IDENTITY/);
  await writeFile(path,Buffer.from([0xff,0xfe]));await assert.rejects(()=>readClaudeTranscript(home,id,cwd));
});
