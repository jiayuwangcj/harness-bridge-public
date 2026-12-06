import test from 'node:test';
import assert from 'node:assert/strict';
import type { SDKMessage } from '@anthropic-ai/claude-agent-sdk';
import { claudeActivity } from '../src/claude-activity.js';
const session='synthetic-session';
const event=(value:object)=>({session_id:session,...value}) as SDKMessage;
test('native thinking, partial output and tool activity are content-free and throttled',()=>{
 let now=0;const observe=claudeActivity(session,()=>now);
 const cases=[
  {type:'assistant',message:{model:'synthetic',content:[{type:'thinking',thinking:'private reasoning'}]}},
  {type:'assistant',message:{model:'synthetic',content:[{type:'tool_use',input:{secret:'private'}}]}},
  {type:'user',message:{content:[{type:'tool_result',content:'private result'}]}},
  {type:'tool_progress',tool_name:'private tool'},
  {type:'tool_use_summary',summary:'private summary'},
  {type:'system',subtype:'status',status:'compacting'},
  {type:'system',subtype:'thinking_tokens',estimated_tokens:123},
  {type:'stream_event',event:{type:'content_block_delta',delta:{type:'thinking_delta',thinking:'private reasoning'}}},
  {type:'stream_event',event:{type:'content_block_delta',delta:{type:'text_delta',text:'private partial final'}}},
 ];
 for(const value of cases){assert.equal(observe(event(value)),true);assert.equal(observe(event(value)),false);now+=1000}
});
test('errors, replay and unrelated events cannot keep a silent native task alive',()=>{
 for(const value of [
  {type:'assistant',error:'invalid_request',message:{model:'synthetic'}},
  {type:'assistant',aborted:true,message:{model:'synthetic'}},
  {type:'assistant',isReplay:true,message:{model:'synthetic'}},
  {type:'assistant',message:{model:'<synthetic>'}},
  {type:'system',subtype:'api_retry'},
  {type:'stream_event',event:{type:'error'}},
  {type:'result'},
 ])assert.equal(claudeActivity(session)(event(value)),false);
});
test('native activity rejects a foreign session even within its throttle window',()=>{
 const observe=claudeActivity(session,()=>0);
 assert.equal(observe(event({type:'tool_progress'})),true);
 assert.throws(()=>observe(event({type:'tool_progress',session_id:'foreign-session'})),/SESSION_MISMATCH/);
});
