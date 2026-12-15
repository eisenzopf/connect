import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

const saved=JSON.parse(readFileSync(new URL('./saved_continuations.json',import.meta.url)));
export function checkContinuations(client) {
 const expected=['session_consult','session_consult_return','session_handoff','connection_replace'];
 assert.equal(saved.length,expected.length);
 const rejected={schema:'connect-operation-reference/1',operation_id:'decision',command:'session.reject',scope:{conversation_id:'room',session_id:'session'}};
 const decision=client.operations.restore(rejected,client.operationKinds.session_reject);
 assert.throws(()=>client.operations.restore(rejected,client.operationKinds.session_cancel),{kind:'validation'});
 assert.throws(()=>client.operations.recover({...decision.reference,command:'session.cancel'}),{kind:'validation'});
 for(const [index,original] of saved.entries()) {
  const kind=client.operationKinds[expected[index]];
  const restore=value=>client.operations.restore(value,kind);
  const op=restore(structuredClone(original));
  const portable=JSON.parse(JSON.stringify(op.referenceJson()));
  assert.deepEqual(portable,original);
  const restarted=restore(portable);
  assert.deepEqual(JSON.parse(JSON.stringify(client.operations.recover(restarted.reference).referenceJson())),original);
  const context=original.continuation;
  const {continuation,...incomplete}=original;
  const wrong=original.command==='session.consult'?'session.handoff':'session.consult';
  for(const value of [
   incomplete,
   {...original,command:wrong},
   {...original,scope:{...original.scope,connection_id:null}},
   {...original,continuation:{...context,retained_connection_id:'controller'}},
   {...original,continuation:{...context,record_id:null}},
   {...original,continuation:{...context,kind:'unknown'}},
   {...original,continuation:{...context,extra:true}},
  ])assert.throws(()=>restore(value),{kind:'validation'});
  assert.throws(()=>client.operations.restore(original,{...kind}),{kind:'validation'});
  assert.throws(()=>client.operations.recover({...op.reference}),{kind:'validation'});
  assert.throws(()=>client.operations.recover({...op.reference,command:wrong}),{kind:'validation'});
 }
}
