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

const contract=JSON.parse(readFileSync(new URL('../../contracts/sdk-gate-6-api.json',import.meta.url)));
const cases=JSON.parse(readFileSync(new URL('./reference_cases.json',import.meta.url)));
const commands=contract.methods.filter(method=>method.logical_operation_id_required).map(method=>method.canonical_type);
const contexts=contract.saved_reference.continuation.commands;

export function checkReferenceCommands(client) {
 assert.equal(commands.length,24);
 assert.deepEqual(commands.toSorted(),Object.keys(cases.allowed).sort());
 assert.deepEqual(saved.map(v=>v.command).sort(),Object.keys(contexts).sort());
 const descriptor=command=>client.operationKinds[command.replaceAll('.','_')];
 for(const command of commands) {
  const kind=descriptor(command);
  const allowed=cases.allowed[command];
  const original=saved.find(v=>v.command===command) ?? {
   schema:contract.saved_reference.schema,command,operation_id:'original',scope:cases.scopes[allowed[0]],
  };
  const reject=(value,expected=kind)=>assert.throws(()=>client.operations.restore(value,expected),{kind:'validation'},command);
  for(const key of contract.saved_reference.fields) {
   const missing={...original};
   delete missing[key];
   reject(missing);
   reject({...original,[key]:false});
  }
  for(const key of contract.saved_reference.scope_fields) reject({...original,scope:{...original.scope,[key]:false}});
  for(const [name,scope] of Object.entries(cases.scopes)) {
   const value={...original,scope};
   if(!allowed.includes(name)) {reject(value);continue;}
   const operation=client.operations.restore(structuredClone(value),kind);
   const portable=JSON.parse(JSON.stringify(operation.referenceJson()));
   assert.deepEqual(portable,value);
   const restarted=client.operations.restore(portable,kind);
   const recovered=client.operations.recover(restarted.reference);
   assert.deepEqual(JSON.parse(JSON.stringify(recovered.referenceJson())),value);
   assert.throws(()=>client.operations.recover({...restarted.reference}),{kind:'validation'});
  }
  for(const other of commands)if(other!==command)reject(original,descriptor(other));
  reject(original,{...kind});
  reject({...original,operation_id:'x'.repeat(129)});
  reject({...original,scope:{...original.scope,extra:'extra'}});
  reject({...original,extra:true});
  reject(Object.values(original));
  if(!contexts[command]) {
   reject({...original,continuation:saved[0].continuation});
   reject({...original,continuation:null});
   continue;
  }
  for(const key of contexts[command].required) {
   const continuation={...original.continuation};
   delete continuation[key];
   reject({...original,continuation});
  }
  for(const key of contexts[command].optional) {
   const continuation={...original.continuation};
   delete continuation[key];
   client.operations.restore({...original,continuation},kind);
  }
  for(const fields of cases.reject_continuation_fields[command])
   reject({...original,continuation:{...original.continuation,...fields}});
 }
}
