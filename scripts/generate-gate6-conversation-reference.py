#!/usr/bin/env python3
"""Closed schema-33 conversation control reference for the shared service."""
import argparse,json,pathlib,runpy
ROOT=pathlib.Path(__file__).resolve().parents[1]
def obj(properties,required=None):return dict(type='object',additionalProperties=False,properties=properties,required=list(properties) if required is None else required)
def ref(name):return {'$ref':'#/components/schemas/'+name}
def nullable(v):return {'anyOf':[v,{'type':'null'}]}
def main():
 parser=argparse.ArgumentParser(description=__doc__)
 parser.add_argument('--check',action='store_true')
 args=parser.parse_args()
 family=runpy.run_path(str(ROOT/'scripts/generate-application-family-references.py'))
 identifier=dict(type='string',minLength=1,maxLength=128,pattern='^[A-Za-z0-9._~-]+$');integer=dict(type='integer',minimum=0,maximum=9007199254740991)
 policy={'enum':['persistent','ephemeral']};idle=nullable(dict(type='integer',minimum=1,maximum=604800));text=nullable(dict(type='string',maxLength=512))
 participant=obj(dict(participant_id=identifier,identity_id=identifier,kind={'enum':['human','ai','system','external']},role=dict(type='string',minLength=1,maxLength=64),display_name=nullable({'type':'string'})))
 create=obj(dict(tenant_id=nullable(identifier),policy=policy,idle_close_secs=idle,metadata={},initial_participants=dict(type='array',maxItems=128,items=obj(dict(identity_id=identifier,role=dict(type='string',minLength=1,maxLength=64))))),['policy','initial_participants'])
 close=obj(dict(expected_revision=nullable(dict(type='integer',minimum=0,maximum=9007199254740990)),reason_code=nullable(integer),reason=text),[])
 filter=obj(dict(tenant_id=nullable(identifier),identity_id=nullable(identifier),participant_id=nullable(identifier),state={'enum':['open','closed','all']},since=nullable(dict(type='string',format='date-time')),until=nullable(dict(type='string',format='date-time'))),[])
 query=obj(dict(filter=ref('ListFilter'),cursor=nullable(dict(type='string',maxLength=2048)),limit=nullable(dict(type='integer',minimum=1,maximum=100))),[])
 receipt=obj(dict(operation_id=identifier,conversation_id=identifier,state={'const':'completed'},completion_boundary={'const':'local-mutation'},status_reference=obj(dict(action={'const':'get'},operation_id=identifier))))
 conversation=obj(dict(id=identifier,tenant_id=identifier,policy=policy,idle_close_secs=idle,metadata={},participants=dict(type='array',maxItems=128,items=ref('Participant')),opened_at=integer,revision=integer,closed={'type':'boolean'},closed_at=nullable(integer),reason_code=nullable(integer),reason=text,receipt=ref('MutationReceipt')))
 conversation['required'].remove('receipt')
 schemas=dict(CreateRequest=create,CloseOptions=close,ListFilter=filter,ListQuery=query,Participant=participant,MutationReceipt=receipt,Conversation=conversation,ListPage=obj(dict(conversations=dict(type='array',maxItems=100,items=ref('Conversation')),next_cursor=nullable(dict(type='string',maxLength=2048)))))
 schemas['Operation']={'oneOf':[obj(dict(op={'const':'create'},request_id=identifier,request=ref('CreateRequest'))),obj(dict(op={'const':'close'},request_id=identifier,conversation_id=identifier,options=ref('CloseOptions'))),obj(dict(op={'const':'conversations'},query=ref('ListQuery')))]}
 schemas['Outcome']={'oneOf':[obj(dict(kind={'const':'conversation'},data=ref('Conversation'))),obj(dict(kind={'const':'conversations'},data=ref('ListPage')))]}
 base=family['operation_template']();schemas['Error']=base['components']['schemas']['Error'];schemas['Response']=base['components']['schemas']['Response'];api={**base,'info':dict(title='Connect conversation control',version='schema-33',description='Fresh candidate state only. Explicitly installed canonical conversation.create/list/close and typed HTTP/native/SDK control share normalized intent, current authority, stable IDs and ledger receipts. Metadata is JCS canonical JSON, <=16KiB/depth16 with safe integers; roles are labels and never credentials. Ephemeral defaults to 60 seconds, bound1..604800; persistent only closes explicitly. List uses current views with a 30-second owner/credential/tenant/scope/filter-bound opaque cursor and fixed row high-water. Pagination is not an immutable conversation snapshot. Closed canonical list/create-replay entries emit opened plus closed facts before list ack. Production signed native client/listener integration and full Gate6 acceptance remain open.'),'components':dict(securitySchemes=base['components']['securitySchemes'],schemas=schemas)}
 route=api['paths']['/v1/operations']['post'];route['operationId']='conversationControl';route['description']='Create retains tenant assertion, policy, idle configuration, metadata and roles. Caller membership is included. Stable logical IDs replay current authorized state with the original receipt; changed intent conflicts. Close expected_revision and reasons are checked inside the mutation after replay lookup. Close accepts a Conversation with live Sessions: it blocks new work and ends the Sessions it owns. While any release is pending, failed or uncertain, the original stays unresolved and no closed event is issued. List includes only live member conversations, supports tenant/participant/identity/state/since/until, defaults open, and caps count100, encoded page384KiB and126 canonical facts. No omitted private counts are exposed. Idle policy writes journal facts atomically and never fabricates media termination.'
 route['responses'].update({'413':{'description':'Encoded request exceeds the configured body budget.'},'422':{'description':'Malformed JSON or unknown closed typed operation/query field; request is refused before service execution.'}})
 route['responses']['200']['description']='Current conversation with local-mutation receipt, bounded conversation page, or typed business refusal. Result state is not a media completion claim.'
 family['publish_family'](api,'openapi-conversations.json',args.check)
if __name__=='__main__':main()
