"""Typed public Session control over the original synthetic SDK child."""
import asyncio
import json
from pathlib import Path
from dataclasses import FrozenInstanceError
from connect_sdk import (
    CodecReconciliationOutcome, CodecRenegotiate, MediumUpgrade, NonEmpty, OperationId, MutationOptions,
    ParticipantId, ParticipantLeave, RequestOptions, RoleChange, SdkError,
    Session, SessionDecision, SessionId, TopologyRevision,
)
from _python_sdk_fixture import PythonSdkFixture

OPTIONS = RequestOptions(1500)
REVISION = TopologyRevision(2)
CAPS = {'audio':['g.711-mu']}


def mutation(id='original'):
    return MutationOptions(OperationId(id),OPTIONS)


def reference(command='session.invite',scope=None):
    return {'schema':'connect-operation-reference/1','operation_id':'original','command':command,
            'scope':{'conversation_id':'room','session_id':'session'} if scope is None else scope}


CODEC = json.loads(Path(__file__).with_name('codec_reconciliation.json').read_text())


class TypedPythonSessions(PythonSdkFixture):
    def test_every_session_snapshot_field_has_a_type_counterexample(self):
        from connect_sdk.sdk_sessions import _snapshot
        original = dict(id='session',conversationId='room',state='active',media=['audio'],
                        intent=None,capabilitiesOffer=None,codecPreferences=[],isMain=True,
                        revision=2,topologyRevision=3,createdAt=1,updatedAt=2,endedReason=None)
        self.assertEqual(_snapshot(original, 'room', 'session').id, 'session')
        for name in original:
            with self.subTest(field=name):
                with self.assertRaises(ValueError):
                    _snapshot({**original,name:1 if name=='isMain' else False},'room','session')
                with self.assertRaises(ValueError):
                    _snapshot({k:v for k,v in original.items() if k!=name},'room','session')
        with self.assertRaises(ValueError):
            _snapshot({**original,'participants':[]},'room','session')

    async def test_restored_unknown_requires_the_original_record_after_helper_restart(self):
        for command in ("session.invite", "conversation.close", "message.read"):
            saved = reference() if command == "session.invite" else reference(command, {"conversation_id":"room"})
            kind = command.replace(".", "_")
            client = self.client({"state":"unknown","mode":"anonymous-status"})
            op = client.operations.restore(saved, getattr(client.operation_kinds, kind))
            with self.assertRaises(SdkError) as caught:
                await op.status(OPTIONS)
            self.assertEqual((caught.exception.kind, caught.exception.certainty), ("protocol", "read-only"))
            self.assertEqual([c["request"]["action"]["action"]["type"] for c in self.calls()], ["status"])
            await client.close(OPTIONS)
            fresh = self.client({"state":"unknown"})
            restored = fresh.operations.restore(saved, getattr(fresh.operation_kinds, kind))
            observed = await restored.status(OPTIONS)
            self.assertEqual((observed.state, observed.record_id), ("unknown", "record-original"))

    async def test_codec_policy_receipt_and_independent_operation_across_helpers(self):
        client=self.client({'codec':CODEC})
        session=client.conversations.by_id('room').sessions.by_id('session')
        self.assertIsNone(session.codec_reconciliation())
        policy=await session.update(CodecRenegotiate(NonEmpty('opus')),REVISION,mutation('policy'))
        work=(await policy.wait(OPTIONS)).value.codec_reconciliation()
        self.assertEqual((await work.status(OPTIONS)).record_id,'record-aggregate')
        saved=work.reference_json()
        self.assertEqual(saved,CODEC['saved'])
        await client.close(OPTIONS)
        fresh=self.client({'codec':CODEC})
        work=fresh.operations.restore(saved,fresh.operation_kinds.session_codec_reconcile)
        outcome=(await work.wait(OPTIONS)).value
        self.assertIsInstance(outcome,CodecReconciliationOutcome)
        self.assertEqual((outcome.policy_operation_id,outcome.policy_revision),('policy',3))
        self.assertEqual((outcome.counts.updated,outcome.counts.refused),(1,1))
        decision=await work.cancel(mutation('decision'))
        self.assertEqual((await decision.wait(OPTIONS)).value.target,'aggregate')
        with self.assertRaises(SdkError) as rejected:
            await work.reconcile('completed','e',mutation('forged'))
        self.assertEqual((rejected.exception.kind,rejected.exception.certainty),('unsupported','not-submitted'))
        actions=[q['request']['action'] for q in self.calls()]
        self.assertEqual([a['action']['type'] for a in actions],['wait','cancel','wait'])
        self.assertEqual(actions[1]['reference'],saved)

    async def test_codec_rejects_crossed_references_and_changed_aggregate_evidence(self):
        client=self.client()
        saved=CODEC['saved']
        context=saved['continuation']
        result=CODEC['result']
        for continuation in (None,{},*({**context,k:None} for k in context),dict(context,record_id=''),dict(context,policy_revision=True),
                             dict(context,policy_operation_id='aggregate'),dict(context,extra=True)):
            with self.assertRaises(SdkError):
                client.operations.restore(dict(saved,continuation=continuation),client.operation_kinds.session_codec_reconcile)
        with self.assertRaises(SdkError):
            client.operations.restore(saved,client.operation_kinds.session_update)
        self.assertEqual(self.calls(),[])
        for patch in ({'recordId':'other'}, {'result':dict(result,policy_operation_id='other')},
                      {'result':dict(result,policy_revision=4)}, {'result':dict(result,connection_id='private')},
                      {'result':dict(result,counts=dict(result['counts'],updated=True))}):
            fresh=self.client({'codec':dict(CODEC,**patch)})
            work=fresh.operations.restore(saved,fresh.operation_kinds.session_codec_reconcile)
            with self.assertRaises(SdkError) as observed:
                await work.wait(OPTIONS)
            self.assertEqual(observed.exception.kind,'protocol')

    async def test_codec_rejects_aggregate_from_a_different_policy_scope_or_command(self):
        saved=CODEC['saved']
        for forged in (None,dict(saved,scope=dict(saved['scope'],session_id='other')),
                       dict(saved,continuation=dict(saved['continuation'],policy_operation_id='other')),
                       dict(saved,command='session.update')):
            client=self.client({'codec':{'saved':forged}})
            session=client.conversations.by_id('room').sessions.by_id('session')
            policy=await session.update(CodecRenegotiate(NonEmpty('opus')),REVISION,mutation('policy'))
            with self.assertRaises(SdkError) as observed:
                await policy.wait(OPTIONS)
            self.assertEqual(observed.exception.kind,'protocol')

    async def test_nullable_session_capabilities_refuse_non_objects(self):
        for mode in ['null-offer','bad-offer']:
            session=self.client({'mode':mode}).conversations.by_id('room').sessions.by_id('session')
            if mode=='null-offer':self.assertIsNone((await session.refresh(OPTIONS)).capabilities_offer)
            else:
                with self.assertRaises(SdkError) as observed:await session.refresh(OPTIONS)
                self.assertEqual(observed.exception.kind,'protocol')

    async def test_solo_and_existing_session_invites_keep_original_scope_and_current_snapshot(self):
        client=self.client();room=client.conversations.by_id('room')
        operation=await room.sessions.invite(SessionId('session'),[],'voice','synthetic',CAPS,mutation())
        self.assertEqual(operation.reference_json(),reference())
        original=self.calls()[-1]['request']['action']['action']
        self.assertEqual(original['to'],[])
        self.assertNotIn('expected_revision',original)
        session=(await operation.wait(OPTIONS)).value
        self.assertIsInstance(session,Session);self.assertEqual((session.id,session.conversation_id),('session','room'))
        current=await session.refresh(OPTIONS)
        self.assertEqual((current.revision,current.topology_revision),(1,2))
        self.assertEqual((current.media,current.codec_preferences),(('audio',),()))
        self.assertEqual(current.capabilities_offer,{'audio':('g.711-mu',)})
        with self.assertRaises(TypeError):current.capabilities_offer['audio']=[]
        with self.assertRaises(FrozenInstanceError):session.id='foreign'
        extended=await session.invite_participants(NonEmpty(ParticipantId('peer')),'voice','synthetic',CAPS,REVISION,mutation('extend'))
        self.assertEqual((await extended.wait(OPTIONS)).value.id,'session')
        action=self.calls()[-2]['request']['action']['action']
        self.assertEqual((action['to'],action['expected_revision']),(['peer'],2))
        for field in ('medium','intent','capabilities'):
            self.assertEqual(action[field],original[field])
        restored=client.operations.restore(operation.reference_json(),client.operation_kinds.session_invite)
        self.assertEqual((await restored.status(OPTIONS)).record_id,'record-original')

    async def test_accept_and_all_session_update_variants_delegate_topology_preconditions(self):
        client=self.client();session=client.conversations.by_id('room').sessions.by_id('session')
        self.assertEqual((await (await session.accept(CAPS,REVISION,mutation('accept'))).wait(OPTIONS)).value.id,'session')
        inputs=[ParticipantLeave(ParticipantId('peer')),RoleChange(ParticipantId('peer'),'observer'),
                MediumUpgrade(NonEmpty('audio',['video'])),CodecRenegotiate(NonEmpty('g.711-mu',['vp8']))]
        for i,input in enumerate(inputs):
            operation=await session.update(input,REVISION,mutation('update-'+str(i)))
            self.assertEqual((await operation.wait(OPTIONS)).value.id,'session')
        actions=[c['request']['action']['action'] for c in self.calls() if c['request']['action']['type']=='session']
        self.assertEqual([a['expected_revision'] for a in actions],[2]*5)
        self.assertEqual([a['update']['action'] for a in actions[1:]],['participant-leave','role-change','medium-upgrade','codec-renegotiate'])
        self.assertEqual(actions[3]['update']['media'],['audio','video'])

    async def test_invitation_reject_cancel_and_session_end_have_distinct_typed_results(self):
        client=self.client();session=client.conversations.by_id('room').sessions.by_id('session')
        reject=await session.reject(486,'unavailable',REVISION,mutation('reject'))
        rejected=(await reject.wait(OPTIONS)).value
        self.assertIsInstance(rejected,SessionDecision);self.assertEqual((rejected.state,rejected.session.id,rejected.topology_revision),('rejected','session',2))
        self.assertEqual((rejected.reason_code,rejected.reason),(486,'unavailable'))
        cancel=await session.cancel_invitation(487,'cancelled',REVISION,mutation('cancel'))
        self.assertEqual((await cancel.wait(OPTIONS)).value.state,'cancelled')
        end=await session.end(1000,'done',REVISION,mutation('end'))
        self.assertIsInstance((await end.wait(OPTIONS)).value,Session)
        recovered=client.operations.restore(reject.reference_json(),client.operation_kinds.session_reject)
        self.assertEqual((await recovered.wait(OPTIONS)).value.state,'rejected')
        decision=await end.cancel(mutation('decision'))
        self.assertEqual((decision.reference.scope.conversation_id,decision.reference.scope.session_id,decision.reference.scope.connection_id),('room','session',None))

    async def test_session_restore_rejects_wrong_kind_scope_and_context_before_process_start(self):
        client=self.client()
        for value in [reference(scope={}),reference(scope={'session_id':'session'}),
                      reference(scope={'conversation_id':'room'}),reference(scope={'conversation_id':'room','session_id':'session','connection_id':'connection'}),
                      dict(reference(),continuation={}),reference('session.reject')]:
            with self.assertRaises(SdkError):client.operations.restore(value,client.operation_kinds.session_invite)
        self.assertIsNone(client._helper._process);self.assertEqual(self.calls(),[])

    async def test_session_inputs_fail_locally_without_silent_revision_or_empty_target_coercion(self):
        client=self.client();sessions=client.conversations.by_id('room').sessions;session=sessions.by_id('session')
        invalid=[lambda:sessions.invite(SessionId('bad!'),[],'voice','intent',CAPS,mutation()),
                 lambda:sessions.invite(SessionId('session'),[],'invented','intent',CAPS,mutation()),
                 lambda:session.invite_participants([], 'voice','intent',CAPS,REVISION,mutation()),
                 lambda:session.accept(CAPS,True,mutation()),lambda:session.reject(True,'reason',REVISION,mutation()),
                 lambda:session.cancel_invitation(65536,'reason',REVISION,mutation()),
                 lambda:session.end(1000,[],REVISION,mutation()),lambda:session.update({},REVISION,mutation()),
                 lambda:session.update(ParticipantLeave(ParticipantId('bad!')),REVISION,mutation()),
                 lambda:session.update(RoleChange(ParticipantId('peer'),['observer']),REVISION,mutation()),
                 lambda:session.update(MediumUpgrade(NonEmpty('invented')),REVISION,mutation()),
                 lambda:session.update(CodecRenegotiate(NonEmpty('')),REVISION,mutation())]
        for call in invalid:
            with self.assertRaises(SdkError) as observed:await call()
            self.assertEqual(observed.exception.kind,'validation')
        self.assertIsNone(client._helper._process);self.assertEqual(self.calls(),[])

    async def test_queued_session_intent_and_capabilities_are_captured_by_original_owner(self):
        client=self.client({'delayMs':100});sessions=client.conversations.by_id('room').sessions
        first=asyncio.create_task(client.capabilities.refresh(OPTIONS));await self.sent()
        caps={'audio':['g.711-mu']};targets=[ParticipantId('peer')]
        pending=asyncio.create_task(sessions.invite(SessionId('session'),targets,'voice','original',caps,mutation()))
        await asyncio.sleep(0);caps['audio'][0]='changed';targets[0]='foreign'
        operation=await pending;await first
        action=self.calls()[1]['request']['action']['action']
        self.assertEqual((action['capabilities'],action['to']),({'audio':['g.711-mu']},['peer']))
        self.assertEqual(operation.reference.operation_id,'original')

    async def test_foreign_session_results_and_coercible_snapshots_fence_original_control(self):
        for mode,method in [('wrong-session','wait'),*((mode,'decision') for mode in ['wrong-session-decision','bad-reason-code','missing-reason','control-reason','long-reason']),('state-array','refresh')]:
            client=self.client({'mode':mode});session=client.conversations.by_id('room').sessions.by_id('session')
            operation=None
            if method=='wait':operation=await session.accept(CAPS,REVISION,mutation())
            if method=='decision':operation=await session.reject(486,'reason',REVISION,mutation())
            with self.assertRaises(SdkError) as observed:
                if method=='refresh':await session.refresh(OPTIONS)
                else:await operation.wait(OPTIONS)
            self.assertEqual((observed.exception.kind,observed.exception.certainty),('protocol','read-only'))
            with self.assertRaises(SdkError) as later:await session.refresh(OPTIONS)
            self.assertEqual(later.exception.kind,'configuration')
            await client.close(OPTIONS)

    async def test_current_application_conflict_preserves_original_session_intent_and_control(self):
        client=self.client({'mode':'refuse','kind':'conflict','certainty':'refused'})
        session=client.conversations.by_id('room').sessions.by_id('session')
        with self.assertRaises(SdkError) as observed:await session.accept(CAPS,REVISION,mutation())
        error=observed.exception
        self.assertEqual((error.kind,error.certainty,error.operation.operation_id,error.operation.scope.session_id),('conflict','refused','original','session'))
        self.assertEqual((await session.refresh(OPTIONS)).id,'session')
        self.assertEqual(len(self.calls()),2)
