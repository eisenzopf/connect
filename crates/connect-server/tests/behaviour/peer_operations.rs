//! These two former Store cases require an installed replacement owner and
//! an active Core pair. Only the independent evidence reader touches SQLite.
use super::{replace_harness::*, LIVE_CASE};
use connect_client::canonical::{CanonicalClient, CommandScope};
use connect_protocol::transitions::OperationState;
use connect_store::{
    AuthorityMode, AuthorityScope, AuthorityWait, PeerAuthorityRequest, PeerCommand,
    PeerDeviceClaim, RuntimeController, RuntimeReplacement,
};
use std::{sync::Arc, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endpoint_replacement_admits_only_immutable_intent_while_current_packet_readers_remain_owned(
) {
    exercise(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn intent_replay_is_deferred_and_never_restarts_or_releases_reservations() {
    exercise(true).await;
}

// The native owner can enter preparation before the caller receives the
// acceptance. Pin the acceptance itself and the one private Prepare attempt
// and its confirmation. No allocation, external move or terminal can exist.
fn original(db: &rusqlite::Connection, operation: &str) -> (i64, i64, i64) {
    let legacy: i64 = db
        .query_row(
            "SELECT (SELECT count(*) FROM operations WHERE operation_id=?1)
              + (SELECT count(*) FROM native_replacements)
              + (SELECT count(*) FROM operation_resources)
              + (SELECT count(*) FROM operation_effects)",
            [operation],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(legacy, 0);
    let mut statement = db.prepare(
        "SELECT root.seq, issue.seq, done.seq FROM durable_journal_facts root
         JOIN durable_journal_facts issue ON issue.original_seq=root.seq AND issue.seq>root.seq
         JOIN durable_journal_facts done ON done.original_seq=root.seq AND done.seq>issue.seq
         WHERE root.mutation_id=?1 AND root.subject_kind=12 AND root.seq=root.original_seq
           AND root.kind=2 AND length(root.digest)=32 AND root.attempt_seq IS NULL
           AND issue.kind=4 AND issue.attempt_seq=issue.seq
           AND done.kind=5 AND done.attempt_seq=issue.seq
           AND NOT EXISTS (SELECT 1 FROM durable_journal_facts f
              WHERE f.original_seq=root.seq AND (f.terminal<>0 OR
                   f.seq NOT IN (root.seq,issue.seq,done.seq) OR
                   (f.actor_k,f.tenant_k,f.session_k,f.subject_k,f.subject_kind)
                   IS NOT (root.actor_k,root.tenant_k,root.session_k,root.subject_k,root.subject_kind)))
           AND NOT EXISTS (SELECT 1 FROM durable_journal_deliveries d
              WHERE d.seq IN (root.seq,issue.seq,done.seq))"
    ).unwrap();
    let mut rows = statement.query([operation]).unwrap();
    let row = rows.next().unwrap().expect("missing frozen native intent");
    let keys = (
        row.get(0).unwrap(),
        row.get(1).unwrap(),
        row.get(2).unwrap(),
    );
    assert!(rows.next().unwrap().is_none());
    keys
}

async fn exercise(wire_first: bool) {
    let _exclusive = LIVE_CASE.lock().await;
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    let store = &host.server().store;
    let ops = ["connection.replace", "operation.cancel"];
    let (config, _) = host.device(&host.owner.identity_id, "move-controller", &ops);
    let (reader, _) = host.device(&host.owner.identity_id, "move-reader", &[]);
    let (_, endpoint) = host.device(
        &host.owner.identity_id,
        "move-target",
        &["stream.subscribe"],
    );
    let rev = topology_revision(&reader, &call.cid).await;
    let operation = if wire_first {
        "intent-deferred"
    } else {
        "endpoint-replace-with-live-readers"
    };
    let command = replace_command(operation, &call.cid, rev, &endpoint);
    let meta = store.authenticate_metadata(&config.credential).unwrap();
    let credential = &meta.actor.credential_id;
    let signed = PeerAuthorityRequest {
        credentials: vec![credential.clone()],
        device: PeerDeviceClaim {
            id: config.device_id.clone(),
            kind: config.device_kind.clone(),
            platform: config.device_platform.clone(),
        },
        algorithm: config.signing_algorithm.clone(),
        key_id: config.signing_key_id.clone(),
        command: PeerCommand::Transition(command.clone()),
    };
    let pair = RuntimeController {
        source: store.held_origin_for_test(SESSION, OLD).unwrap().into(),
        retained: store.held_origin_for_test(SESSION, REMOTE).unwrap().into(),
        target: store
            .endpoint_directory()
            .unwrap()
            .verified(&endpoint)
            .unwrap(),
        candidate: None,
        tenant: meta.tenant_id.clone(),
        durable_keys: meta.durable_keys.unwrap(),
        initiator: host.owner.identity_id.clone(),
        retained_owner: host.peer.identity_id.clone(),
    };
    let mut wire = CanonicalClient::open(config).await.unwrap();
    let mut controller = Controller::open(&host, &ops).await;
    let db = rusqlite::Connection::open(&host.config.database).unwrap();
    let wait = || AuthorityWait::new(Duration::from_secs(2));
    let readers = || {
        store
            .acquire_authority(
                &[
                    AuthorityScope::identity(&host.owner.identity_id, AuthorityMode::Read).unwrap(),
                    AuthorityScope::conversation(&call.cid, AuthorityMode::Read).unwrap(),
                ],
                &wait(),
            )
            .unwrap()
    };
    let work = async {
        let held = readers();
        let proof = store
            .admit_runtime_controller_peer(&signed, &wait(), &pair)
            .unwrap();
        assert!(proof.current());
        assert!(store.runtime_target_witness(&proof).is_err());
        let mut altered = command.clone();
        altered.expected_revision += 1;
        assert_eq!(
            store
                .admit_transition_with_peer(credential, altered, &proof)
                .unwrap_err()
                .code,
            "forbidden"
        );
        let record = if wire_first {
            let reply = wire.transition(command.clone()).await.unwrap();
            assert!(matches!(
                state_of(&reply).as_str(),
                "accepted" | "preparing"
            ));
            assert!(reply.result.is_none());
            reply.record_id.unwrap().as_str().to_owned()
        } else {
            let reply = store
                .admit_transition_with_peer(credential, command.clone(), &proof)
                .unwrap();
            assert!(matches!(
                reply.state,
                OperationState::Accepted | OperationState::Preparing
            ));
            assert!(reply.result.is_none() && reply.effects.is_empty());
            reply.record_id
        };
        assert!(proof.current());
        assert_eq!(
            store
                .try_acquire_authority(&[AuthorityScope::conversation(
                    &call.cid,
                    AuthorityMode::Write
                )
                .unwrap()])
                .unwrap_err()
                .code,
            "authority-busy"
        );
        drop(proof);
        drop(held);
        let ready = wait_preparing(&mut controller, &command).await;
        assert_eq!(ready.record_id.as_ref().unwrap().as_str(), record);
        let original_scope = RuntimeReplacement {
            tenant: pair.tenant.clone(),
            owner: host.owner.identity_id.clone(),
            durable_keys: pair.durable_keys,
            operation: operation.into(),
            record: record.clone(),
            conversation: call.cid.clone(),
            session: SESSION.into(),
            source: OLD.into(),
            retained: REMOTE.into(),
            candidate: None,
            participant: pair.source.participant_id().into(),
            epoch: pair.source.membership_epoch(),
            initiator: pair.initiator.clone(),
            retained_owner: pair.retained_owner.clone(),
            target: None,
        };
        let held = readers();
        let replay = store
            .admit_runtime_replay_peer(&signed, &wait(), &original_scope)
            .unwrap();
        assert_eq!(
            replay.controller_record(credential, &command).unwrap(),
            Some(record.as_str())
        );
        let before = store
            .admit_transition_with_peer(credential, command.clone(), &replay)
            .unwrap();
        assert_eq!(before.state, OperationState::Preparing);
        assert_eq!(before.record_id, record);
        assert!(before.result.is_none() && before.effects.is_empty());
        let keys = original(&db, operation);
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let again = store.admit_transition_with_peer(credential, command.clone(), &replay);
        let signed_again = wire.transition(command.clone()).await;
        db.execute_batch("ROLLBACK").unwrap();
        assert_eq!(again.unwrap(), before);
        let retry = signed_again.unwrap();
        assert_eq!(retry.record_id, ready.record_id);
        assert_eq!(retry.revision, ready.revision);
        assert_eq!(state_of(&retry), "preparing");
        assert!(retry.result.is_none());
        drop(replay);
        drop(held);
        // The runtime reservation still excludes another move of these
        // connections. A second command must never obtain a second root.
        let mut other = command.clone();
        other.operation_id = "overlapping-move".into();
        let denied = store
            .admit_transition_command(credential, other)
            .unwrap_err();
        assert!(matches!(denied.code.as_str(), "busy" | "conflict"));
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE mutation_id='overlapping-move'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(original(&db, operation), keys);
        let kept = pair
            .retained
            .device()
            .expect("the kept person is on a device");
        let moving = pair
            .source
            .device()
            .expect("the moving person is on a device");
        for (name, incumbent) in [(OLD, moving), (REMOTE, kept)] {
            let live = store.held_origin_for_test(SESSION, name).unwrap();
            assert!(Arc::ptr_eq(incumbent, &live));
            assert_eq!(live.generation(), 1);
        }
        let response = controller
            .http
            .request_value(
                "operation.cancel",
                serde_json::json!({"operation_id":operation}),
                CommandScope {
                    operation_id: Some("intent-cancel".into()),
                    ..source_scope(&call.cid)
                },
            )
            .await
            .unwrap();
        response.ack().unwrap();
        let done = wait_terminal(&mut controller, &command).await;
        assert_eq!(state_of(&done), "cancelled");
        assert_eq!(done.record_id, ready.record_id);
        let held = readers();
        let terminal = wire.transition(command.clone()).await.unwrap();
        assert_eq!(terminal.record_id, done.record_id);
        assert_eq!(terminal.revision, done.revision);
        assert_eq!(state_of(&terminal), "cancelled");
        assert_eq!(
            store
                .try_acquire_authority(&[AuthorityScope::conversation(
                    &call.cid,
                    AuthorityMode::Write
                )
                .unwrap()])
                .unwrap_err()
                .code,
            "authority-busy"
        );
        // Terminal replay is a read. An independent cancellation must
        // still obtain the writer even when aimed at the same receipt.
        let decision = PeerAuthorityRequest {
            command: PeerCommand::Operation(connect_store::PeerOperationClaim {
                action: connect_protocol::transitions::OperationAction::Cancel {
                    operation_id: "second-cancel".into(),
                    target_operation_id: operation.into(),
                    reason: None,
                },
                conversation_id: Some(call.cid.clone()),
                session_id: Some(SESSION.into()),
                connection_id: Some(OLD.into()),
            }),
            ..signed.clone()
        };
        assert_eq!(
            store
                .admit_runtime_peer(
                    &decision,
                    &AuthorityWait::new(Duration::from_millis(20)),
                    &original_scope
                )
                .unwrap_err()
                .code,
            "authority-busy"
        );
        drop(held);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE original_seq=?1 AND terminal=1",
                [keys.0],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            1
        );
    };
    let (_, during) = while_talking(&mut call.remote, &mut call.old, work).await;
    assert!(during.heard > 0 && during.max_gap <= MAX_PRE_CUT_GAP);
    assert_eq!(topology_revision(&reader, &call.cid).await, rev);
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let _ = wire.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    drop(db);
    drop(pair);
    host.finish().await;
}
