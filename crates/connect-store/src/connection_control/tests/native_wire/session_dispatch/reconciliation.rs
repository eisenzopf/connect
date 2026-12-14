//! Use the original signed peer, actual durable control proof and a held
//! Store connection. Only the adapter's selection result is supplied here.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::native_streams::{Command, Intent, SelectionObservation};
use std::time::Duration;

#[tokio::test]
async fn only_committed_explicit_selections_can_drive_later_materialization() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    for name in ["stream.subscribe", "stream.unsubscribe"] {
        if !scope.operations.iter().any(|op| op == name) {
            scope.operations.push(name.into());
        }
    }
    f.keys[0] = f.store.issue(&actor, scope, crate::now() + 600).unwrap().id;
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let host = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "host")
        })
        .await
        .unwrap()
        .value;
    let (host, mut signed) = role_wake::activate_signed(&f, &db, host, 0).await;
    let origin = host.origin();
    let read = || f.store.try_native_reconciliation_read(origin);
    assert!(
        read().is_err(),
        "an offer does not select any future source"
    );
    let mut prior: Option<crate::NativeReconciliationRead> = None;
    for (command, payload) in [
        (
            Command::Subscribe,
            serde_json::json!({"subscriptions":[{"strm_id":"remote-audio"}]}),
        ),
        (
            Command::Unsubscribe,
            serde_json::json!({"strm_ids":["remote-audio"]}),
        ),
    ] {
        signed.command = crate::PeerCommand::NativeStream(Intent {
            command,
            operation_id: command.name().into(),
            payload,
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            by_participant: None,
            expected_revision: Some(1),
        });
        let grant = f
            .store
            .admit_session_control_peer(
                &signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let plan = f.store.prepare_session_control(&grant).unwrap();
        let mut slot = plan.reserve(&f.store, &grant).unwrap();
        let attempt = Attempt::begin(&db, &plan).await;
        let observed = SelectionObservation {
            command_type: command,
            connection_id: origin.connection_id().into(),
            connection_generation: origin.generation(),
            expected_revision: 1,
            // Even when no new physical port is needed, a new explicit
            // exclusion replaces the earlier selector at this revision.
            stream_revision: 1,
            resources_changed: false,
            stream_bindings: None,
        };
        let (aborted, mut invalid) = attempt.finish(&observed, true).await;
        attempt.dispatch(&mut slot, &plan).unwrap();
        assert!(slot.publish(&plan, &mut invalid, &aborted).is_err());
        if let Some(earlier) = &prior {
            assert!(earlier.current(), "rollback displaced the prior selection");
        } else {
            assert!(read().is_err());
        }
        let (row, mut proof) = attempt.finish(&observed, false).await;
        let record = db.ids().encode(row.op);
        slot.publish(&plan, &mut proof, &row).unwrap();
        drop((slot, grant));
        let _busy = f.store.connection().unwrap();
        let current =
            read().expect("an active Session resolves its own selector without the Store writer");
        assert_eq!(current.subscription_record_id(), record);
        assert_eq!(current.stream_revision(), 1);
        assert!(current.current());
        if let Some(earlier) = prior.replace(current) {
            assert_ne!(earlier.subscription_record_id(), record);
            assert!(
                !earlier.current(),
                "an older selector revived at equal revision"
            );
        }
    }
    host.retire();
    assert!(!prior.unwrap().current());
    assert!(read().is_err());
}
