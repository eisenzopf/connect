//! Use the original signed peer, actual durable control proof and a held
//! Store connection. Only the adapter's selection result is supplied here.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::native_streams::{Command, Intent, SelectionObservation};
use std::time::Duration;

mod cancellation;
mod wrong_original;

#[tokio::test]
async fn only_committed_explicit_selections_can_drive_later_materialization() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    for name in [
        "stream.subscribe",
        "stream.unsubscribe",
        "operation.get",
        "operation.cancel",
    ] {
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
    let (host, guest) = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            Ok((
                tx.provision_principal(tenant, "host")?,
                tx.provision_principal(tenant, "guest")?,
            ))
        })
        .await
        .unwrap()
        .value;
    let (host, mut signed) = role_wake::activate_signed(&f, &db, host, 0).await;
    let (other, _) = role_wake::activate_signed(&f, &db, guest, 1).await;
    let origin = host.origin();
    let read = || f.store.try_native_reconciliation_read(origin);
    let materialize = |read: &crate::NativeReconciliationRead| {
        f.store.prepare_session_reconciliation(
            origin,
            read,
            "materialize",
            serde_json::json!({"streams": [], "sources": [], "resources_changed": false}),
        )
    };
    assert!(
        read().is_err(),
        "an offer does not select any future source"
    );
    let mut prior: Option<crate::NativeReconciliationRead> = None;
    let mut delivery: Option<crate::NativeReconciliationRead> = None;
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
            assert!(
                materialize(earlier).is_err(),
                "borrowed a busy explicit slot"
            );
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
        assert!(current.session_owned());
        assert!(current.session_sources(&f.store, other.origin()).is_err());
        let sources = current.session_sources(&f.store, origin).unwrap();
        assert_eq!(sources.len(), 1);
        assert!(Arc::ptr_eq(&sources[0].0, other.origin()));
        assert!(sources[0].1.current() && sources[0].1.permits_subscriptions());
        let (proposal, mut held) = materialize(&current).unwrap();
        assert_eq!(proposal.subscription_record_id(), Some(record.as_str()));
        assert!(proposal.check_reconciliation(&f.store, &current).is_ok());
        assert!(materialize(&current).is_err(), "two simultaneous plans");
        let binding = proposal.binding().unwrap();
        let seal = |binding: &crate::ControlBinding| {
            binding.seal(
                "stream.reconcile",
                "materialize",
                proposal.audience().recipients(),
                proposal.audience().control_memberships(),
            )
        };
        seal(&binding).unwrap();
        let mut forged = serde_json::to_value(&binding).unwrap();
        forged["reconciliation"]["payload"]["plan"]["resources_changed"] = true.into();
        assert!(seal(&serde_json::from_value(forged).unwrap()).is_err());
        let mut user = signed.clone();
        user.command = crate::PeerCommand::NativeStream(proposal.intent().clone());
        assert!(!matches!(
            f.store.admit_session_control_peer(
                &user,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None
            ),
            Ok(Some(_))
        ));
        if command == Command::Subscribe {
            assert_eq!(proposal.subscription_key().unwrap(), Some(row.op));
            let attempt = Attempt::begin(&db, &proposal).await;
            let output = SelectionObservation {
                command_type: Command::Reconcile,
                ..observed.clone()
            };
            let (rolled_back, mut aborted) = attempt.finish(&output, true).await;
            attempt.dispatch(&mut held, &proposal).unwrap();
            assert!(held.publish(&proposal, &mut aborted, &rolled_back).is_err());
            let id = db.ids().encode(rolled_back.op);
            cancellation::admit_under_held_selection(&f, &signed, &proposal, &id);
            let hint = |key: &str| f.store.try_native_reconciliation_hint_read(origin, key);
            assert!(hint(&id).is_err());
            let (saved, mut valid) = attempt.finish(&output, false).await;
            assert_eq!(saved.source.as_ref().unwrap().subscription(), Some(row.op));
            assert!(
                hint(&id).is_err(),
                "journal commit alone changed live routing"
            );
            held.publish(&proposal, &mut valid, &saved).unwrap();
            assert!(hint(&record).is_err());
            let (reader, receipt) = hint(&id).unwrap();
            assert_eq!(receipt.subscription_record_id, record);
            assert_eq!(receipt.stream_revision, 1);
            assert!(receipt.journal_hint && !receipt.resources_changed);
            assert!(reader.current());
            assert_eq!(read().unwrap().subscription_record_id(), record);
            delivery = Some(reader);
        } else {
            assert!(
                !delivery.as_ref().unwrap().current(),
                "old hint survived a new exclusion"
            );
        }
        drop(held);
        assert!(
            materialize(delivery.as_ref().unwrap()).is_err(),
            "delivery granted a second reoffer"
        );
        assert!(proposal.check_reconciliation(&f.store, &current).is_err());
        if let Some(earlier) = prior.replace(current) {
            assert_ne!(earlier.subscription_record_id(), record);
            assert!(materialize(&earlier).is_err());
            assert!(
                !earlier.current(),
                "an older selector revived at equal revision"
            );
        }
    }
    let pairs = prior
        .as_ref()
        .unwrap()
        .session_sources(&f.store, origin)
        .unwrap();
    other.retire();
    assert!(
        !pairs[0].1.current(),
        "a retired publisher remained eligible"
    );
    host.retire();
    assert!(!prior.unwrap().current());
    assert!(read().is_err());
}
