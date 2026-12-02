//! Original control metadata must progress while an unrelated command owns primary SQL.
use super::*;
use crate::AuthorityWait;
use connect_protocol::transitions::TransitionCommand;
use std::{sync::mpsc, time::Duration};

fn command(origin: &NativeHandoffOrigin) -> TransitionCommand {
    let original = origin.request();
    TransitionCommand {
        operation_id: original.operation_id.clone(),
        conversation_id: original.conversation_id.clone(),
        session_id: original.session_id.clone(),
        connection_id: original.connection_id.clone(),
        expected_revision: original.expected_revision,
        intent: original.intent.clone(),
        payload_extensions: original.payload_extensions.clone(),
    }
}

#[test]
fn cold_metadata_origin_context_and_principal_complete_before_primary_release() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    let context = f.store.native_handoff_context(&origin).unwrap();
    let expected = f.store.credential_metadata(&f.keys[0]).unwrap();
    let command = command(&origin);
    let (done, result) = mpsc::sync_channel(1);
    let store = &f.store;
    let key = &f.keys[0];
    let original = &origin;

    std::thread::scope(|scope| {
        let primary = store.connection().unwrap();
        assert_eq!(
            store.try_connection().err().unwrap().message,
            "Current state is busy"
        );
        let worker = scope.spawn(move || {
            let wait = AuthorityWait::new(Duration::from_secs(1));
            let observed = (|| -> connect_protocol::Result<_> {
                let issued = store.native_handoff_origin_with_wait(key, command, &wait)?;
                let context = store.native_handoff_context_with_wait(original, &wait)?;
                let principal = store.native_handoff_credential(original, &wait)?;
                Ok((issued.record_id().to_owned(), context, principal))
            })();
            done.send(observed).unwrap();
        });
        let observed = result.recv_timeout(Duration::from_secs(2));
        drop(primary);
        worker.join().unwrap();
        let (record, actual, principal) = observed
            .expect("cold original, context and principal must return before primary SQL releases")
            .unwrap();
        assert_eq!(record, origin.record_id());
        assert!(context == actual);
        assert_eq!(principal.actor.identity_id, expected.actor.identity_id);
        assert_eq!(principal.actor.expires_at, expected.actor.expires_at);
        assert_eq!(principal.tenant_id, expected.tenant_id);
        assert_eq!(principal.installation_id, expected.installation_id);
        assert_eq!(principal.issued_at, expected.issued_at);
    });
}

#[test]
fn cold_metadata_rechecks_original_and_revocation_and_obeys_observer_budget() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    let wait = AuthorityWait::new(Duration::from_secs(2));
    let mut wrong = command(&origin);
    wrong.connection_id = Some("wrong-connection".into());
    assert!(f
        .store
        .native_handoff_origin_with_wait(&f.keys[0], wrong, &wait)
        .is_err());
    assert!(f
        .store
        .native_handoff_origin_with_wait(&f.keys[1], command(&origin), &wait)
        .is_err());

    let occupied: Vec<_> = (0..4)
        .map(|_| f.store.snapshot_reader.take(None).unwrap())
        .collect();
    let budget = AuthorityWait::new(Duration::from_millis(5));
    assert_eq!(
        f.store
            .native_handoff_credential(&origin, &budget)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(occupied);
    assert!(f.store.native_handoff_credential(&origin, &wait).is_ok());
    wait.cancel();
    assert!(f
        .store
        .native_handoff_context_with_wait(&origin, &wait)
        .is_err());

    let current = AuthorityWait::new(Duration::from_secs(1));
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[0])
        .unwrap();
    assert!(f
        .store
        .native_handoff_context_with_wait(&origin, &current)
        .is_err());
    assert!(f
        .store
        .native_handoff_origin_with_wait(&f.keys[0], command(&origin), &current)
        .is_err());
    assert!(f
        .store
        .native_handoff_credential(&origin, &current)
        .is_err());
}
