//! A record that a private provider was given stays held for each read of it.
use super::*;
use crate::{AuthorityMode, AuthorityScope};

pub(super) fn ready_shared_record(f: &Fixture) -> (String, crate::records::RecordScope) {
    ready_record_for(f, &[0, 2])
}

/// A finished record that exactly these members may read.
pub(in crate::connection_control::tests) fn ready_record_for(
    f: &Fixture,
    members: &[usize],
) -> (String, crate::records::RecordScope) {
    use crate::records::{
        RecordBytes, RecordContextData, RecordContextInput, RecordContextProjector,
        RecordSourceEpoch,
    };
    struct Project;
    impl RecordContextProjector for Project {
        fn project(&self, selected: RecordContextInput) -> crate::Result<RecordContextData> {
            assert!(selected.allowed_sources.contains("document"));
            Ok(RecordContextData {
                body: selected.bytes.body,
                content_hash: selected.handle.body_hash,
                valid_until: None,
            })
        }
    }
    f.store.install_record_context_projector(Arc::new(Project));
    let delegate = f.store.revalidate(&f.keys[2]).unwrap();
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionInvite {
                request_id: "private-record-source".into(),
                conversation_id: f.cid.clone(),
                participant_id: delegate.identity_id,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("record source Session");
    };
    // The test Session host answers accept and end, not a cancellation.
    f.store
        .execute(
            &f.keys[2],
            &Operation::SessionAccept {
                request_id: "private-record-source-answer".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionEnd {
                request_id: "private-record-source-terminal".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let uuid = f.store.pending_record_intents(1).unwrap().pop().unwrap();
    let mut scope = None;
    assert!(f
        .store
        .finalize_record_intent(&uuid, |intent| {
            scope = Some(intent.scope.clone());
            let bytes = RecordBytes {
                uuid: uuid.clone(),
                body: serde_json::to_vec(&json!({"uuid":uuid,"subject":"private Record custody"}))
                    .unwrap(),
                manifest: serde_json::to_vec(&json!({"policy":"connect-session-metadata-v1",
                    "sources":[{"id":"document","target":{"kind":"document"}}]}))
                .unwrap(),
            };
            let epochs = members
                .iter()
                .map(|&index| RecordSourceEpoch {
                    source_group: "session".into(),
                    participant_id: f.pids[index].clone(),
                    membership_epoch: 1,
                })
                .collect();
            Ok((bytes, epochs))
        })
        .unwrap());
    (uuid, scope.unwrap())
}

#[test]
fn private_provider_keeps_exact_record_custody_through_export_and_memory_io() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let (uuid, record_scope) = ready_shared_record(&f);
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _created = created(&f, &context, "private-record-memory");
    let export = export_attempt(&f, &context);
    let read = f.store.try_private_provider_export_read(&export).unwrap();
    assert!(read.json().unwrap().contains("private Record custody"));
    let writer = AuthorityScope::record(&uuid, AuthorityMode::Write).unwrap();
    let unrelated =
        AuthorityScope::record(&uuid::Uuid::new_v4().to_string(), AuthorityMode::Write).unwrap();
    drop(f.store.try_acquire_authority(&[unrelated]).unwrap());
    assert_eq!(
        f.store
            .try_acquire_authority(std::slice::from_ref(&writer))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(read);

    let applied = Arc::new(export.delivered());
    f.store.record_private_provider_delivered(&applied).unwrap();
    let store = &f.store;
    let read = store
        .try_private_provider_media_read(&context, &applied)
        .unwrap();
    assert_eq!(
        store
            .try_acquire_authority(std::slice::from_ref(&writer))
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(read);
    drop(store.try_acquire_authority(&[writer]).unwrap());
    let record = store
        .read_record(&record_scope, Some(&uuid), None, None)
        .unwrap()
        .unwrap();
    let handle = record.handle.clone();
    drop(record);
    store
        .mutate_record(
            &record_scope,
            "private-record-mutation",
            crate::records::RecordMutationKind::Delete,
            "private-record-mutation-fingerprint",
            &handle,
            |_| Ok(None),
        )
        .unwrap()
        .unwrap();
    assert!(store
        .try_private_provider_media_read(&context, &applied)
        .is_err());
}
