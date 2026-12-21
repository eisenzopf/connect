//! Real writer confirmations on a controlled signed target. These tests
//! generate physical facts at the adapter seam, not a Core media exchange.
use super::*;
use connect_durable as d;
use connect_protocol::replacement_activation::{
    NativeActivationAudience, NativeActivationBoundary, NativeSequenceCut, PROFILE,
};

mod controls;
mod fixture;
use fixture::Move;

pub(super) async fn confirm_private(
    s: &mut Scene,
    seal: &crate::NativePrivateConsultationSeal,
    parent: &str,
) -> Arc<NativeMediaOrigin> {
    let grant =
        s.f.store
            .native_private_replacement(seal, &s.source, &s.retained)
            .unwrap();
    let draft = Move::accepted_for(s, Some((parent, grant))).await;
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    assert_eq!(origin.runtime_successor_current(), Some(true));
    // Keep the prior physical owner until activation has been confirmed.
    if s.source.runtime_successor_current().is_some() {
        s.source.retire_runtime_successor();
    } else {
        s.f.retire_offer(&s.source);
    }
    origin
}

#[tokio::test]
async fn only_the_committed_target_owns_a_role_and_cannot_reanimate_old_source_grants() {
    let mut scene = Scene::new();
    let draft = Move::accepted(&mut scene).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    let sender = origin.capture_publication_direction().unwrap().unwrap();
    assert!(sender.publication_direction_current());
    assert_eq!(origin.session_offer_live(), None);
    let (_, wake) = origin.runtime_successor_change().unwrap();
    let answer = draft.commit().await;
    origin.confirm_runtime_successor(answer).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), wake)
        .await
        .unwrap();
    let store = &scene.f.store;
    let old = scene.source.connection_id();
    // A replacement retires the source without losing this member.
    {
        let c = scene.f.change_fixture();
        assert_eq!(c.execute("UPDATE connections SET state='retired',generation=generation+1,observed_runtime_id=NULL,observed_at=NULL WHERE id=?1",[old]).unwrap(),1);
    }
    assert_eq!(origin.runtime_successor_current(), Some(true));
    let (_, role) = origin.runtime_successor_change().unwrap();
    let change = |role: &str| {
        let c = scene.f.change_fixture();
        assert_eq!(
            c.execute(
                "UPDATE session_participants SET role=?1 WHERE session_id=?2 AND participant_id=?3",
                params![role, scene.original.session, scene.original.participant]
            )
            .unwrap(),
            1
        );
    };
    change("observer");
    tokio::time::timeout(std::time::Duration::from_secs(1), role)
        .await
        .unwrap();
    assert_eq!(origin.runtime_successor_current(), Some(true));
    assert!(!sender.publication_direction_current());
    assert!(origin.capture_publication_direction().is_err());
    {
        let _held = store.connection().unwrap();
        let read = store
            .try_session_role_media_read(
                std::slice::from_ref(&origin),
                &[],
                &scene.f.cid,
                &scene.original.session,
                &scene.original.participant,
                scene.original.epoch,
            )
            .unwrap();
        let view = read.native(CORE).unwrap().target();
        assert_eq!(view.presence_role, "observer");
        assert_eq!(
            (
                view.connection.revision,
                view.connection.generation,
                view.session.session.topology_revision
            ),
            (2, 2, 18)
        );
    }
    change("speaker");
    assert!(!sender.publication_direction_current());
    let fresh = origin.capture_publication_direction().unwrap().unwrap();
    assert!(fresh.publication_direction_current());
    origin.retire_runtime_successor();
    assert!(!fresh.publication_direction_current());
    assert_eq!(origin.runtime_successor_current(), Some(false));
    assert!(store
        .session_origins(&scene.f.cid, &scene.original.session)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_committed_record_cannot_promote_a_stale_or_foreign_physical_successor() {
    for case in ["generation", "endpoint", "adapter", "retired"] {
        let mut scene = Scene::new();
        let mut draft = Move::accepted(&mut scene).await;
        let _writer = draft.db.clone();
        let origin = draft.origin.clone();
        match case {
            "generation" => draft.body["generation"] = json!(3),
            "endpoint" => draft.body["endpoint_id"] = json!("other"),
            "adapter" => {
                draft.body["native_activation"]["audience"] =
                    json!(NativeActivationAudience::Unsupported {
                        reason: "non-native-adapter".into()
                    })
            }
            _ => origin.retire_runtime_successor(),
        }
        let answer = draft.commit().await;
        assert!(origin.confirm_runtime_successor(answer).is_err(), "{case}");
        assert_ne!(origin.session_offer_live(), Some(true));
    }
}

#[tokio::test]
async fn only_the_installed_credential_owns_the_postcommit_wake() {
    let mut scene = Scene::new();
    let draft = Move::accepted(&mut scene).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    let (_, changed) = origin.runtime_successor_change().unwrap();
    scene.revoke(&scene.original.target.as_ref().unwrap().controller);
    assert_eq!(origin.runtime_successor_current(), Some(true));
    tokio::pin!(changed);
    tokio::select! {biased;
        _=&mut changed=>panic!("the initiating controller no longer owns the media"),
        _=tokio::task::yield_now()=>{},
    }
    scene.revoke(&scene.request.credentials[0]);
    let (_, late) = origin.runtime_successor_change().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        tokio::join!(changed, late);
    })
    .await
    .unwrap();
    assert_eq!(origin.runtime_successor_current(), Some(false));
    assert!(scene.f.store.try_native_media_read(&origin, None).is_err());
    assert!(origin.capture_publication_direction().is_err());
    origin.retire_runtime_successor();
}
