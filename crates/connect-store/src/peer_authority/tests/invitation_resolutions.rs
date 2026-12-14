use super::*;
use crate::{SessionInvitationDecision, SessionInvitationResolution};
use std::{
    future::Future,
    pin::pin,
    task::{Context, Waker},
};

#[test]
fn a_second_route_committing_after_registration_keeps_the_exact_original_receipt() {
    for reject in [false, true] {
        let f = Fixture::new(600);
        f.store.load_runtime_memberships().unwrap();
        let (host, invite, mut claim) = owned_invitation(&f);
        if reject {
            claim.decision = SessionInvitationDecision::Reject {
                by_participant: Some(claim.source.target_participant_id().into()),
                reason_code: 486,
                reason: "busy".into(),
            };
        }
        let record: String = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT record_id FROM operations WHERE operation_id=?1",
                [&invite.operation_id],
                |r| r.get(0),
            )
            .unwrap();
        let batch = || f.store.session_invitation_batch(&record).unwrap().unwrap();
        let live = f
            .store
            .session_invitation_delivery(&invite.session_id, &record)
            .unwrap()
            .unwrap();
        let checked = batch().resolve(&f.store).unwrap().remove(0);
        assert_eq!(checked, (claim.source.clone(), None));
        let resolution = || f.store.session_invitation_resolution(&checked.0).unwrap();
        assert_eq!(resolution(), None);
        // One route is waiting and a second has not yet registered a hint.
        let held = checked.0.watch(&invite.session_id).unwrap();
        let mut hint = pin!(held.invalidated());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(hint.as_mut().poll(&mut cx).is_pending());
        let mut request = f.request.clone();
        request.command = PeerCommand::SessionInvitationDecision(claim.clone());
        let proof = f.admit(&request).unwrap();
        assert!(f
            .store
            .apply_session_invitation_decision(&f.user, claim.clone(), &proof, &|| false)
            .is_err());
        assert!(hint.as_mut().poll(&mut cx).is_pending());
        assert!(held.committed().is_none());
        assert_eq!(resolution(), None);
        let committed = f
            .store
            .apply_session_invitation_decision(&f.user, claim.clone(), &proof, &|| true)
            .unwrap();
        drop(proof);
        assert!(hint.as_mut().poll(&mut cx).is_ready());
        assert_eq!(
            live.sources()[0].committed(),
            Some(&SessionInvitationResolution::Decided(Box::new(
                committed.clone()
            )))
        );
        assert_eq!(
            live.resolve(&f.store).unwrap(),
            vec![(claim.source.clone(), Some(committed.clone()))]
        );
        {
            let _busy = f.store.connection().unwrap();
            assert_eq!(
                held.committed(),
                Some(&SessionInvitationResolution::Decided(Box::new(
                    committed.clone()
                )))
            );
        }
        assert!(checked.0.watch(&invite.session_id).is_none());
        assert_eq!(
            resolution(),
            Some(SessionInvitationResolution::Decided(Box::new(
                committed.clone()
            )))
        );
        assert_eq!(
            batch().resolve(&f.store).unwrap(),
            vec![(claim.source.clone(), Some(committed.clone()))]
        );
        let mut caller = relay_caller_request(&f, &host, claim.source.clone());
        let proof = f.admit(&caller).unwrap();
        assert_eq!(
            f.store
                .session_invitation_relay_with_peer(&claim.source, &host, &proof)
                .unwrap(),
            (invite.operation_id, committed)
        );
        drop(proof);
        caller.command = PeerCommand::Binding;
        let proof = f.admit(&caller).unwrap();
        assert_eq!(
            f.store
                .session_invitation_relay_with_peer(&claim.source, &host, &proof)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}
