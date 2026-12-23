//! A reserved handoff whose connections the Session's owner admitted, as on a
//! running server. No table or view lists them, so only the connections the
//! reservation itself holds can say whether one of them has ended.
use super::super::super::consultation_owner::{Live, Told};
use super::successive::Reserved;
use super::*;
use crate::{ConsultationCommand, ConsultationRecord};
use connect_protocol::transitions::{EffectState, OperationAction, OperationState};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ended {
    Agent,
    Caller,
    Candidate,
    /// The credential of a member who has no part in the handoff.
    UninvolvedCredential,
    /// That member's place in the conversation. The switch names the member
    /// revision it was planned for, so it could not be made any more.
    UninvolvedMember,
}

/// An applied private consultation between person 0, the agent, and person 2.
/// Person 1, the caller, is on hold.
struct Private {
    f: Fixture,
    agent: crate::SessionOfferLease,
    caller: crate::SessionOfferLease,
    consultant: crate::SessionOfferLease,
    record: String,
    controller: String,
}

impl Private {
    async fn new() -> Self {
        let mut f = Fixture::with_identity_kinds(
            vec!["audio".into(), "video".into()],
            [IdentityKind::Ai, IdentityKind::Human, IdentityKind::Human],
        );
        consultation_reads::grant_consultation_scopes(&mut f, true);
        // Before anyone connects: a changed grant ends its connections.
        super::super::handoff_reads::add_policy(&f, 0);
        f.store.load_runtime_memberships().unwrap();
        f.store.endpoint_directory().unwrap();
        let mut offers = Vec::new();
        for actor in 0..3 {
            let request = f.native_request_for(actor, 600, &format!("held-{actor}"));
            offers.push(f.signed_consultation_offer(actor, &request).await);
        }
        let sources = offers
            .iter()
            .map(|offer| offer.origin().clone())
            .collect::<Vec<_>>();
        let (command, _) = consultation_reads::admit_consultation(&f, &sources, None);
        let (origin, controller) = execution_controller(&f, command);
        let request = candidate_request(&f, &origin, "held-consultant", 2);
        let consultant = f.signed_consultation_offer(2, &request).await;
        let (receipt, ()) = establish(
            &f,
            &sources,
            consultant.origin(),
            &origin,
            |_, _, _, _, _| (),
        );
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap();
        // The consultant's public device leaves. The three others remain.
        offers.pop().unwrap().retire();
        f.engage_session();
        let caller = offers.pop().unwrap();
        let agent = offers.pop().unwrap();
        Self {
            f,
            agent,
            caller,
            consultant,
            record: origin.record_id().to_owned(),
            controller,
        }
    }
    fn revoke(&self, credential: &str) {
        let admin = self.f.store.revalidate(&self.f.admin).unwrap();
        self.f.store.revoke(&admin, credential).unwrap();
    }
}

async fn reserved_handoff_after(ended: Ended) {
    let scene = Private::new().await;
    let f = &scene.f;
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let chosen =
        [&scene.agent, &scene.consultant, &scene.caller].map(|offer| offer.origin().clone());
    let live = Live::install(f);
    let reserved = Reserved::new(f, &scene.record, &chosen, 0, &wait);
    let told = live.told();
    let [Told::Decide(turn), Told::Recorded(handoff, ConsultationRecord::Kept)] = told.as_slice()
    else {
        panic!("{told:?}");
    };
    assert_eq!((&turn.consultation, &turn.record), (&scene.record, handoff));
    let people = ConsultationCommand::Handoff {
        from: f.pids[0].clone(),
        to: f.pids[2].clone(),
    };
    assert_eq!(turn.command, people);
    for leg in &reserved.legs {
        assert_eq!(leg.session_offer_live(), Some(true));
    }
    let refuse = || {
        f.store
            .refuse_withdrawn_native_handoff(&reserved.lease)
            .unwrap()
    };
    let read = || {
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: reserved.command.operation_id.clone(),
                },
            )
            .unwrap()
    };
    assert!(!refuse(), "{ended:?}: an intact reservation was refused");
    match ended {
        Ended::Agent => scene.agent.retire(),
        Ended::Caller => scene.caller.retire(),
        Ended::Candidate => scene.consultant.retire(),
        Ended::UninvolvedCredential => scene.revoke(&f.keys[3]),
        Ended::UninvolvedMember => {
            f.remove_member(3);
        }
    }
    let ends = ended != Ended::UninvolvedCredential;
    assert_eq!(refuse(), ends, "{ended:?}");
    // The Session hears once that the handoff is over and the talk goes on.
    let over = ends.then(|| Told::Ended(handoff.clone(), false));
    assert_eq!(live.told(), Vec::from_iter(over), "{ended:?}");
    assert!(!refuse(), "{ended:?}: the refusal was recorded twice");
    if ended == Ended::UninvolvedMember {
        // The service republishes the Session after a removal. Until then
        // nobody can read it, and no service runs here.
        return;
    }
    let settled = read();
    assert!(!refuse());
    assert_eq!(read().revision, settled.revision);
    let expected = if ends {
        (OperationState::Failed, EffectState::Cancelled)
    } else {
        (OperationState::Preparing, EffectState::Prepared)
    };
    assert_eq!((settled.state, settled.effects[0].state), expected);
}

#[tokio::test]
async fn a_reserved_handoff_ends_with_the_connection_of_its_agent() {
    reserved_handoff_after(Ended::Agent).await;
}

#[tokio::test]
async fn a_reserved_handoff_ends_with_the_connection_of_its_caller() {
    reserved_handoff_after(Ended::Caller).await;
}

#[tokio::test]
async fn a_reserved_handoff_ends_with_the_connection_of_its_candidate() {
    reserved_handoff_after(Ended::Candidate).await;
}

#[tokio::test]
async fn a_reserved_handoff_stays_open_when_an_uninvolved_credential_is_revoked() {
    reserved_handoff_after(Ended::UninvolvedCredential).await;
}

#[tokio::test]
async fn a_reserved_handoff_ends_when_an_uninvolved_member_is_removed() {
    reserved_handoff_after(Ended::UninvolvedMember).await;
}

/// ORCH-CONSULT/consultant-fenced. The server ends what the issuer started,
/// so it doesn't need the issuer's permission to end a consultation. A client
/// can't use that: not with its own ID, nor with the server's.
#[tokio::test]
async fn the_server_ends_a_consultation_only_after_its_consultant_is_revoked() {
    let scene = Private::new().await;
    let store = &scene.f.store;
    let consultant = scene.consultant.origin();
    let end = |origin: &NativeMediaOrigin| {
        store.admit_consultation_fenced_return(&scene.controller, &scene.record, origin)
    };
    let forbidden = |result: crate::Result<Option<_>>| {
        assert!(matches!(result, Err(e) if e.code == "forbidden"));
    };
    let issuer = store.revalidate(&scene.controller).unwrap();
    assert!(issuer.permits("session.consult") && !issuer.permits("session.consult.return"));
    forbidden(end(consultant));
    scene.revoke(&scene.f.keys[2]);
    scene.consultant.retire();
    forbidden(end(scene.agent.origin()));
    let (command, row) = end(consultant).unwrap().unwrap();
    assert_eq!(row.command_type, "session.consult.return");
    assert_eq!(end(consultant).unwrap().unwrap().1.record_id, row.record_id);
    store
        .native_consultation_return_origin(&scene.controller, command.clone())
        .unwrap();

    let refused = store
        .admit_transition_command(&scene.controller, command.clone())
        .unwrap_err();
    assert_eq!(refused.code, "invalid-request");
    let own = TransitionCommand {
        operation_id: "my-own-return".into(),
        ..command
    };
    let refused = store.admit_transition_command(&scene.controller, own);
    assert_eq!(refused.unwrap_err().code, "forbidden");
}

/// An ordinary disconnect leaves the consultation to someone's own return.
#[tokio::test]
async fn the_server_does_not_end_a_consultation_whose_consultant_only_disconnected() {
    let scene = Private::new().await;
    scene.consultant.retire();
    let refused = scene.f.store.admit_consultation_fenced_return(
        &scene.controller,
        &scene.record,
        scene.consultant.origin(),
    );
    assert!(matches!(refused, Err(e) if e.code == "forbidden"));
}

/// Another person's revocation doesn't end the consultation. A revoked caller
/// leaves the private talk open (ORCH-CONSULT/remote-fenced).
#[tokio::test]
async fn the_server_does_not_end_a_consultation_because_its_caller_is_revoked() {
    let scene = Private::new().await;
    scene.revoke(&scene.f.keys[1]);
    scene.caller.retire();
    let caller = scene.caller.origin();
    assert!(caller.session_offer_fenced());
    let refused =
        scene
            .f
            .store
            .admit_consultation_fenced_return(&scene.controller, &scene.record, caller);
    assert!(matches!(refused, Err(e) if e.code == "forbidden"));
}
