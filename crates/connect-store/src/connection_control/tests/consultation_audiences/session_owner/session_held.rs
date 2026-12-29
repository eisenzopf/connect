//! A reserved handoff whose connections the Session's owner admitted, as on a
//! running server. No table or view lists them, so only the connections the
//! reservation itself holds can say whether one of them has ended.
use super::super::super::consultation_owner::{Live, Told};
use super::successive::Reserved;
use super::*;
use crate::{ConsultationCommand, ConsultationRecord};
use connect_protocol::transitions::{EffectState, OperationAction, OperationState};

mod given_back;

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
        let (scene, receipt) = Self::switched().await;
        let store = &scene.f.store;
        store.record_native_consultation_decoded(&receipt).unwrap();
        store.complete_native_consultation(&receipt).unwrap();
        scene
    }
    /// The switch is recorded. The consultation has not completed yet.
    async fn switched() -> (Self, crate::NativeConsultationApplied) {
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
        // The consultant's public device leaves. The three others remain.
        offers.pop().unwrap().retire();
        f.engage_session();
        let caller = offers.pop().unwrap();
        let agent = offers.pop().unwrap();
        let scene = Self {
            f,
            agent,
            caller,
            consultant,
            record: origin.record_id().to_owned(),
            controller,
        };
        (scene, receipt)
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
        heard: true,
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

/// The plan and the read for the server's own end, over everyone who is still
/// connected. `None` when somebody's return already ended the consultation.
fn plan_end(
    scene: &Private,
    present: &[&crate::SessionOfferLease],
) -> crate::Result<Option<(crate::NativeReturnRead, Value)>> {
    let store = &scene.f.store;
    let Some(origin) = store.consultation_end_origin(&scene.record, crate::now() + 10)? else {
        return Ok(None);
    };
    let sources = present
        .iter()
        .map(|offer| offer.origin().clone())
        .collect::<Vec<_>>();
    let core = |offer: &crate::SessionOfferLease| offer.origin().runtime_connection_id().to_owned();
    let revisions = present
        .iter()
        .map(|offer| (core(offer), json!(2)))
        .collect::<serde_json::Map<_, _>>();
    let private = [&scene.agent, &scene.consultant].map(core);
    let gone = [&scene.agent, &scene.caller, &scene.consultant]
        .map(core)
        .into_iter()
        .filter(|id| !revisions.contains_key(id))
        .collect::<Vec<_>>();
    let plan = json!({"operation_id":origin.record_id(),"consultation_record_id":scene.record,
        "restore":true,"known_departed_connections":gone,"audience_revision":1,
        "private_connections":private,"activate_muted":null,"receivers":{},
        "expected_receiver_revisions":revisions});
    let read = store.try_native_return_read(&origin, &sources, &[])?;
    Ok(Some((read, plan)))
}
fn lift(
    scene: &Private,
    present: &[&crate::SessionOfferLease],
) -> crate::Result<crate::ConsultationEndApplied> {
    let (read, plan) = plan_end(scene, present)?.expect("the consultation is still private");
    let (attempt, read) = scene.f.store.admit_consultation_end(read, plan.clone())?;
    assert!(read.current());
    drop(read);
    let mut observed = super::super::super::consultation_returns::observation(&plan);
    observed["departed_connections"] = plan["known_departed_connections"].clone();
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    attempt.applied(observed, metadata)
}

/// ORCH-CONSULT/hold-ended. The credential that asked for the consultation is
/// revoked too: the server's end is nobody's operation and needs nobody's
/// rights. Nobody can end the same consultation a second time.
#[tokio::test]
async fn the_server_ends_a_consultation_without_anybodys_credential() {
    let scene = Private::new().await;
    let store = &scene.f.store;
    let hears = |target: &crate::SessionOfferLease, source: &crate::SessionOfferLease| {
        store
            .try_native_media_read(target.origin(), Some(source.origin()))
            .is_ok()
    };
    scene.revoke(&scene.controller);
    scene.revoke(&scene.f.keys[2]);
    let port = store.withdraw_consulted_connection(&scene.record).unwrap();
    assert_eq!(
        port.as_deref(),
        Some(scene.consultant.origin().runtime_connection_id())
    );
    // The adapter has closed the route, but nothing has recorded that yet:
    // the restored call doesn't wait for it.
    let (read, _) = plan_end(&scene, &[&scene.agent, &scene.caller])
        .unwrap()
        .unwrap();
    let [agent, caller] = [&scene.agent, &scene.caller].map(|o| o.origin().connection_id());
    assert!(read.media(caller, Some(agent)).is_some());
    assert!(read.media(agent, Some(caller)).is_some());
    drop(read);
    let receipt = lift(&scene, &[&scene.agent, &scene.caller]).unwrap();
    // The record follows the restored audio. Until then the pair is private.
    assert!(!hears(&scene.caller, &scene.agent));
    store.record_consultation_ended(&receipt).unwrap();
    assert!(hears(&scene.caller, &scene.agent) && hears(&scene.agent, &scene.caller));
    let facts = || -> i64 {
        store
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
                r.get(0)
            })
            .unwrap()
    };
    let before = facts();
    store.record_consultation_ended(&receipt).unwrap();
    assert_eq!(facts(), before, "a repeated receipt was recorded again");
    assert!(store
        .consultation_end_origin(&scene.record, crate::now() + 10)
        .unwrap()
        .is_none());
    use crate::transitions::private_execution::standing;
    let c = store.connection().unwrap();
    assert_eq!(
        standing::recorded(&c, &scene.record).unwrap(),
        Some(standing::Floor::Public)
    );
}

/// Shut off first, restore second.
#[tokio::test]
async fn the_server_does_not_restore_a_call_while_the_consulted_device_can_hear() {
    let scene = Private::new().await;
    let refused = lift(&scene, &[&scene.agent, &scene.caller, &scene.consultant]);
    assert_eq!(refused.unwrap_err().code, "conflict");
    // Leaving that device out of the plan doesn't hide it.
    let refused = lift(&scene, &[&scene.agent, &scene.caller]);
    assert_eq!(refused.unwrap_err().code, "conflict");
    scene
        .f
        .store
        .withdraw_consulted_connection(&scene.record)
        .unwrap();
    lift(&scene, &[&scene.agent, &scene.caller]).unwrap();
}

/// The agent is gone. The caller comes off hold alone, and the plan names both
/// people who left.
#[tokio::test]
async fn the_server_takes_a_caller_off_hold_whose_agent_is_gone() {
    let scene = Private::new().await;
    let store = &scene.f.store;
    scene.agent.retire();
    store.withdraw_consulted_connection(&scene.record).unwrap();
    let receipt = lift(&scene, &[&scene.caller]).unwrap();
    store.record_consultation_ended(&receipt).unwrap();
    assert!(store
        .try_native_media_read(scene.caller.origin(), None)
        .is_ok());
}

/// Everyone who will hear something again is checked for the right they have
/// now, although nobody's right to end the consultation is asked for.
#[tokio::test]
async fn the_server_restores_nobody_whose_right_was_revoked() {
    let scene = Private::new().await;
    scene
        .f
        .store
        .withdraw_consulted_connection(&scene.record)
        .unwrap();
    scene.revoke(&scene.f.keys[1]);
    assert!(lift(&scene, &[&scene.agent, &scene.caller]).is_err());
}

/// A successor reads the recorded end back: the consultation is over, and
/// nothing can end it again or make it private again.
#[tokio::test]
async fn an_ended_consultation_stays_ended_after_a_restart() {
    use crate::transitions::private_execution::standing;
    let scene = Private::new().await;
    let store = &scene.f.store;
    store.withdraw_consulted_connection(&scene.record).unwrap();
    let receipt = lift(&scene, &[&scene.agent, &scene.caller]).unwrap();
    store.record_consultation_ended(&receipt).unwrap();
    let Private { f, record, .. } = scene;
    let next = f.restart();
    let store = &next.store;
    let c = store.connection().unwrap();
    assert_eq!(
        standing::recorded(&c, &record).unwrap(),
        Some(standing::Floor::Public)
    );
    drop(c);
    let origin = store.consultation_end_origin(&record, crate::now() + 10);
    assert!(origin.unwrap().is_none());
    // The process that saw it end is gone, and its receipt with it.
    assert!(store.record_consultation_ended(&receipt).is_err());
}

/// Another person's revocation doesn't end the consultation. A revoked caller
/// leaves the private talk open (ORCH-CONSULT/remote-fenced).
#[tokio::test]
async fn the_server_does_not_end_a_consultation_because_its_caller_is_revoked() {
    let scene = Private::new().await;
    scene.revoke(&scene.f.keys[1]);
    scene.caller.retire();
    assert!(scene.caller.origin().session_offer_fenced());
    let refused = lift(&scene, &[&scene.agent, &scene.consultant]);
    assert_eq!(refused.unwrap_err().code, "conflict");
    let store = &scene.f.store;
    for (target, source) in [
        (&scene.agent, &scene.consultant),
        (&scene.consultant, &scene.agent),
    ] {
        store
            .try_native_media_read(target.origin(), Some(source.origin()))
            .unwrap();
    }
}
