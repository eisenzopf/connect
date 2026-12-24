//! A private consultation whose connections the Session's owner admitted, as on
//! a running server.
use super::*;

/// An applied private consultation between person 0, the agent, and person 2.
/// Person 1, the caller, is on hold.
struct Private {
    f: Fixture,
    agent: crate::SessionOfferLease,
    _caller: crate::SessionOfferLease,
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
            _caller: caller,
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
