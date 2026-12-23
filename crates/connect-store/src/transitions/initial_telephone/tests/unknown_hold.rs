//! What a call holds after the process that dialled it is gone. This records
//! today's behaviour for docs/developer/telephone-unknown-settlement.md. The
//! settlement change turns the refusals below into admissions after a release.
use super::*;
use crate::connection_control::occupied_connections;
use connect_protocol::{
    connection_control::{OfferIntent, PrepareRequest},
    provisioning::EndpointTransport,
};
use session_control::Action;

/// What a client still has after the server process is gone.
struct Caller {
    keys: Vec<String>,
    parts: Vec<String>,
    request: session_control::Request,
    /// The telephones of the second and third member.
    policies: [InitialTelephonePolicy; 2],
}
impl Caller {
    fn invitation(&self, session: &str, targets: &[usize]) -> session_control::Request {
        let mut request = self.request.clone();
        request.operation_id = format!("invite-{session}");
        request.session_id = session.into();
        if let Action::Invite { participants, .. } = &mut request.action {
            *participants = targets.iter().map(|t| self.parts[*t].clone()).collect();
        }
        request
    }
    fn command(
        &self,
        store: &Store,
        actor: usize,
        request: &session_control::Request,
    ) -> Result<Outcome> {
        let request = request.clone();
        store.execute(&self.keys[actor], &Operation::SessionControl { request })
    }
    fn dial(
        &self,
        store: &Store,
        request: &session_control::Request,
        target: usize,
    ) -> Result<InitialTelephoneOrigin> {
        store.prepare_initial_telephone(
            &self.keys[0],
            request.clone(),
            &self.parts[target],
            self.policies[target - 1].clone(),
        )
    }
    /// Reach the point where an INVITE may have left.
    fn begin_dial(&self, store: &Store, request: &session_control::Request) -> String {
        let origin = self.dial(store, request, 1).unwrap();
        let attempt = store
            .begin_initial_telephone_allocation(&origin)
            .unwrap()
            .unwrap();
        let attempt = Arc::new(attempt);
        let session = &request.session_id;
        store
            .record_initial_telephone_allocation(
                &attempt,
                &format!("core-{session}"),
                &format!("wire-{session}@fixture"),
            )
            .unwrap();
        store
            .begin_initial_telephone_signaling(attempt)
            .unwrap()
            .unwrap();
        origin.operation_id().into()
    }
}
fn state(store: &Store, key: &str, operation: &str) -> OperationState {
    store
        .execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: operation.into(),
            },
        )
        .unwrap()
        .state
}

fn occupied(store: &Store) -> usize {
    occupied_connections(&store.connection().unwrap()).unwrap()
}

#[test]
fn a_lost_dial_keeps_its_connection_slot_and_its_session_after_every_restart() {
    let Fixture {
        packet_scope,
        _session_host: mut host,
        _dir,
        mut store,
        ids,
        keys,
        parts,
        request,
        policy,
    } = Fixture::new();
    let other = InitialTelephonePolicy {
        endpoint_id: crate::provisioning::endpoint_fixture::verified(
            &store,
            &keys[0],
            &ids[2],
            "other-phone",
            "phone",
            EndpointTransport::Telephone,
            "+15555550122",
        ),
        endpoint_credential_id: keys[2].clone(),
        ..policy.clone()
    };
    let caller = Caller {
        keys,
        parts,
        request,
        policies: [policy, other],
    };
    let invite = |session: &str, targets: &[usize]| {
        let request = caller.invitation(session, targets);
        caller.command(&store, 0, &request).unwrap();
        request
    };
    // Two Sessions invite two phones each and lose the first dial. The
    // other two Sessions never dial before the loss.
    let first = invite("first-session", &[1, 2]);
    let second = invite("second-session", &[1, 2]);
    let untouched = invite("untouched-session", &[1]);
    let browser = invite("browser-session", &[2]);
    let accept = session_control::Request {
        operation_id: "accept-browser".into(),
        by_participant: Some(caller.parts[2].clone()),
        expected_revision: Some(0),
        action: Action::Accept {
            capabilities: json!({"audio":["g.711-mu"]}),
        },
        ..browser.clone()
    };
    caller.command(&store, 2, &accept).unwrap();
    let endpoint = crate::provisioning::endpoint_fixture::verified(
        &store,
        &caller.keys[0],
        &ids[0],
        "caller-desktop",
        "desktop",
        EndpointTransport::Quic,
        "quic://localhost:4444",
    );
    // A refusal is the recorded answer to its request, so each try is new.
    let prepare = |id: &str| Operation::ConnectionPrepare {
        request: PrepareRequest::new(
            OfferIntent {
                operation_id: format!("prepare-{id}"),
                conversation_id: browser.conversation_id.clone(),
                session_id: browser.session_id.clone(),
                connection_id: format!("connection-{id}"),
                by_participant: Some(caller.parts[0].clone()),
                expected_revision: Some(0),
                offer: json!({"substrate":"quic","capabilities":{},"streams_offered":[
                    {"id":"audio","kind":"audio","direction":"sendrecv",
                     "codec_preferences":["g.711-mu"]}]}),
            },
            endpoint.clone(),
        ),
    };
    let key = &caller.keys[0];
    assert_eq!(occupied(&store), 0);
    let dials = [&first, &second].map(|request| caller.begin_dial(&store, request));
    for operation in &dials {
        assert_eq!(state(&store, key, operation), OperationState::Preparing);
    }
    drop(packet_scope);

    for restart in 1..=2 {
        let path = store.path.clone();
        drop(store);
        let saved = host.stop_for_restart();
        store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        host = store.restored_session_host_for_test(saved, key);

        for operation in &dials {
            let now = state(&store, key, operation);
            assert_eq!(now, OperationState::Unknown, "restart {restart}");
        }
        // One slot of the whole installation for each lost dial.
        assert_eq!(occupied(&store), 2, "restart {restart}");
        // With the limit full of lost dials, unrelated Sessions are refused.
        store.limits.connections = 2;
        let phone = caller.dial(&store, &untouched, 1).err().unwrap();
        assert_eq!(phone.code, "capacity-exceeded", "restart {restart}");
        let native = store
            .execute(key, &prepare(&format!("full-{restart}")))
            .unwrap_err();
        assert_eq!(native.code, "capacity-exceeded", "restart {restart}");
        store.limits.connections = Limits::default().connections;
        // Room elsewhere does not help the Session that lost its dial.
        for lost in [&first, &second] {
            let (cid, sid) = (&lost.conversation_id, &lost.session_id);
            let refused = caller.dial(&store, lost, 2).err().unwrap();
            assert_eq!(refused.code, "reconciliation-required", "restart {restart}");
            // Ending the Session asks this before it can finish.
            let ending = store.require_session_provider_releases(cid, sid);
            assert_eq!(ending.unwrap_err().code, "reconciliation-required");
        }
        store
            .require_session_provider_releases(&untouched.conversation_id, &untouched.session_id)
            .unwrap();
    }
    // One free slot each admits both kinds of request, so the refusals above
    // came from the lost dials and nothing else.
    store.limits.connections = 3;
    store.execute(key, &prepare("free")).unwrap();
    store.limits.connections = 4;
    caller.dial(&store, &untouched, 1).unwrap();
}
