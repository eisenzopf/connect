//! Exercise the ordinary HTTP dispatcher. A controlled model attachment
//! supplies a deterministic pause between fencing and receipt publication.
use super::*;
use crate::session_runtime::{
    durable_keys::provision, durable_open::TestStore, operation_wire_fixture::signed,
};
use crate::{Service, StoreCredentialBinding, StoreValidator};
use connect_durable::session_journal::{Entry, Phase};
use connect_protocol::{
    events::{EventQuery, JournalData},
    membership::{MemberView, MembershipAction, MembershipRequest},
    provisioning::IdentityKind,
    session_control::{Action, Request},
};
use connect_store::Scope;
use rvoip_auth_core::{bearer::ValidatedBearer, BearerValidator};
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};

async fn issue(
    world: &TestStore,
    id: &str,
    scope: Scope,
) -> (ValidatedBearer, StoreCredentialBinding) {
    let token = world
        .store
        .issue(id, scope, chrono::Utc::now().timestamp() + 600)
        .unwrap();
    let credential = StoreValidator::canonical(world.store.clone())
        .validate_credential(&token.token)
        .await
        .unwrap();
    let binding = StoreCredentialBinding::from_validated(&world.store, &credential).unwrap();
    (credential, binding)
}

async fn setup(world: &TestStore) -> (Arc<Service>, MemberView, Value) {
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    let peer = world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id != world.owner)
        .unwrap();
    for id in [&world.owner, &peer.identity_id] {
        provision(&world.store, &runtime.durable, id).await.unwrap();
    }
    let invite = Request {
        operation_id: "open".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        expected_revision: None,
        by_participant: None,
        action: Action::Invite {
            participants: vec![peer.participant_id.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    service
        .canonical_session_held(world.key.clone(), invite, None, None, None)
        .await
        .unwrap();
    let view = world
        .store
        .session_view(&world.key, &world.conversation, "session")
        .unwrap();
    let request = json!({"v":2,"type":"session.end","id":"close","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","operation_id":"end",
        "expected_revision":view.topology_revision,"payload":{"reason_code":200,"reason":"cleared"}});
    (service, peer, request)
}

async fn http(
    service: &Arc<Service>,
    binding: &StoreCredentialBinding,
    request: &Value,
    expected: u16,
) -> Value {
    let envelope = Envelope::from_value(request.clone()).unwrap();
    let (status, response) = service
        .execute_canonical_http(binding.clone(), envelope)
        .await
        .unwrap();
    let first = &response.envelopes[0];
    assert_eq!(status, expected, "{first}");
    assert_eq!(
        first["type"],
        if expected == 200 {
            "operation.updated"
        } else {
            "error"
        }
    );
    first["payload"].clone()
}

fn status(world: &TestStore) -> Value {
    json!({"v":2,"type":"operation.get","id":"query","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","payload":{"operation_id":"end"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_replay_checks_the_current_command_and_frozen_audience() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("replay.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let cursor = world.cursor();
    let (signed_reader, operator) = issue(&world, &world.owner, Scope::operator()).await;
    let answer = http(&service, &operator, &request, 200).await;
    assert_eq!(answer["state"], "completed");
    assert_eq!(answer["command_type"], "session.end");
    let original = end_facts(&service, "end").await;
    assert_settled(
        &original,
        &[
            address(&world, &peer),
            address(&world, &member(&world, &world.owner)),
        ],
    );
    let query = status(&world);
    let observed = http(&service, &operator, &query, 200).await;
    assert_eq!(observed["record_id"], answer["record_id"]);
    assert_eq!(observed["result"], answer["result"]);
    assert_eq!(
        signed(&service, &world, signed_reader, &request).await["payload"],
        answer
    );
    let (_, end_only) = issue(
        &world,
        &world.owner,
        Scope {
            operations: vec!["session.end".into()],
            recipients: vec!["*".into()],
        },
    )
    .await;
    assert_eq!(http(&service, &end_only, &request, 200).await, answer);
    http(&service, &end_only, &query, 403).await;
    let mut altered = request.clone();
    altered["payload"]["reason"] = json!("different");
    http(&service, &operator, &altered, 409).await;
    let (_, narrow) = issue(
        &world,
        &world.owner,
        Scope::collaboration(vec![world.owner.clone()]),
    )
    .await;
    for message in [&request, &altered, &query] {
        http(&service, &narrow, message, 403).await;
    }
    assert_eq!(http(&service, &operator, &request, 200).await, answer);
    // One private issue pair and one public settlement carry this end. Every
    // replay and refusal above left them, and the signed audience, unchanged.
    assert_eq!(end_facts(&service, "end").await, original);
    assert_eq!(ended_events(&world, &cursor), 1);
    // Session end has no separate accepted/updated notices.
    assert!(world.operation_events(&cursor).is_empty());
    let runtime = service.canonical_runtime.get().unwrap();
    let saved = runtime.session_operation(&world.owner, "end").unwrap();
    assert_eq!(answer["record_id"], saved.record_id);
    runtime.stop.cancel();
}

/// Every Session fact of one end, oldest first.
async fn end_facts(service: &Arc<Service>, operation: &str) -> Vec<Entry> {
    let runtime = service.canonical_runtime.get().unwrap();
    let facts = runtime
        .durable
        .read(|r| r.session_recovery(0, 64))
        .await
        .unwrap()
        .value;
    assert!(facts.len() < 64, "fixture must inspect the whole journal");
    let Some(first) = facts.iter().find_map(|row| match &row.fact.phase {
        Phase::Admission { mutation_id, .. } | Phase::Immediate { mutation_id, .. }
            if mutation_id == operation =>
        {
            Some(row.seq)
        }
        _ => None,
    }) else {
        return Vec::new();
    };
    facts
        .into_iter()
        .filter(|row| match &row.fact.phase {
            Phase::Admission { mutation_id, .. } | Phase::Immediate { mutation_id, .. } => {
                mutation_id == operation
            }
            Phase::Attempt { original_seq }
            | Phase::Settlement { original_seq, .. }
            | Phase::Final { original_seq }
            | Phase::Unknown { original_seq, .. }
            | Phase::Observation { original_seq } => *original_seq == first,
            Phase::BatchAttempt { .. } => unreachable!("a stored attempt names its original"),
        })
        .collect()
}

/// An issued end whose outcome is not recorded: the private pair alone.
fn assert_issued(facts: &[Entry]) {
    let [admission, attempt] = facts else {
        panic!("expected the private issue pair, got {}", facts.len())
    };
    assert!(matches!(admission.fact.phase, Phase::Admission { .. }));
    assert!(matches!(attempt.fact.phase, Phase::Attempt { .. }));
    assert!(admission.fact.deliveries.is_empty() && attempt.fact.deliveries.is_empty());
}

/// One admission, one attempt and one terminal settlement, addressed to
/// exactly `audience` as (principal, membership epoch).
fn assert_settled(facts: &[Entry], audience: &[(i64, i64)]) {
    let [issue @ .., ended] = facts else {
        panic!("the end has no facts")
    };
    assert_issued(issue);
    assert!(
        matches!(ended.fact.phase, Phase::Settlement { attempt_seq, terminal: true, .. }
        if attempt_seq == issue[1].seq)
    );
    let mut addressed: Vec<_> = ended
        .fact
        .deliveries
        .iter()
        .map(|d| (d.recipient_k, d.membership_epoch.unwrap()))
        .collect();
    addressed.sort_unstable();
    let mut expected = audience.to_vec();
    expected.sort_unstable();
    assert_eq!(addressed, expected);
}

/// The journal address of a current member.
fn address(world: &TestStore, member: &MemberView) -> (i64, i64) {
    let keys = world
        .store
        .identity_durable_keys(&member.identity_id)
        .unwrap();
    (
        keys.keys.unwrap().1,
        i64::try_from(member.membership_epoch).unwrap(),
    )
}

fn member(world: &TestStore, identity: &str) -> MemberView {
    world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id == identity)
        .unwrap()
}

/// Ended events of this Session that the owner can read after `cursor`.
fn ended_events(world: &TestStore, cursor: &str) -> usize {
    let page = world
        .store
        .conversation_events(
            &world.key,
            &world.conversation,
            EventQuery {
                after: Some(cursor.into()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!page.resync_required && !page.has_more);
    page.events
        .iter()
        .filter(|e| matches!(&e.data, JournalData::SessionEnded(v) if v.session.id == "session"))
        .count()
}

/// Count the Core teardowns (physical dispatches) of `session` so far.
fn core_ends(
    events: &mut tokio::sync::broadcast::Receiver<rvoip_core::Event>,
    session: &str,
) -> usize {
    use tokio::sync::broadcast::error::TryRecvError;
    let mut ended = 0;
    loop {
        match events.try_recv() {
            Ok(rvoip_core::Event::SessionEnded { session_id, .. }) => {
                ended += usize::from(session_id.as_str() == session)
            }
            Ok(_) => {}
            Err(TryRecvError::Empty) => return ended,
            Err(error) => panic!("Core event stream {error:?}"),
        }
    }
}

/// Send a request that must be refused, whatever the refusal is.
async fn refused(
    service: &Arc<Service>,
    binding: &StoreCredentialBinding,
    request: &Value,
) -> (u16, Value) {
    let (status, response) = service
        .execute_canonical_http(
            binding.clone(),
            Envelope::from_value(request.clone()).unwrap(),
        )
        .await
        .unwrap();
    let first = &response.envelopes[0];
    assert!(status >= 400, "{first}");
    assert_eq!(first["type"], "error", "{first}");
    (status, first["payload"].clone())
}

mod core_busy;
mod queued;
mod same_id;
