//! Observation sources of owner-path sessions (D6): bound to the accepted
//! origin; the owner answers liveness and memory; authority and the applied
//! selections are re-checked against the authority tables and the history.
//! Controlled Store custody, not physical provider capture.
use super::receipts::receipt;
use super::*;
use crate::{OwnedAssistantMemory, SessionObservationActivity, SessionObservationSource};
use connect_protocol::{events::*, membership::*, messages::*, Outcome};
use std::sync::atomic::{AtomicBool, Ordering};

/// A fixture owner: live until `end`.
struct Owner {
    delivery: String,
    live: AtomicBool,
}
impl OwnedAssistantMemory for Owner {
    fn deliveries(&self) -> Option<Vec<String>> {
        self.live
            .load(Ordering::Acquire)
            .then(|| vec![self.delivery.clone()])
    }
}
struct Current;
impl SessionObservationActivity for Current {
    fn check(&self) -> connect_protocol::Result<()> {
        Ok(())
    }
}

fn publisher(f: &Fixture) -> String {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "session.observation.publish".into(),
        "session.observation.publish.any".into(),
    ]);
    f.store
        .issue(
            &f.store.revalidate(&f.keys[0]).unwrap().identity_id,
            scope,
            crate::now() + 600,
        )
        .unwrap()
        .id
}
fn caps() -> ObservationCapabilities {
    ObservationCapabilities {
        transcript: true,
        ..Default::default()
    }
}
fn bind(
    f: &Fixture,
    publisher: &str,
    index: &crate::AssistantReceiptIndex,
    owner: &Arc<Owner>,
) -> connect_protocol::Result<SessionObservationSource> {
    f.store.bind_owned_assistant_observation_source(
        publisher,
        &index.delivery,
        "call-1",
        index.observation.clone(),
        owner.clone(),
        caps(),
        Arc::new(Current),
        None,
    )
}
fn owned(f: &Fixture, index: &crate::AssistantReceiptIndex) -> Arc<Owner> {
    f.store
        .record_assistant_reference(&index.delivery, "call-1")
        .unwrap();
    Arc::new(Owner {
        delivery: index.delivery.clone(),
        live: AtomicBool::new(true),
    })
}
fn transcript() -> ObservationDraft {
    ObservationDraft::Transcript {
        text: "provider content derived from its memory".into(),
        completeness: TranscriptCompleteness::Interim,
        turn_id: None,
        fragment_id: None,
    }
}
fn page(f: &Fixture) -> ObservationPage {
    f.store
        .session_observations(&f.keys[0], &f.cid, "session", ObservationQuery::default())
        .unwrap()
}

#[test]
fn an_owned_source_is_the_accepted_generation_and_audience_and_cannot_be_rebound_as_generic() {
    let (f, target, endpoint, _) = setup(true);
    let index = receipt(&f, &target, &endpoint, "observed");
    let owner = owned(&f, &index);
    let publisher = publisher(&f);
    let source = bind(&f, &publisher, &index, &owner).unwrap();
    f.store
        .publish_owned_assistant_observation(&source, "event-one", transcript())
        .unwrap();
    let page = page(&f);
    assert_eq!(page.observations.len(), 1);
    let item = &page.observations[0];
    assert_eq!(item.connection_id, index.connection_id);
    assert_eq!(item.generation, index.generation);
    assert_eq!(item.source.correlation_id, index.delivery);
    let members = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .filter(|p| p.active)
        .map(|p| p.participant_id)
        .collect::<Vec<_>>();
    // Counter: the receipt's delivery ID is reserved from generic sources.
    assert_eq!(
        f.store
            .bind_session_observation_source(
                &publisher,
                &index.connection_id,
                "vapi",
                &index.delivery,
                &members,
                caps(),
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    // Counter: a credential without publication rights cannot bind.
    assert_eq!(
        bind(&f, &f.keys[0], &index, &owner).unwrap_err().code,
        "forbidden"
    );
}

#[test]
fn an_ended_owner_stops_publishing_and_hides_the_buffer_while_the_native_source_stays_current() {
    let (f, target, endpoint, _) = setup(true);
    let index = receipt(&f, &target, &endpoint, "ended");
    let owner = owned(&f, &index);
    let source = bind(&f, &publisher(&f), &index, &owner).unwrap();
    f.store
        .publish_owned_assistant_observation(&source, "event-one", transcript())
        .unwrap();
    assert_eq!(page(&f).observations.len(), 1);
    owner.live.store(false, Ordering::Release);
    assert!(f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap()
        .current());
    assert!(f
        .store
        .publish_owned_assistant_observation(&source, "event-two", transcript())
        .is_err());
    let current = page(&f);
    assert!(current.routes.is_empty() && current.observations.is_empty());
    // Counter: a closed owner cannot bind a new source.
    assert_eq!(
        bind(&f, &publisher(&f), &index, &owner).unwrap_err().code,
        "forbidden"
    );
}

#[test]
fn revoked_history_hides_buffered_derived_content_without_retiring_the_native_source() {
    let (f, target, endpoint, _) = setup(true);
    let Outcome::Accepted { message_id, .. } = f
        .store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "source".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text(
                    MessageAudience::Participants(vec![f.pids[0].clone()]),
                    "revocable model memory",
                ),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let MembershipOutcome::Sharing { sharing_id, .. } = f
        .store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "share-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.keys[0], &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::ShareHistory {
                    resources: vec![ContentRef {
                        kind: ContentKind::Message,
                        id: message_id,
                    }],
                    participants: f.pids.iter().skip(1).cloned().collect(),
                    provenance: "fixture source grant".into(),
                },
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let index = receipt(&f, &target, &endpoint, "revoked-history");
    let owner = owned(&f, &index);
    let source = bind(&f, &publisher(&f), &index, &owner).unwrap();
    f.store
        .publish_owned_assistant_observation(&source, "event-one", transcript())
        .unwrap();
    assert_eq!(page(&f).observations.len(), 1);
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "revoke-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.keys[0], &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::RevokeHistoryShare { sharing_id },
            },
        )
        .unwrap();
    assert!(f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap()
        .current());
    assert!(f
        .store
        .publish_owned_assistant_observation(&source, "event-two", transcript())
        .is_err());
    let current = page(&f);
    assert!(current.observations.is_empty() && current.routes.is_empty());
}
