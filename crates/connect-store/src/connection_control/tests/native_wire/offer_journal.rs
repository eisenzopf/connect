//! Runtime operation visibility through the real Session audience and event page.
use super::Fixture;
use crate::{
    runtime_journal::{offer, MARKER},
    RuntimeJournalEntry,
};
use connect_protocol::events::{EventQuery, SnapshotQuery};
use serde_json::{json, Value};

#[test]
fn linked_offer_uses_original_actor_incarnation_and_complete_recipient_grant() {
    let f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let peer = f.store.revalidate(&f.keys[1]).unwrap();
    let member = crate::audience::member(
        &f.store.connection().unwrap(),
        &actor.identity_id,
        &f.cid,
        true,
    )
    .unwrap();
    let mut names = vec![actor.identity_id.clone(), peer.identity_id.clone()];
    names.sort();
    let start = f
        .store
        .conversation_snapshot(
            &f.keys[0],
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor;
    let mut body = json!({
        "record_id":"record-7","operation_id":"signed-7","session_id":"session",
        "connection_id":"connection-7","command_type":"connection.offer",
        "accepted_revision":1,"state":"accepted", "offer_subjects":names
    });
    let event = |revision, data: &Value| RuntimeJournalEntry {
        id: format!("rt-record-7-{revision}-0"),
        recipient: actor.identity_id.clone(),
        conversation_id: f.cid.clone(),
        kind: if revision == 1 {
            "operation_accepted"
        } else {
            "operation_updated"
        }
        .into(),
        data_json: data.to_string(),
        resource_revision: revision,
        membership: Some((member.participant_id.clone(), member.membership_epoch)),
    };
    let accepted = event(1, &body);
    body.as_object_mut().unwrap().remove("offer_subjects");
    body["state"] = json!("completed");
    let done = event(2, &body);
    assert_eq!(
        f.store.append_runtime_journal(&[accepted, done]).unwrap(),
        2
    );
    let delivered = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            EventQuery {
                after: Some(start),
                limit: Some(50),
                ..Default::default()
            },
        )
        .unwrap();
    let events: Vec<_> = delivered
        .events
        .iter()
        .filter(|e| e.operation_id.as_deref() == Some("signed-7"))
        .collect();
    assert_eq!(events.len(), 2, "{delivered:?}");
    assert_eq!(events[1].revision, 2);
    let public = serde_json::to_string(&events).unwrap();
    assert!(!public.contains("offer_subjects") && !public.contains(&peer.identity_id));
    let c = f.store.connection().unwrap();
    body[MARKER] = json!(true);
    let epoch = member.membership_epoch;
    let check = |user: &crate::Actor, pid: &str, epoch, body: &Value| {
        offer::visible(&c, user, &f.cid, pid, epoch, body).unwrap()
    };
    let pid = &member.participant_id;
    assert!(check(&actor, pid, epoch, &body));
    assert!(!check(&peer, pid, epoch, &body));
    assert!(!check(&actor, pid, epoch + 1, &body));
    assert!(!check(&actor, &f.pids[1], epoch, &body));
    for (key, bad) in [
        ("record_id", json!("other")),
        ("operation_id", json!("other")),
        ("connection_id", json!("other")),
        ("session_id", json!("other")),
        ("accepted_revision", json!(2)),
        ("command_type", json!("connection.replace")),
    ] {
        let mut changed = body.clone();
        changed[key] = bad;
        assert!(!check(&actor, pid, epoch, &changed), "{key}");
    }
    for allowed in ["operation.get", "connection.offer"] {
        let mut restricted = actor.clone();
        restricted.scope.operations = vec![allowed.into()];
        assert!(!check(&restricted, pid, epoch, &body));
    }
    let mut restricted = actor.clone();
    restricted.scope.recipients.clear();
    assert!(!check(&restricted, pid, epoch, &body));
    restricted.scope.recipients.push(peer.identity_id.clone());
    assert!(check(&restricted, pid, epoch, &body));
    for subjects in [
        json!([]),
        json!([actor.identity_id, actor.identity_id]),
        json!([peer.identity_id]),
        json!([""]),
    ] {
        assert!(!offer::matches_subjects(
            &actor,
            &json!({"offer_subjects":subjects})
        ));
    }
}

#[test]
fn guest_offer_uses_the_signed_guests_own_preparation_keys_and_frozen_session_recipients() {
    let f = Fixture::new();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    f.store.record_identity_durable_keys(&guest, 2, 7).unwrap();
    let request = f.native_request_for(1, 600, "guest");
    let mut proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    f.store
        .prepare_connection_with_peer(&f.keys[1], intent.clone(), f.endpoints[1].clone(), &proof)
        .unwrap();
    assert!(f.store.project_offer_with_peer(&f.keys[0], &proof).is_err());
    proof.metadata.durable_keys = Some((8, 9));
    let accepted = f.store.project_offer_with_peer(&f.keys[1], &proof).unwrap();
    assert_eq!(accepted.keys(), Some((2, 7)));
    assert_eq!(accepted.intent(), intent);
    assert_eq!(accepted.recipients().len(), 4);
    assert!(accepted.recipients().windows(2).all(|p| p[0] < p[1]));
    assert!(accepted.recipients().contains(&guest));
    assert_eq!(accepted.view().session.actor.identity_id, guest);
    assert_ne!(accepted.view().session.initiator_identity, guest);
    assert_eq!(accepted.expires_at(), proof.expires_at());
    let expected = accepted.digest().unwrap();
    f.store
        .accept_native_offer_with_peer(&f.keys[1], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[1], &proof)
        .unwrap()
        .unwrap();
    assert_eq!(lease.acceptance().unwrap().0, expected);
}
