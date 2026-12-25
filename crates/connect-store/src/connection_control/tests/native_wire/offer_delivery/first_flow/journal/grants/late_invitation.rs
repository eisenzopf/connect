//! New Session invitations do not retire unrelated public attachments.
//! Only an explicit later subscription may consume currently permitted media.
use super::*;
use connect_protocol::{
    session_control::{Action, Request},
    Operation,
};
use serde_json::json;

const ROOM: &str = "growing";

fn act(f: &Fixture, key: usize, op: &str, revision: Option<u64>, action: Action) {
    f.store
        .execute(
            &f.keys[key],
            &Operation::SessionControl {
                request: Request {
                    operation_id: op.into(),
                    conversation_id: f.cid.clone(),
                    session_id: ROOM.into(),
                    by_participant: None,
                    expected_revision: revision,
                    action,
                },
            },
        )
        .unwrap();
}

fn invite(pid: &str) -> Action {
    Action::Invite {
        participants: vec![pid.into()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: json!({"audio":["opus"]}),
    }
}

fn accept() -> Action {
    Action::Accept {
        capabilities: json!({"audio":["opus"]}),
    }
}

async fn ready(
    f: &Fixture,
    db: &Arc<d::Durable>,
    signed: &[(d::PrincipalKey, crate::PeerAuthorityRequest)],
    i: usize,
    n: usize,
) -> crate::SessionOfferLease {
    let (key, request) = &signed[i];
    let (_, audience, handle, effect, lease) =
        issuer::dispatch_to(f, db.clone(), i, *key, request, n).await;
    collision::confirm(f, db, audience, handle, effect, &lease).await;
    lease
}

#[track_caller]
fn sources(
    f: &Fixture,
    request: &crate::PeerAuthorityRequest,
    receiver: &crate::SessionOfferLease,
) -> Vec<String> {
    chosen(f, request, receiver, &[0, 2])
}

/// Whom of `wanted` a new subscription of `receiver` gets.
fn chosen(
    f: &Fixture,
    request: &crate::PeerAuthorityRequest,
    receiver: &crate::SessionOfferLease,
    wanted: &[usize],
) -> Vec<String> {
    let found = devices(f, request, receiver, wanted);
    found.into_iter().map(|(member, _)| member).collect()
}

/// The same, with the connection of each source.
fn devices(
    f: &Fixture,
    request: &crate::PeerAuthorityRequest,
    receiver: &crate::SessionOfferLease,
    wanted: &[usize],
) -> Vec<(String, String)> {
    let mut command = request.clone();
    command.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::Subscribe,
        operation_id: "new-member-subscription".into(),
        conversation_id: f.cid.clone(),
        session_id: ROOM.into(),
        connection_id: receiver.origin().connection_id().into(),
        by_participant: None,
        expected_revision: Some(5),
        payload: json!({"subscriptions":wanted
            .iter()
            .map(|&i| json!({"from_participant":f.pids[i],"kinds":["audio"]}))
            .collect::<Vec<_>>()}),
    });
    let proof = admit(f, &command);
    let plan = f.store.prepare_session_control(&proof).unwrap();
    plan.validate_selection_sources(&f.store, &proof, None, &["audio".into()])
        .unwrap();
    let (_, reads) = plan.selection_reads(&f.store, &proof, None).unwrap();
    reads
        .iter()
        .map(|(origin, _)| {
            (
                origin.participant_id().to_owned(),
                origin.connection_id().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn fresh_subscriber_does_not_inherit_prior_facts_or_a_restricted_source() {
    let mut f = Fixture::new();
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let mut initial = invite(&f.pids[2]);
    if let Action::Invite { participants, .. } = &mut initial {
        participants.push(f.pids[3].clone());
    }
    act(&f, 0, "open-growing", None, initial);
    act(&f, 2, "join-growing", Some(0), accept());
    act(&f, 3, "join-public", Some(1), accept());
    let ids: Vec<_> = f
        .keys
        .iter()
        .map(|key| f.store.revalidate(key).unwrap().identity_id)
        .collect();
    for i in [0, 1, 2, 3] {
        let allowed = if i == 2 {
            vec![ids[0].clone(), ids[2].clone(), ids[3].clone()]
        } else {
            vec!["*".into()]
        };
        let mut scope = Scope::collaboration(allowed);
        scope.operations.push("stream.subscribe".into());
        f.keys[i] = f
            .store
            .issue(&ids[i], scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let (db, mut signed) = roster(&f).await;
    for (_, request) in &mut signed {
        let crate::PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
            panic!("missing offer")
        };
        wire.session_id = ROOM.into();
    }
    let host = ready(&f, &db, &signed, 0, 3).await;
    let peer = ready(&f, &db, &signed, 3, 3).await;
    let restricted = ready(&f, &db, &signed, 2, 3).await;
    let old_route = f
        .store
        .try_install_native_established_media(host.origin(), Some(peer.origin()), |_| Ok(()))
        .unwrap();
    assert!(old_route.admit().is_ok());
    act(&f, 0, "invite-later", Some(2), invite(&f.pids[1]));
    assert!(host.current() && restricted.current() && old_route.admit().is_ok());
    assert!(f
        .store
        .admit_session_offer_peer(
            &signed[1].1,
            &crate::AuthorityWait::new(Duration::from_secs(1))
        )
        .and_then(|proof| f.store.plan_session_offer(&f.keys[1], &proof))
        .is_err());
    act(&f, 1, "joined-later", Some(3), accept());
    assert!(host.current() && restricted.current() && old_route.admit().is_ok());
    let late = ready(&f, &db, &signed, 1, 4).await;
    let before = sources(&f, &signed[1].1, &late);
    assert!(before.contains(&f.pids[0]) && before.contains(&f.pids[3]));
    assert!(!before.contains(&f.pids[2]));
    // Their offers were made before the invitation and don't name the late
    // member, whose own offer names them. Both ways are open, and no way
    // leads to or from the member whose credential doesn't reach the other.
    for (i, earlier) in [(0, &host), (3, &peer)] {
        assert!(chosen(&f, &signed[i].1, earlier, &[1]).contains(&f.pids[1]));
    }
    assert!(!chosen(&f, &signed[2].1, &restricted, &[0]).contains(&f.pids[1]));
    // A second device of somebody else, offered now, does name the late
    // member, as the member they are at this time.
    let mut second = signed.clone();
    second[3].1 = f.enrolled_request(3, "second-device");
    let crate::PeerCommand::NativeConnectionOffer(wire) = &mut second[3].1.command else {
        panic!("missing second offer")
    };
    wire.session_id = ROOM.into();
    let knowing = ready(&f, &db, &second, 3, 4).await;
    let knowing = knowing.origin().connection_id().to_owned();
    let heard = devices(&f, &signed[1].1, &late, &[3]);
    assert!(heard.iter().any(|(_, device)| device == &knowing));
    let late_actor = f.store.revalidate(&f.keys[1]).unwrap();
    let member = f
        .store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id == late_actor.identity_id)
        .unwrap();
    assert!(host
        .origin()
        .session_publication(&late_actor, &member, false)
        .unwrap()
        .is_none());
    let pair = f
        .store
        .try_install_native_established_media(late.origin(), Some(host.origin()), |_| Ok(()))
        .unwrap();
    assert!(pair.admit().is_ok());
    act(
        &f,
        1,
        "late-leave",
        Some(4),
        Action::Leave {
            participant_id: f.pids[1].clone(),
        },
    );
    assert!(!late.current() && !pair.packet_epoch().current());
    act(&f, 0, "invite-again", Some(5), invite(&f.pids[1]));
    act(&f, 1, "join-again", Some(6), accept());
    assert!(!late.current() && !pair.packet_epoch().current());
    assert!(f
        .store
        .try_native_media_read(late.origin(), Some(host.origin()))
        .is_err());
    let mut fresh = f.enrolled_request(1, "new-appearance");
    let crate::PeerCommand::NativeConnectionOffer(wire) = &mut fresh.command else {
        panic!("missing new offer")
    };
    wire.session_id = ROOM.into();
    signed[1].1 = fresh;
    let next = ready(&f, &db, &signed, 1, 4).await;
    assert!(next.current() && !late.current() && !pair.packet_epoch().current());
    // Keep the stale physical lease in the registry. Full roster checks must
    // still fail closed, while a new subscription excludes that old device.
    assert!(f.store.session_roster(&f.cid, ROOM).is_err());
    assert!(f
        .store
        .try_native_media_read(next.origin(), Some(late.origin()))
        .is_err());
    let after = sources(&f, &signed[1].1, &next);
    assert!(after.contains(&f.pids[0]) && !after.contains(&f.pids[2]));
    assert!(!after.contains(&f.pids[1]));
    // Leaving the Session and coming back keeps the membership and its
    // epoch, so both kinds of offer still reach them: the one that names
    // them and the ones made before they were invited.
    let heard = devices(&f, &signed[1].1, &next, &[3]);
    assert_eq!(heard.iter().filter(|(m, _)| m == &f.pids[3]).count(), 2);
    assert!(heard.iter().any(|(_, device)| device == &knowing));
    assert!(host.current() && restricted.current() && old_route.admit().is_ok());
}
