//! Production issuer and directory proofs under occupied Store custody.
use super::*;
use rusqlite::params;
use serde_json::json;

#[test]
fn signed_plan_uses_the_actual_admission_without_a_preparation_transaction() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    // The fixture recorded the guest's durable keys for its Session host.
    let keys = f.store.identity_durable_keys(&guest).unwrap().keys.unwrap();
    let request = f.native_request_for(1, 600, "plan");
    let mut proof = f.admit(&request);
    let second = f.admit(&request);
    // Caller-editable diagnostic fields must never become admission input.
    proof.metadata.actor.identity_id = "other".into();
    proof.metadata.tenant_id = "other".into();
    proof.metadata.durable_keys = Some((keys.0, keys.1 + 1));
    proof.key.device_id = "other".into();
    proof.key.public_key.clear();
    let plan = {
        let _held = f.store.connection().unwrap();
        assert!(f.store.plan_session_offer(&f.keys[0], &proof).is_err());
        let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
        assert_eq!(plan.keys(), Some(keys));
        assert_eq!(plan.view().connection.endpoint_id, f.endpoints[1]);
        assert_eq!(plan.view().session.actor.identity_id, guest);
        assert_eq!(plan.recipients().len(), 4);
        assert!(plan.check_session_admission(&f.store, &second).is_err());
        plan.check_session_admission(&f.store, &proof).unwrap();
        plan
    };
    assert!(!plan.view().runtime_connection_id.is_empty());
    for table in [
        "connections",
        "connection_offers",
        "native_offer_operations",
        "native_connection_lifetimes",
    ] {
        assert_eq!(f.count(table), 0);
    }
    let until = proof.expires_at() - 1;
    proof.limit_expiry(until).unwrap();
    assert!(plan.check_session_admission(&f.store, &proof).is_err());
}

#[test]
fn capabilities_follow_the_owners_removal_addition_and_replacement() {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "codec");
    let proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    let actor = proof.metadata.actor.clone();
    let tenant = proof.metadata.tenant_id.clone();
    let (pid, epoch) = proof.native_member().unwrap();
    let pid = pid.to_string();
    drop(proof);
    let owner = f.store.require_runtime_owner().unwrap();
    let prepare = || {
        owner
            .memberships
            .prepare_offer(&actor, &tenant, intent, &pid, epoch)
    };
    let first = prepare().unwrap();
    // The Session owner holds what each participant accepted. Its publication
    // is the only change a later offer may see.
    let publish = |accepted| {
        let host = f._session_host.as_ref().unwrap();
        host.publish_accepted(&f.keys[0], &f.cid, "session", &pid, accepted)
    };
    assert!(first.generation.current());
    publish(None);
    assert!(!first.generation.current());
    assert!(prepare().is_err());
    publish(Some(json!({"audio":["opus"]})));
    let restored = prepare().unwrap();
    assert_eq!(*restored.accepted, json!({"audio":["opus"]}));
    publish(Some(json!({"audio":["opus","pcma"]})));
    let extended = prepare().unwrap();
    assert!(!restored.generation.current());
    assert_eq!(*extended.accepted, json!({"audio":["opus","pcma"]}));
    publish(Some(json!({"audio":["pcmu"]})));
    assert_eq!(*prepare().unwrap().accepted, json!({"audio":["pcmu"]}));
    assert!(!extended.generation.current());
}

#[test]
fn a_public_offer_outlives_only_a_publication_that_changes_nobodys_access() {
    use crate::connection_control::private_consultation::session::Audience;
    type Change = fn(&mut crate::RuntimeRoster, usize);
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(1, 600, "outlives");
    let proof = f.admit(&request);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    let actor = proof.metadata.actor.clone();
    let tenant = proof.metadata.tenant_id.clone();
    let (pid, epoch) = proof.native_member().unwrap();
    let pid = pid.to_string();
    drop(proof);
    let owner = f.store.require_runtime_owner().unwrap();
    let prepare = |audience| {
        let index = &owner.memberships;
        index
            .prepare_scoped_offer(&actor, &tenant, intent, &pid, epoch, audience)
            .unwrap()
            .generation
    };
    let host = f._session_host.as_ref().unwrap();
    let published = || host.roster_before_removal(&f.keys[0], &f.cid, "session");
    let run = |change: Change, member: usize| {
        let first = published();
        f.store.withdraw_runtime_roster("session").unwrap();
        f.store.publish_runtime_roster(first).unwrap();
        let grants = (prepare(&Audience::Public), prepare(&Audience::Target));
        let mut next = published();
        change(&mut next, member);
        f.store.publish_runtime_roster(next).unwrap();
        // A handoff's own offer stays bound to the roster that admitted it.
        assert!(!grants.1.current());
        grants.0.current()
    };
    let own = published()
        .members
        .iter()
        .position(|m| m.member.participant_id == pid)
        .unwrap();
    let other = usize::from(own == 0);
    let unchanged: [(&str, Change); 5] = [
        ("nothing", |_, _| {}),
        ("grace", |r, _| {
            r.reconnect_deadline = Some(crate::now() * 1000 + 30_000)
        }),
        ("active", |r, _| r.session.state = "active".into()),
        ("added medium", |r, _| {
            r.session.media.push("data".into());
            r.session.topology_revision += 1;
        }),
        ("preferred codec", |r, _| {
            r.session.codec_preferences = vec!["g.711-a".into()];
            r.session.topology_revision += 1;
        }),
    ];
    for (name, change) in unchanged {
        assert!(run(change, own), "{name}");
    }
    // Each of them comes together with a new deadline, as after a restart.
    let changed: [(&str, Change); 11] = [
        ("role", |r, m| r.members[m].role = "observer".into()),
        ("right to manage", |r, m| {
            r.members[m].member.role = "observer".into()
        }),
        ("epoch", |r, m| r.members[m].member.membership_epoch += 1),
        ("departure", |r, m| r.members[m].state = "left".into()),
        ("accepted formats", |r, m| {
            r.members[m].accepted = Some(json!({"audio":["pcma"]}))
        }),
        ("topology", |r, _| r.session.topology_revision += 1),
        ("conversation", |r, _| r.conversation_revision += 1),
        ("replaced medium", |r, _| {
            r.session.media = vec!["data".into()];
            r.session.topology_revision += 1;
        }),
        ("device move beside an added medium", |r, _| {
            r.session.media.push("data".into());
            r.session.topology_revision += 2;
        }),
        ("device move beside a preferred codec", |r, _| {
            r.session.codec_preferences = vec!["g.711-a".into()];
            r.session.topology_revision += 2;
        }),
        ("role beside an added medium", |r, m| {
            r.session.media.push("data".into());
            r.members[m].role = "observer".into();
        }),
    ];
    for (name, change) in changed {
        for member in [own, other] {
            assert!(!run(change, member), "{name} {member}");
        }
    }
}
