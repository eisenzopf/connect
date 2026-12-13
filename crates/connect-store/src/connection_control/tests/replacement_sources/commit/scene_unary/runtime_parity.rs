//! RT-6 step 3: the in-memory Session owner, given the same attachments and
//! receive permissions the Store projects, plans the same device replacement.
//! The Store scene is the oracle; neither side performs IO or publication.
use super::*;
use connect_session_runtime as rt;
use std::collections::{BTreeMap, BTreeSet};

fn id(value: &str) -> rt::ConnectionId {
    rt::ConnectionId::new(value).unwrap()
}
fn audio(direction: rt::Direction) -> rt::TrackKey {
    rt::TrackKey {
        track: rt::TrackId::new("audio").unwrap(),
        direction,
    }
}

/// Attachments and audio programmes taken only from the Store's current read.
/// Returns the old and successor runtime ids.
fn project(
    read: &crate::NativeReplacementSceneRead,
    m: &Movement,
) -> (rt::Session, String, String) {
    let mut session = rt::Session::new(16);
    let old = m.sources[0].runtime_connection_id().to_owned();
    let candidate = read.media().target().runtime_connection_id.clone();
    let mut members = Vec::new();
    // Each participant's membership epoch, as the Store authorized it.
    let mut epochs = BTreeMap::<String, u64>::new();
    for source in &m.sources {
        let runtime = source.runtime_connection_id();
        let view = read.existing(runtime, None).unwrap();
        let identity = view.target().session.actor.identity_id.clone();
        let epoch = epochs.entry(identity.clone()).or_default();
        *epoch = (*epoch).max(source.membership_epoch());
        members.push((runtime.to_owned(), identity));
    }
    let identity = read.media().target().session.actor.identity_id.clone();
    let epoch = epochs.entry(identity.clone()).or_default();
    *epoch = (*epoch).max(read.media().target().connection.membership_epoch);
    members.push((candidate.clone(), identity));
    // The owner attaches only permitted participants. Publish each one's
    // permit the way the service's Store projection does (a full permit at
    // the Store's membership epoch); per-pair receive permission stays with
    // the subscriptions below.
    for (identity, epoch) in &epochs {
        session.permit_for_test(
            &rt::ParticipantId::new(identity.as_str()).unwrap(),
            Some(rt::Permit {
                epoch: *epoch,
                may_send: true,
                may_receive: true,
            }),
        );
    }
    for (runtime, identity) in &members {
        session
            .attach(
                id(runtime),
                rt::ParticipantId::new(identity.as_str()).unwrap(),
            )
            .unwrap();
    }
    // The candidate receives nothing before the cut; its programme is what the
    // owner plans for it. Every existing receiver's programme is its permits.
    for (receiver, _) in members.iter().filter(|(r, _)| r != &candidate) {
        for (source, _) in members
            .iter()
            .filter(|(s, _)| s != receiver && s != &candidate)
        {
            if read.permits_receive(receiver, source) {
                session
                    .subscribe(rt::Edge {
                        source: id(source),
                        receiver: id(receiver),
                        track: rt::TrackId::new("audio").unwrap(),
                    })
                    .unwrap();
            }
        }
    }
    (session, old, candidate)
}

fn plan(
    session: &mut rt::Session,
    read: &crate::NativeReplacementSceneRead,
    m: &Movement,
    old: &str,
    new: &str,
    participant: &str,
) -> rt::CutPlan {
    // The admission grant is exactly the Store's per-pair receive permission.
    let successor_may_receive = m
        .sources
        .iter()
        .map(|s| s.runtime_connection_id())
        .filter(|s| *s != old && read.permits_receive(new, s))
        .map(id)
        .collect();
    let original = rt::OriginalId::new("parity").unwrap();
    let request = rt::MoveRequest {
        original: original.clone(),
        digest: "parity".into(),
        variant: rt::MoveVariant::ReplaceAttachment {
            participant: rt::ParticipantId::new(participant).unwrap(),
            old: id(old),
            new: id(new),
        },
        required: vec![audio(rt::Direction::Receive), audio(rt::Direction::Send)],
        deadline: 1_000,
        drain: None,
        durable: false,
        successor_may_receive,
    };
    let rt::AdmitOutcome::Accepted(effects) = session.admit(request.clone()).unwrap() else {
        panic!("admitted");
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            rt::Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .unwrap();
    for key in &request.required {
        session.observe_ready(&original, key, generation);
    }
    session.begin_cut(&original, 10).unwrap()
}

/// Every attachment whose media programme or sending the cut changes.
fn touched(plan: &rt::CutPlan, successor: &str) -> BTreeSet<String> {
    plan.switch_sources
        .iter()
        .chain(&plan.add_receivers)
        .chain(&plan.remove)
        .map(|e| e.receiver.to_string())
        .chain(plan.fence_senders.iter().map(ToString::to_string))
        .chain([successor.to_owned()])
        .collect()
}

/// The Store's activation capture accepts exactly its own audience, each
/// advanced by one revision; anything else is a conflict.
fn store_accepts(
    m: &Movement,
    read: &crate::NativeReplacementSceneRead,
    set: &BTreeSet<String>,
) -> bool {
    let c = m.f.store.connection().unwrap();
    let mut observed = BTreeMap::new();
    for runtime in set {
        let before: u64 = match m.sources.iter().find(|s| s.runtime_connection_id() == runtime) {
            Some(source) => c
                .query_row(
                    "SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",
                    [source.connection_id()],
                    |r| r.get(0),
                )
                .unwrap(),
            None => 2,
        };
        observed.insert(runtime.clone(), before + 1);
    }
    drop(c);
    read.capture_activation_revisions(observed).is_ok()
}

#[test]
fn the_owner_cut_touches_exactly_the_store_replacement_audience() {
    let m = scene();
    let read =
        m.f.store
            .try_native_replacement_scene_read(&m.origin, &m.sources)
            .unwrap();
    let (mut session, old, candidate) = project(&read, &m);
    let participant = session
        .attachment(&id(&old))
        .unwrap()
        .participant
        .to_string();
    let cut = plan(&mut session, &read, &m, &old, &candidate, &participant);

    // The successor receives exactly the sources the Store lets it receive.
    let added: BTreeSet<String> = cut
        .add_receivers
        .iter()
        .map(|e| {
            assert_eq!(e.receiver.as_str(), candidate);
            e.source.to_string()
        })
        .collect();
    let permitted: BTreeSet<String> = m.sources[1..]
        .iter()
        .map(|s| s.runtime_connection_id().to_owned())
        .filter(|s| read.permits_receive(&candidate, s))
        .collect();
    assert_eq!(added, permitted);
    assert_eq!(
        permitted.len(),
        2,
        "the fixture is a full three-source mesh"
    );
    // Every receiver of the old device switches to the successor.
    let switched: BTreeSet<String> = cut
        .switch_sources
        .iter()
        .map(|e| {
            assert_eq!(e.source.as_str(), old);
            e.receiver.to_string()
        })
        .collect();
    assert_eq!(switched, permitted);
    assert_eq!(cut.fence_senders, vec![id(&old)]);

    let set = touched(&cut, &candidate);
    assert!(store_accepts(&m, &read, &set), "owner audience {set:?}");
    // Counter-checks: the oracle refuses one fewer and one foreign member.
    let mut fewer = set.clone();
    fewer.remove(m.sources[2].runtime_connection_id());
    assert!(!store_accepts(&m, &read, &fewer));
    let mut more = set.clone();
    more.insert("foreign-runtime".into());
    assert!(!store_accepts(&m, &read, &more));
}

/// Without receive permission the owner plans no edge to the successor, so the
/// cut is narrower than the Store's session-wide revision. Recorded as the
/// intended divergence: the Store revises every source; the owner fences only
/// changed routes.
#[test]
fn a_withdrawn_receive_permission_narrows_the_owner_cut_but_not_the_store_audience() {
    let m = scene();
    let credential = &m.target_request.credentials[0];
    let original: String =
        m.f.change_fixture()
            .query_row(
                "SELECT operations FROM credentials WHERE id=?1",
                [credential],
                |row| row.get(0),
            )
            .unwrap();
    let mut operations: Vec<String> = serde_json::from_str(&original).unwrap();
    operations.retain(|operation| operation != "stream.subscribe");
    m.f.change_fixture()
        .execute(
            "UPDATE credentials SET operations=?2 WHERE id=?1",
            params![credential, serde_json::to_string(&operations).unwrap()],
        )
        .unwrap();
    let read =
        m.f.store
            .try_native_replacement_scene_read(&m.origin, &m.sources)
            .unwrap();
    let (mut session, old, candidate) = project(&read, &m);
    let participant = session
        .attachment(&id(&old))
        .unwrap()
        .participant
        .to_string();
    let cut = plan(&mut session, &read, &m, &old, &candidate, &participant);
    let withheld: Vec<&str> = m.sources[1..]
        .iter()
        .map(|s| s.runtime_connection_id())
        .filter(|s| !read.permits_receive(&candidate, s))
        .collect();
    assert!(!withheld.is_empty());
    for source in &withheld {
        assert!(cut
            .add_receivers
            .iter()
            .all(|e| e.source.as_str() != *source));
    }
    let set = touched(&cut, &candidate);
    let store: BTreeSet<String> = m
        .sources
        .iter()
        .map(|s| s.runtime_connection_id().to_owned())
        .chain([candidate.clone()])
        .collect();
    assert!(store_accepts(&m, &read, &store));
    assert!(set.is_subset(&store));
}
