use super::*;
use crate::ids::{ConnectionId, OriginalId, ParticipantId, SessionId, TenantId, TrackId};
use crate::moves::{CutOutcome, MovePhase, MoveRequest, MoveVariant};
use crate::receipts::ReceiptState;
use crate::session::{AdmitOutcome, Direction, Edge, Effect, Session, TrackKey};

/// What the integrator is expected to key the index by: the Session and the
/// entry inside it, so one revocation reaches Connection, handoff and
/// consultation entries alike.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Entry {
    Connection(SessionId, ConnectionId),
    Consultation(SessionId, OriginalId),
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}
fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn t(s: &str) -> TrackId {
    TrackId::new(s).unwrap()
}
fn tenant() -> TenantId {
    TenantId::new("t1").unwrap()
}
fn conn(session: &str, connection: &str) -> Entry {
    Entry::Connection(sid(session), c(connection))
}

/// identity, credential, key, device, lease.
fn binding(identity: &str, credential: &str, key: &str, device: &str, until: u64) -> Binding {
    Binding {
        tenant: tenant(),
        identity: IdentityId::new(identity).unwrap(),
        keys: DurableKeys {
            tenant: 1,
            principal: identity.len() as i64,
        },
        credential: CredentialId::new(credential).unwrap(),
        key: KeyId::new(key).unwrap(),
        device: DeviceId::new(device).unwrap(),
        source_expires_at: until,
        resources: Resources::new([ResourceId::new("bob").unwrap()]).unwrap(),
        preparation: PreparationId::new(format!("prep-{credential}-{device}")).unwrap(),
    }
}
fn credential(id: &str) -> Subject {
    Subject {
        tenant: tenant(),
        kind: SubjectKind::Credential(CredentialId::new(id).unwrap()),
    }
}
fn key(id: &str) -> Subject {
    Subject {
        tenant: tenant(),
        kind: SubjectKind::Key(KeyId::new(id).unwrap()),
    }
}
fn device(id: &str) -> Subject {
    Subject {
        tenant: tenant(),
        kind: SubjectKind::Device(DeviceId::new(id).unwrap()),
    }
}
fn identity(id: &str) -> Subject {
    Subject {
        tenant: tenant(),
        kind: SubjectKind::Identity(IdentityId::new(id).unwrap()),
    }
}
fn fenced(r: &[Fence<Entry>]) -> Vec<Entry> {
    let mut v: Vec<Entry> = r.iter().map(|f| f.holder.clone()).collect();
    v.sort();
    v
}

#[test]
fn resources_are_sorted_bounded_and_give_the_terminal_reserve() {
    let r = Resources::new(["b", "a", "b"].map(|s| ResourceId::new(s).unwrap())).unwrap();
    assert_eq!(r.len(), 2);
    assert_eq!(r.as_slice()[0].as_str(), "a");
    assert_eq!(r.reserve(), 3);
    assert_eq!(Resources::default().reserve(), 1);
    let max = Resources::new((0..MAX_RESOURCES).map(|i| ResourceId::new(i.to_string()).unwrap()))
        .unwrap();
    assert_eq!(max.reserve(), 257);
    assert!(
        Resources::new((0..=MAX_RESOURCES).map(|i| ResourceId::new(i.to_string()).unwrap()))
            .is_err()
    );
}

#[test]
fn a_credential_revocation_fences_exactly_its_holders_across_sessions_and_entry_kinds() {
    let mut ix = BindingIndex::new();
    ix.bind(
        conn("s1", "laptop"),
        binding("alice", "cred-a", "k1", "d1", 1_000),
        0,
    )
    .unwrap();
    ix.bind(
        conn("s2", "laptop2"),
        binding("alice", "cred-a", "k1", "d1", 1_000),
        0,
    )
    .unwrap();
    ix.bind(
        Entry::Consultation(sid("s3"), o("consult-1")),
        binding("alice", "cred-a", "k1", "d1", 1_000),
        0,
    )
    .unwrap();
    // Same identity, another credential and device: untouched.
    ix.bind(
        conn("s1", "phone"),
        binding("alice", "cred-b", "k2", "d2", 1_000),
        0,
    )
    .unwrap();
    // Another identity entirely.
    ix.bind(
        conn("s1", "bob"),
        binding("bob", "cred-x", "k9", "d9", 1_000),
        0,
    )
    .unwrap();

    let r = ix.revoke(credential("cred-a"), 1_000, 10);
    assert_eq!(
        fenced(&r.fences),
        vec![
            conn("s1", "laptop"),
            conn("s2", "laptop2"),
            Entry::Consultation(sid("s3"), o("consult-1")),
        ]
    );
    assert!(r
        .fences
        .iter()
        .all(|f| f.cause == FenceCause::Revoked(credential("cred-a"))));
    assert_eq!(r.member, None, "a credential is not a membership");
    assert_eq!(ix.len(), 2);
    assert!(ix.grant(&conn("s1", "phone"), 10).is_ok());
    assert!(ix.grant(&conn("s1", "bob"), 10).is_ok());
    assert_eq!(ix.grant(&conn("s1", "laptop"), 10), Err(Refusal::Unbound));
    assert_eq!(ix.holders(&credential("cred-a")).count(), 0);
    // Repeating it fences nothing more.
    assert!(ix.revoke(credential("cred-a"), 1_000, 11).fences.is_empty());
}

#[test]
fn key_device_and_identity_revocations_each_reach_their_own_holders() {
    let mut ix = BindingIndex::new();
    ix.bind(
        conn("s1", "a"),
        binding("alice", "c1", "k1", "d1", 1_000),
        0,
    )
    .unwrap();
    ix.bind(
        conn("s1", "b"),
        binding("alice", "c1", "k2", "d2", 1_000),
        0,
    )
    .unwrap();
    ix.bind(
        conn("s1", "c"),
        binding("alice", "c2", "k3", "d2", 1_000),
        0,
    )
    .unwrap();
    ix.bind(conn("s1", "z"), binding("zed", "c9", "k9", "d9", 1_000), 0)
        .unwrap();

    assert_eq!(
        fenced(&ix.revoke(key("k1"), 1_000, 1).fences),
        vec![conn("s1", "a")]
    );
    assert_eq!(
        fenced(&ix.revoke(device("d2"), 100, 1).fences),
        vec![conn("s1", "b"), conn("s1", "c")]
    );
    let r = ix.revoke(identity("zed"), 100, 1);
    assert_eq!(fenced(&r.fences), vec![conn("s1", "z")]);
    assert_eq!(
        r.member,
        Some(MemberNotice {
            tenant: tenant(),
            identity: IdentityId::new("zed").unwrap()
        }),
        "an identity revocation must also reach the membership owners"
    );
    assert!(ix.is_empty());
}

#[test]
fn an_identity_revocation_names_the_member_even_with_no_live_entry() {
    let mut ix: BindingIndex<Entry> = BindingIndex::new();
    let r = ix.revoke(identity("alice"), 50, 0);
    assert!(r.fences.is_empty());
    assert!(
        r.member.is_some(),
        "a present member with no connection is still removed"
    );
}

#[test]
fn subjects_are_tenant_scoped() {
    let mut ix = BindingIndex::new();
    ix.bind(
        conn("s1", "a"),
        binding("alice", "c1", "k1", "d1", 1_000),
        0,
    )
    .unwrap();
    let other = Subject {
        tenant: TenantId::new("t2").unwrap(),
        kind: SubjectKind::Credential(CredentialId::new("c1").unwrap()),
    };
    assert!(ix.revoke(other, 100, 1).fences.is_empty());
    assert_eq!(ix.len(), 1);
}

#[test]
fn a_revocation_that_races_the_admission_refuses_the_late_bind_until_its_window_passes() {
    let mut ix = BindingIndex::new();
    // Revoked at 10; an admission that checked the credential at 9 binds at 12.
    assert!(ix.revoke(credential("c1"), 100, 10).fences.is_empty());
    assert_eq!(
        ix.bind(
            conn("s1", "a"),
            binding("alice", "c1", "k1", "d1", 1_000),
            12
        ),
        Err(BindError::Revoked(credential("c1")))
    );
    assert!(ix.is_empty());
    assert_eq!(ix.remembered_revocations(), 1);
    // After the window the memory is dropped (the durable store refuses
    // admissions of a revoked credential by itself).
    ix.bind(
        conn("s1", "b"),
        binding("bob", "c2", "k2", "d2", 1_000),
        100,
    )
    .unwrap();
    assert_eq!(ix.remembered_revocations(), 0);
    // A window in the past remembers nothing.
    ix.revoke(credential("c3"), 5, 100);
    assert_eq!(ix.remembered_revocations(), 0);
}

#[test]
fn a_repeated_revocation_extends_but_never_shortens_the_window() {
    let mut ix: BindingIndex<Entry> = BindingIndex::new();
    ix.revoke(credential("c1"), 100, 0);
    ix.revoke(credential("c1"), 50, 1);
    assert!(ix
        .bind(conn("s", "a"), binding("a", "c1", "k", "d", 1_000), 60)
        .is_err());
    ix.revoke(credential("c1"), 200, 61);
    assert!(ix
        .bind(conn("s", "a"), binding("a", "c1", "k", "d", 1_000), 150)
        .is_err());
    assert!(ix
        .bind(conn("s", "a"), binding("a", "c1", "k", "d", 1_000), 200)
        .is_ok());
}

#[test]
fn the_lease_fences_at_its_deadline_and_the_host_rearms_one_timer() {
    let mut ix = BindingIndex::new();
    assert_eq!(
        ix.bind(conn("s1", "a"), binding("alice", "c1", "k1", "d1", 500), 0),
        Ok(Some(500)),
        "first deadline arms the timer"
    );
    assert_eq!(
        ix.bind(conn("s1", "b"), binding("bob", "c2", "k2", "d2", 900), 0),
        Ok(None),
        "a later deadline leaves the armed timer alone"
    );
    assert_eq!(
        ix.bind(conn("s1", "c"), binding("carol", "c3", "k3", "d3", 300), 0),
        Ok(Some(300))
    );
    // The lease is refused at the install site before the timer has fired.
    assert_eq!(ix.grant(&conn("s1", "c"), 300), Err(Refusal::Expired));
    assert!(ix.grant(&conn("s1", "c"), 299).is_ok());

    let (f, next) = ix.expire(299);
    assert!(f.is_empty());
    assert_eq!(next, Some(300));
    let (f, next) = ix.expire(500);
    assert_eq!(fenced(&f), vec![conn("s1", "a"), conn("s1", "c")]);
    assert!(f.iter().any(|x| x.cause == FenceCause::Expired { at: 300 }));
    assert_eq!(next, Some(900));
    assert_eq!(ix.grant(&conn("s1", "a"), 500), Err(Refusal::Unbound));
    assert!(ix.grant(&conn("s1", "b"), 500).is_ok());
}

#[test]
fn bind_refuses_an_expired_lease_and_a_second_binding() {
    let mut ix = BindingIndex::new();
    assert_eq!(
        ix.bind(conn("s", "a"), binding("a", "c", "k", "d", 10), 10),
        Err(BindError::Expired),
        "a lease equal to now has passed, as `source_expires_at > now()` did"
    );
    ix.bind(conn("s", "a"), binding("a", "c", "k", "d", 11), 10)
        .unwrap();
    assert_eq!(
        ix.bind(conn("s", "a"), binding("a", "c2", "k2", "d2", 99), 10),
        Err(BindError::AlreadyBound)
    );
    assert_eq!(ix.get(&conn("s", "a")).unwrap().credential.as_str(), "c");
}

#[test]
fn a_refresh_moves_the_entry_to_the_new_credential_in_one_step() {
    let mut ix = BindingIndex::new();
    ix.bind(conn("s1", "a"), binding("alice", "old", "k1", "d1", 100), 0)
        .unwrap();
    let refresh = |epoch, cred: &str, until| Refresh {
        credential: CredentialId::new(cred).unwrap(),
        key: KeyId::new("k2").unwrap(),
        device: DeviceId::new("d1").unwrap(),
        source_expires_at: until,
        epoch,
    };
    assert_eq!(
        ix.refresh(&conn("s1", "a"), refresh(1, "new", 400), 50),
        Ok(Some(400))
    );
    assert_eq!(ix.epoch(&conn("s1", "a")), Some(1));
    assert_eq!(
        ix.refresh(&conn("s1", "a"), refresh(1, "other", 900), 51),
        Err(BindError::StaleEpoch),
        "a repeated or late refresh changes nothing"
    );
    assert!(ix.revoke(credential("old"), 100, 60).fences.is_empty());
    assert!(ix.revoke(key("k1"), 100, 60).fences.is_empty());
    assert!(
        ix.grant(&conn("s1", "a"), 200).is_ok(),
        "old lease no longer applies"
    );
    // A refresh onto a revoked credential is refused and keeps the current one.
    assert_eq!(
        ix.refresh(&conn("s1", "a"), refresh(2, "old", 900), 61),
        Err(BindError::Revoked(credential("old")))
    );
    assert_eq!(ix.get(&conn("s1", "a")).unwrap().credential.as_str(), "new");
    assert_eq!(
        fenced(&ix.revoke(credential("new"), 400, 62).fences),
        vec![conn("s1", "a")]
    );
    assert_eq!(
        ix.refresh(&conn("s1", "a"), refresh(3, "x", 900), 63),
        Err(BindError::Unbound)
    );
}

#[test]
fn release_unbinds_without_a_fence() {
    let mut ix = BindingIndex::new();
    ix.bind(conn("s", "a"), binding("a", "c", "k", "d", 100), 0)
        .unwrap();
    assert!(ix.release(&conn("s", "a")).is_some());
    assert!(ix.release(&conn("s", "a")).is_none());
    assert!(ix.revoke(credential("c"), 100, 1).fences.is_empty());
    assert_eq!(ix.expire(1_000).0, vec![]);
    assert_eq!(ix.next_deadline(), None);
}

#[test]
fn revocation_work_is_proportional_to_the_affected_entries_not_the_resident_ones() {
    let mut ix = BindingIndex::new();
    for i in 0..10_000 {
        let s = format!("s{i}");
        ix.bind(
            conn(&s, "x"),
            binding(
                &format!("id{i}"),
                &format!("c{i}"),
                &format!("k{i}"),
                &format!("d{i}"),
                1_000_000,
            ),
            0,
        )
        .unwrap();
    }
    ix.bind(
        conn("target", "a"),
        binding("alice", "ca", "ka", "da", 1_000_000),
        0,
    )
    .unwrap();
    ix.bind(
        conn("target", "b"),
        binding("alice", "ca", "kb", "db", 1_000_000),
        0,
    )
    .unwrap();
    let before = ix.work();
    let r = ix.revoke(credential("ca"), 10, 1);
    let after = ix.work();
    assert_eq!(r.fences.len(), 2);
    assert_eq!(after.holders_visited - before.holders_visited, 2);
    assert_eq!(
        after.index_updates - before.index_updates,
        8,
        "4 subjects x 2 holders"
    );
    assert_eq!(ix.len(), 10_000);
}

// ---- seams with the Session route owner (public API only) ---------------

fn rx(track: &str) -> TrackKey {
    TrackKey {
        track: t(track),
        direction: Direction::Receive,
    }
}
fn e(s: &str, r: &str) -> Edge {
    Edge {
        source: c(s),
        receiver: c(r),
        track: t("audio"),
    }
}

/// Alice's laptop and Bob talk; Alice's phone is attached to replace the
/// laptop. Each attachment is bound to the credential of its device.
fn fixture() -> (Session, BindingIndex<Entry>) {
    let mut s = Session::new(16);
    let mut ix = BindingIndex::new();
    for who in ["alice", "bob"] {
        s.permit(
            &p(who),
            Some(crate::session::Permit {
                epoch: 1,
                may_send: true,
                may_receive: true,
            }),
        );
    }
    for (conn_id, who, cred) in [
        ("laptop", "alice", "cl"),
        ("phone", "alice", "cp"),
        ("bob", "bob", "cb"),
    ] {
        s.attach(c(conn_id), p(who)).unwrap();
        ix.bind(
            conn("s1", conn_id),
            binding(
                who,
                cred,
                &format!("k-{cred}"),
                &format!("d-{cred}"),
                10_000,
            ),
            0,
        )
        .unwrap();
    }
    s.subscribe(e("laptop", "bob")).unwrap();
    s.subscribe(e("bob", "laptop")).unwrap();
    (s, ix)
}

fn replace() -> MoveRequest {
    MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("r1"),
        digest: "r1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("laptop"),
            new: c("phone"),
        },
        required: vec![rx("audio")],
        deadline: 1_000,
        drain: None,
        durable: false,
        successor_may_receive: [c("bob")].into(),
    }
}

fn prepare(s: &mut Session) {
    let AdmitOutcome::Accepted(effects) = s.admit(replace()).unwrap() else {
        panic!("accepted")
    };
    let generation = effects
        .iter()
        .find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
        .unwrap();
    s.observe_ready(&o("r1"), &rx("audio"), generation);
}

/// The host's delivery of a fence to its Session turn: the Session gate
/// clears both directions of that connection (`Session::fence_connection`).
fn deliver(s: &mut Session, fences: &[Fence<Entry>]) -> Vec<Effect> {
    let mut out = Vec::new();
    for f in fences {
        if let Entry::Connection(_, connection) = &f.holder {
            out.extend(s.fence_connection(connection));
        }
    }
    out
}

fn touches(s: &Session, connection: &str) -> bool {
    s.edges()
        .any(|e| e.source.as_str() == connection || e.receiver.as_str() == connection)
}

#[test]
fn revoked_before_the_cut_the_move_is_revoked_and_the_successor_never_gets_a_route() {
    let (mut s, mut ix) = fixture();
    prepare(&mut s);
    let r = ix.revoke(credential("cp"), 10_000, 5);
    assert_eq!(fenced(&r.fences), vec![conn("s1", "phone")]);
    deliver(&mut s, &r.fences);
    assert_eq!(s.receipt(&o("r1")).unwrap().state, ReceiptState::Revoked);
    assert!(s.begin_cut(&o("r1"), 6).is_err());
    assert!(!touches(&s, "phone"));
    assert!(touches(&s, "laptop"), "the incumbent keeps serving");
    // The guard refuses a re-attach of the revoked entry.
    assert_eq!(ix.grant(&conn("s1", "phone"), 6), Err(Refusal::Unbound));
}

#[test]
fn revoked_during_the_cut_the_successor_stops_sending_and_receiving_in_the_revoking_turn() {
    let (mut s, mut ix) = fixture();
    let view = s.route_view();
    // The phone already listens to the laptop, so the receive fence has a
    // listed route to withdraw in the revoking turn.
    s.subscribe(e("laptop", "phone")).unwrap();
    prepare(&mut s);
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    assert!(!plan.add_receivers.is_empty());
    s.publish_routes();
    // The adapter already holds the post-cut table and may switch to it.
    let pending = view.pending(&plan.attempt).expect("pending table");
    assert!(pending.admits(&c("bob"), &c("phone"), &t("audio")));
    let r = ix.revoke(credential("cp"), 10_000, 11);
    let effects = deliver(&mut s, &r.fences);
    assert!(
        effects.contains(&Effect::FenceSenders {
            senders: vec![c("phone")]
        }),
        "the successor's send gate closes in the revoking turn, cut or no cut"
    );
    assert!(
        effects
            .iter()
            .any(|x| matches!(x, Effect::FenceRoutes { removed, .. }
            if removed.contains(&e("laptop", "phone")))),
        "the routes into the successor are withdrawn in the revoking turn"
    );
    assert!(!touches(&s, "phone"));
    s.publish_routes();
    // End of the revoking turn: no table the media path can read delivers
    // to or from the revoked device.
    let now = view.current();
    assert!(now.fences_receive("phone") && now.fences_send("phone"));
    assert!(!now.admits(&c("bob"), &c("phone"), &t("audio")));
    assert!(
        view.pending(&plan.attempt).is_none(),
        "pending table withdrawn"
    );
    // The adapter reports the publication: the move settles Revoked and no
    // route is installed for the successor.
    let effects = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 12)
        .unwrap();
    assert!(effects.contains(&Effect::Settle {
        original: o("r1"),
        state: ReceiptState::Revoked
    }));
    assert_eq!(s.receipt(&o("r1")).unwrap().state, ReceiptState::Revoked);
    s.publish_routes();
    assert!(!touches(&s, "phone"));
    assert!(!touches(&s, "laptop"), "the incumbent was cut");
    let after = view.current();
    assert!(after.fences_receive("phone") && after.fences_send("phone"));
    // Nobody can bring it back.
    assert!(s.subscribe(e("bob", "phone")).is_err());
    assert!(s.attach(c("phone"), p("alice")).is_err());
}

#[test]
fn a_passed_lease_is_refused_at_the_gate_before_its_timer_turn() {
    let (mut s, _ix) = fixture();
    s.lease(&c("phone"), 50);
    s.lease(&c("bob"), 10_000);
    s.at(49);
    assert!(s.subscribe(e("bob", "phone")).unwrap());
    // The lease passes; the binding's expiry timer has not run yet.
    s.at(50);
    assert_eq!(
        s.subscribe(e("phone", "bob")),
        Err(crate::session::MoveError::NotPermitted)
    );
    assert!(s
        .set_programme(
            &c("bob"),
            &[(c("phone"), t("audio")), (c("laptop"), t("audio"))]
        )
        .is_ok());
    assert!(
        !s.edges().any(|x| x.source == c("phone")),
        "set_programme clips the expired source"
    );
    s.publish_routes();
    let table = s.route_view().current();
    assert!(
        table.fences_receive("phone"),
        "receive stops at the lease tick"
    );
    assert!(!table.admits(&c("bob"), &c("phone"), &t("audio")));
    // A move onto the expired connection is refused, and so is a cut whose
    // successor's lease passed while it was preparing.
    assert_eq!(
        s.admit(replace()),
        Err(crate::session::MoveError::NotPermitted)
    );
    let (mut s, _ix) = fixture();
    s.lease(&c("phone"), 50);
    prepare(&mut s);
    assert!(s.begin_cut(&o("r1"), 50).is_err());
    // A clock never runs backwards.
    s.at(10);
    assert!(s.subscribe(e("phone", "bob")).is_err());
}

#[test]
fn revoked_during_an_unpublished_cut_the_incumbent_keeps_serving() {
    let (mut s, mut ix) = fixture();
    prepare(&mut s);
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    let r = ix.revoke(device("d-cp"), 100, 11);
    deliver(&mut s, &r.fences);
    s.complete_cut(&plan.attempt, CutOutcome::Unpublished, 12)
        .unwrap();
    assert!(!touches(&s, "phone"));
    assert!(touches(&s, "laptop"));
    assert!(s.attachment(&c("laptop")).unwrap().sends);
}

#[test]
fn revoked_after_the_cut_the_successor_loses_every_route_in_one_turn() {
    let (mut s, mut ix) = fixture();
    prepare(&mut s);
    let plan = s.begin_cut(&o("r1"), 10).unwrap();
    s.complete_cut(&plan.attempt, CutOutcome::Published, 12)
        .unwrap();
    assert!(touches(&s, "phone"));
    assert!(matches!(
        s.phase(&o("r1")),
        Some(MovePhase::Alone { .. }) | Some(MovePhase::Draining { .. })
    ));
    let r = ix.revoke(key("k-cp"), 10_000, 20);
    let effects = deliver(&mut s, &r.fences);
    assert!(matches!(
        effects.first(),
        Some(Effect::FenceRoutes { removed, senders, .. }) if removed.len() == 2 && senders == &vec![c("phone")]
    ));
    assert!(!touches(&s, "phone"));
    assert!(s.edges().next().is_none(), "Bob now hears nobody");
    assert!(ix.grant(&conn("s1", "bob"), 20).is_ok(), "Bob is untouched");
}

#[test]
fn an_expired_lease_fences_like_a_revocation() {
    let (mut s, mut ix) = fixture();
    ix.release(&conn("s1", "laptop"));
    ix.bind(
        conn("s1", "laptop"),
        binding("alice", "cl", "k-cl", "d-cl", 50),
        0,
    )
    .unwrap();
    let (f, _) = ix.expire(50);
    assert_eq!(fenced(&f), vec![conn("s1", "laptop")]);
    deliver(&mut s, &f);
    assert!(!touches(&s, "laptop"));
}

#[test]
fn the_connection_book_carries_this_binding_type() {
    // Compile-level seam check: the R1 book is generic over the binding it
    // keeps (`prepare_bound`), and this module's value fits it.
    let book: crate::connection::ConnectionBook<Binding> =
        crate::connection::ConnectionBook::with_bindings(4);
    assert!(book.binding(&c("none")).is_none());
}

// ---- mutation-sweep gaps (adversarial validator, 628faae9) -------------

#[test]
fn an_expiry_fence_really_unbinds_the_holder_and_fires_once() {
    let mut ix = BindingIndex::new();
    ix.bind(conn("s", "a"), binding("alice", "c1", "k1", "d1", 50), 0)
        .unwrap();
    ix.bind(conn("s", "b"), binding("bob", "c2", "k2", "d2", 80), 0)
        .unwrap();
    let (fences, next) = ix.expire(50);
    assert_eq!(fenced(&fences), vec![conn("s", "a")]);
    assert_eq!(fences[0].cause, FenceCause::Expired { at: 50 });
    assert_eq!(fences[0].binding.credential.as_str(), "c1");
    assert_eq!(next, Some(80));
    // Gone from every index, not just reported.
    assert_eq!(ix.get(&conn("s", "a")), None);
    assert_eq!(ix.len(), 1);
    assert_eq!(ix.holders(&credential("c1")).count(), 0);
    assert_eq!(ix.holders(&identity("alice")).count(), 0);
    assert!(ix.revoke(credential("c1"), 100, 51).fences.is_empty());
    // A repeated expiry fences nothing more; the holder can bind afresh.
    assert!(ix.expire(60).0.is_empty());
    ix.bind(conn("s", "a"), binding("alice", "c3", "k3", "d3", 500), 60)
        .unwrap();
    let (fences, next) = ix.expire(80);
    assert_eq!(fenced(&fences), vec![conn("s", "b")]);
    assert_eq!(next, Some(500));
    let (fences, next) = ix.expire(1_000);
    assert_eq!(fenced(&fences), vec![conn("s", "a")]);
    assert_eq!(next, None);
    assert!(ix.is_empty());
}

#[test]
fn the_refusal_window_ends_exactly_at_refuse_until() {
    let mut ix = BindingIndex::new();
    // A window that ends now remembers nothing.
    ix.revoke(credential("c1"), 10, 10);
    assert_eq!(ix.remembered_revocations(), 0);
    assert!(!ix.is_revoked(&credential("c1")));
    // A window one tick longer refuses up to, not including, its end.
    ix.revoke(credential("c2"), 11, 10);
    assert!(ix.is_revoked(&credential("c2")));
    assert!(!ix.is_revoked(&credential("c1")));
    assert_eq!(
        ix.bind(conn("s", "a"), binding("a", "c2", "k", "d", 100), 10),
        Err(BindError::Revoked(credential("c2")))
    );
    assert!(ix
        .bind(conn("s", "a"), binding("a", "c2", "k", "d", 100), 11)
        .is_ok());
    assert!(!ix.is_revoked(&credential("c2")), "pruned at its end");
}

#[test]
fn emptiness_is_reported_both_ways() {
    let mut ix = BindingIndex::new();
    assert!(ix.is_empty());
    ix.bind(conn("s", "a"), binding("a", "c", "k", "d", 10), 0)
        .unwrap();
    assert!(!ix.is_empty());
    ix.release(&conn("s", "a"));
    assert!(ix.is_empty());
    assert!(Resources::default().is_empty());
    assert!(!Resources::new([ResourceId::new("x").unwrap()])
        .unwrap()
        .is_empty());
}

#[test]
fn the_work_meters_count_exactly_the_visits_and_index_updates() {
    let mut ix = BindingIndex::new();
    assert_eq!(ix.work(), IndexWork::default());
    ix.bind(conn("s", "a"), binding("a", "c1", "k1", "d1", 10), 0)
        .unwrap();
    assert_eq!(ix.work().index_updates, 4, "one per subject");
    ix.bind(conn("s", "b"), binding("b", "c2", "k2", "d2", 20), 0)
        .unwrap();
    assert_eq!(ix.work().index_updates, 8);
    assert_eq!(ix.work().holders_visited, 0);
    let (fences, _) = ix.expire(10);
    assert_eq!(fences.len(), 1);
    assert_eq!(
        ix.work(),
        IndexWork {
            holders_visited: 1,
            index_updates: 12,
        }
    );
    ix.revoke(credential("c2"), 30, 11);
    assert_eq!(
        ix.work(),
        IndexWork {
            holders_visited: 2,
            index_updates: 16,
        }
    );
    // Releasing touches the index but visits nobody.
    ix.bind(conn("s", "c"), binding("c", "c3", "k3", "d3", 99), 12)
        .unwrap();
    ix.release(&conn("s", "c"));
    assert_eq!(
        ix.work(),
        IndexWork {
            holders_visited: 2,
            index_updates: 24,
        }
    );
}

#[test]
fn expire_always_ends_even_when_a_deadline_has_no_entry() {
    // Force the one inconsistency `expire` must survive: a deadline whose
    // holder is not bound. Before the deadline was popped first, this looped
    // for ever. Run it on a thread so a regression fails instead of hanging.
    let mut ix: BindingIndex<Entry> = BindingIndex::new();
    ix.bind(conn("s", "a"), binding("a", "c1", "k1", "d1", 20), 0)
        .unwrap();
    ix.deadlines.insert((5, conn("s", "ghost")));
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = ix.expire(30);
        let _ = tx.send((result, ix.len(), ix.deadlines.len()));
    });
    let ((fences, next), len, deadlines) = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("expire returned");
    assert_eq!(
        fenced(&fences),
        vec![conn("s", "a")],
        "the ghost fences nothing"
    );
    assert_eq!(next, None);
    assert_eq!((len, deadlines), (0, 0), "the stale deadline is dropped");
}

#[test]
fn a_stale_deadline_never_cuts_a_live_lease() {
    // A deadline left over at the old lease (as a refresh could leave one if
    // the index ever disagreed) must not fence the binding's newer lease.
    let mut ix: BindingIndex<Entry> = BindingIndex::new();
    ix.bind(conn("s", "a"), binding("a", "c1", "k1", "d1", 500), 0)
        .unwrap();
    ix.deadlines.insert((10, conn("s", "a")));
    let (fences, next) = ix.expire(20);
    assert!(fences.is_empty(), "the live lease runs to 500");
    assert_eq!(next, Some(500));
    assert!(ix.grant(&conn("s", "a"), 20).is_ok());
    assert_eq!(ix.deadlines.len(), 1, "the stale deadline is dropped");
    // The real deadline still fences.
    let (fences, _) = ix.expire(500);
    assert_eq!(fenced(&fences), vec![conn("s", "a")]);
    assert_eq!(fences[0].cause, FenceCause::Expired { at: 500 });
}

#[test]
fn the_binding_carries_the_provisioned_durable_keys_across_a_refresh() {
    let mut ix = BindingIndex::new();
    let bound = binding("alice", "old", "k1", "d1", 100);
    let keys = bound.keys;
    ix.bind(conn("s1", "a"), bound, 0).unwrap();
    assert_eq!(ix.get(&conn("s1", "a")).map(|b| b.keys), Some(keys));
    let refresh = Refresh {
        credential: CredentialId::new("new").unwrap(),
        key: KeyId::new("k2").unwrap(),
        device: DeviceId::new("d2").unwrap(),
        source_expires_at: 400,
        epoch: 1,
    };
    ix.refresh(&conn("s1", "a"), refresh, 50).unwrap();
    // Same identity, same keys: admission under the refreshed entry still
    // writes them without a lookup.
    assert_eq!(ix.get(&conn("s1", "a")).map(|b| b.keys), Some(keys));
}
