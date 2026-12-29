//! Grace belongs to the confirmed loss turn, independently of adapter join.
use super::*;
use crate::{CutOutcome, Direction, MoveRequest, MoveVariant, TrackId, TrackKey};

fn active() -> (Runtime, SlotRef, ConnectionId) {
    let (r, slot) = setup();
    commit(&r, slot, open(&[]));
    let device = ConnectionId::new("old").unwrap();
    r.turn(slot, 10, |s| {
        let generation = s.attach_member(device.clone(), &p("host")).unwrap();
        assert!(s.member_public_flow(&device, generation).unwrap());
        s.confirm_member_start("c1", "s1", 0).unwrap();
    })
    .unwrap();
    (r, slot, device)
}

#[test]
fn last_public_fence_arms_once_before_physical_join() {
    let (r, slot, old) = active();
    let other = ConnectionId::new("other").unwrap();
    r.turn(slot, 11, |s| {
        let generation = s.attach_member(other.clone(), &p("host")).unwrap();
        assert!(!s.member_public_flow(&other, generation).unwrap());
        s.fence_connection(&old);
        assert_eq!(s.public_devices(&p("host")), 1);
    })
    .unwrap();
    r.read_membership(slot, |m| {
        assert!(m.owner_of(&old).is_none());
        assert!(m.grace_timer().is_none());
    })
    .unwrap();
    r.turn(slot, 20, |s| s.fence_connection(&other)).unwrap();
    let timer = r
        .read_membership(slot, |m| {
            assert!(m.owner_of(&other).is_none());
            m.grace_timer().unwrap().clone()
        })
        .unwrap();
    assert_eq!(timer.at, 30_020);
    r.turn(slot, 40, |s| {
        s.fence_connection(&other);
        s.detach_device(&old);
        s.detach_device(&other);
        assert_eq!(s.public_participants(), 0);
    })
    .unwrap();
    r.read_membership(slot, |m| assert_eq!(m.grace_timer(), Some(&timer)))
        .unwrap();
    r.turn(slot, 50, |s| {
        let back = ConnectionId::new("back").unwrap();
        let generation = s.attach_member(back.clone(), &p("host")).unwrap();
        assert!(s.member_public_flow(&back, generation).unwrap());
    })
    .unwrap();
    r.read_membership(slot, |m| assert!(m.grace_timer().is_none()))
        .unwrap();
}

fn issued_replacement(
    r: &Runtime,
    slot: SlotRef,
    old: &ConnectionId,
) -> (OriginalId, ConnectionId, crate::CutAttempt) {
    let new = ConnectionId::new("phone").unwrap();
    let id = orig("move").id;
    let attempt = r
        .turn(slot, 11, |s| {
            let audio = TrackKey {
                track: TrackId::new("audio").unwrap(),
                direction: Direction::Receive,
            };
            s.admit_replacement(MoveRequest {
                engagement: crate::SessionEngagement::Active,
                expected_revision: s.topology_revision(),
                original: id.clone(),
                digest: "move".into(),
                variant: MoveVariant::ReplaceAttachment {
                    participant: p("host"),
                    old: old.clone(),
                    new: new.clone(),
                },
                required: vec![audio.clone()],
                deadline: 100,
                drain: None,
                durable: true,
                successor_may_receive: Default::default(),
            })
            .unwrap();
            s.reserved(&id);
            let generation = s.attachment(&new).unwrap().generation;
            s.observe_ready(&id, &audio, generation);
            s.begin_cut(&id, 11).unwrap().attempt
        })
        .unwrap();
    (id, new, attempt)
}

#[test]
fn fenced_incumbent_starts_grace_even_before_a_cut_is_reconciled() {
    let (r, slot, old) = active();
    let (_, _, attempt) = issued_replacement(&r, slot, &old);
    r.turn(slot, 20, |s| {
        s.fence_connection(&old);
        assert_eq!(s.public_participants(), 0);
        s.complete_cut(&attempt, CutOutcome::Uncertain, 20).unwrap();
    })
    .unwrap();
    let timer = r
        .read_membership(slot, |m| m.grace_timer().unwrap().clone())
        .unwrap();
    assert_eq!(timer.at, 30_020);
    r.turn(slot, 40, |s| {
        s.complete_cut(&attempt, CutOutcome::Unpublished, 40)
            .unwrap();
        s.detach_device(&old);
    })
    .unwrap();
    r.read_membership(slot, |m| assert_eq!(m.grace_timer(), Some(&timer)))
        .unwrap();
}

#[test]
fn withdrawn_candidate_only_costs_the_last_flow_if_the_cut_published() {
    for answer in [CutOutcome::Published, CutOutcome::Unpublished] {
        let (r, slot, old) = active();
        let (id, new, attempt) = issued_replacement(&r, slot, &old);
        r.turn(slot, 20, |s| {
            s.withdraw_move_target(&id, &new);
            assert!(s.is_fenced(&new));
            s.complete_cut(&attempt, CutOutcome::Uncertain, 20).unwrap();
            assert!(s.attachment(&old).unwrap().sends);
            assert_eq!(s.public_participants(), 1);
        })
        .unwrap();
        r.read_membership(slot, |m| assert!(m.grace_timer().is_none()))
            .unwrap();
        r.turn(slot, 40, |s| s.complete_cut(&attempt, answer, 40).unwrap())
            .unwrap();
        r.read_membership_with_session(slot, |m, s| {
            if answer == CutOutcome::Published {
                assert_eq!(s.public_participants(), 0);
                assert!(m.owner_of(&old).is_none());
                assert_eq!(m.grace_timer().unwrap().at, 30_040);
            } else {
                assert_eq!(s.public_participants(), 1);
                assert_eq!(m.owner_of(&old), Some(&p("host")));
                assert!(m.grace_timer().is_none());
            }
        })
        .unwrap();
    }
}
