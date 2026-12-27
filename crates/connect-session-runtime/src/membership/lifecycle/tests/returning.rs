//! Somebody makes an offer in time to come back, and the reconnect time runs
//! out before their first audio.
use super::*;
use crate::connection::{
    tests::{answer, ready_report, request, spec},
    OfferAuthority,
};
use crate::Negotiation;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

const OFFER_ENDS: u64 = 45_000;

struct Return {
    m: SessionMembership,
    s: Session,
    timer: GraceTimer,
    offer: Negotiation,
    /// Whether the offer's credentials still count.
    current: Arc<AtomicBool>,
}

fn offer(s: &mut Session, n: &str, current: &Arc<AtomicBool>) -> Negotiation {
    let generation = s.attachment(&c(&format!("core-{n}"))).unwrap().generation;
    let current = current.clone();
    let mut request = request(n);
    request.deadline = OFFER_ENDS;
    s.accepted_offer(
        spec(n),
        request,
        generation,
        Arc::new(move |revision| OfferAuthority {
            current: current.load(Ordering::Relaxed),
            binding: true,
            expected_revision: Some(revision),
            capacity: true,
        }),
    )
    .unwrap()
}

/// The last device is gone at tick 0. The same person offers a new one one
/// tick before the time is over.
fn returning() -> Return {
    let (mut m, mut s, _) = opened("alice", &[]);
    m.attach(&mut s, &a("alice"), c("old")).unwrap();
    let generation = s.attachment(&c("old")).unwrap().generation;
    m.public_flow(&mut s, &c("old"), generation).unwrap();
    m.confirm_start(&s, "c1", "s1", m.revision()).unwrap();
    m.detach(&mut s, &c("old")).unwrap();
    let timer = m.grace_timer().unwrap().clone();
    s.at(timer.at - 1);
    m.attach(&mut s, &a("alice"), c("core-1")).unwrap();
    let current = Arc::new(AtomicBool::new(true));
    let offer = offer(&mut s, "1", &current);
    Return {
        m,
        s,
        timer,
        offer,
        current,
    }
}

impl Return {
    fn complete(&mut self) {
        self.s.answer_offer(&self.offer, answer(1)).unwrap();
        self.s.ready_offer(&self.offer, ready_report()).unwrap();
    }
    fn audio(&mut self) -> Result<bool, Refusal> {
        let generation = self.s.attachment(&c("core-1")).unwrap().generation;
        self.m.public_flow(&mut self.s, &c("core-1"), generation)
    }
    /// What the server does once the time is over.
    fn waits(&mut self) -> Option<u64> {
        let until = self.s.pending_offer_deadline();
        if until.is_none() {
            self.m
                .grace_expiry(&mut self.s, &self.timer, false)
                .unwrap();
        }
        until
    }
    fn ended(&mut self) {
        assert_eq!(self.waits(), None);
        assert!(self.audio().is_err());
        assert_eq!(self.s.public_participants(), 0);
    }
}

#[test]
fn a_late_answer_and_late_first_audio_resume_the_call() {
    for (answered, heard) in [(1, 1), (1, 9_000), (9_000, 9_000), (14_998, 14_999)] {
        let mut r = returning();
        r.s.at(r.timer.at);
        assert_eq!(r.waits(), Some(OFFER_ENDS));
        r.s.at(r.timer.at + answered);
        r.complete();
        assert_eq!(r.waits(), Some(OFFER_ENDS), "the first audio follows");
        r.s.at(r.timer.at + heard);
        assert!(r.audio().unwrap());
        assert!(r.m.grace_timer().is_none());
        assert_eq!(r.s.public_participants(), 1);
    }
}

#[test]
fn no_audio_by_the_end_of_that_offer_ends_the_call() {
    for answered in [false, true] {
        let mut r = returning();
        r.s.at(r.timer.at);
        if answered {
            r.complete();
        }
        r.s.at(OFFER_ENDS - 1);
        assert_eq!(r.waits(), Some(OFFER_ENDS), "answered: {answered}");
        r.s.at(OFFER_ENDS);
        assert!(r.audio().is_err(), "answered: {answered}");
        r.ended();
    }
}

#[test]
fn a_device_one_moment_too_late_and_a_second_offer_change_nothing() {
    let mut r = returning();
    r.s.at(r.timer.at);
    assert!(matches!(
        r.m.attach(&mut r.s, &a("alice"), c("core-2")),
        Err(Refusal::Ended)
    ));
    let generation = r.s.attachment(&c("core-1")).unwrap().generation;
    let mut again = request("2");
    again.deadline = OFFER_ENDS + 30_000;
    let mut other = spec("2");
    other.runtime_connection = spec("1").runtime_connection;
    assert!(r
        .s
        .accepted_offer(
            other,
            again,
            generation,
            Arc::new(|revision| OfferAuthority {
                current: true,
                binding: true,
                expected_revision: Some(revision),
                capacity: true,
            })
        )
        .is_err());
    assert_eq!(r.waits(), Some(OFFER_ENDS));
    r.s.at(OFFER_ENDS);
    r.ended();
}

#[test]
fn a_right_that_goes_during_the_wait_ends_the_call_at_once() {
    for answered in [false, true] {
        let mut r = returning();
        r.s.at(r.timer.at + 10);
        if answered {
            r.complete();
        }
        assert_eq!(r.waits(), Some(OFFER_ENDS));
        r.current.store(false, Ordering::Relaxed);
        assert!(r.audio().is_err(), "answered: {answered}");
        r.ended();
    }
}

#[test]
fn a_device_that_leaves_during_the_wait_ends_the_call_at_once() {
    for answered in [false, true] {
        let mut r = returning();
        r.s.at(r.timer.at + 10);
        if answered {
            r.complete();
        }
        r.m.detach(&mut r.s, &c("core-1")).unwrap();
        r.s.release_offer(&r.offer);
        r.ended();
    }
}
