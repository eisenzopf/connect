//! Independent controls for the registration and settlement handoffs.
//! Derive the target from the Session itself and the record from the journal.
use super::*;
use crate::session_runtime::replace::telephone::{Physical, Registration};

struct Held<'a>(&'a Sink);

impl<'a> Held<'a> {
    fn new(sink: &'a Sink) -> Self {
        sink.hold();
        Self(sink)
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

const OP: &str = "telephone-review";

async fn unregistered() -> (Rig, Registration) {
    let r = rig();
    let request = submit(OP, 60_000);
    let candidate = request.new.clone();
    let key = request.key.clone();
    let original = o(OP);
    r.media.hold_preparation.store(true, Ordering::Release);
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    eventually("private candidate", || {
        r.replacer.receipt_state_for_test(r.slot, &original) == Some(ReceiptState::Preparing)
    })
    .await;
    let accepted = r.replacer.stored(&key).unwrap().unwrap().accepted;
    let generation = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            let attachment = s.attachment(&candidate).unwrap();
            assert_eq!(
                attachment.state,
                connect_session_runtime::AttachmentState::Candidate(original.clone())
            );
            attachment.generation
        })
        .unwrap();
    r.carriers.lock().get_mut(&original).unwrap().telephone = Some(Box::default());
    let stamp = Registration {
        slot: r.slot,
        original,
        accepted,
        candidate,
        generation,
    };
    (r, stamp)
}

#[tokio::test]
async fn a_cancel_before_registration_closes_the_start_gate_even_while_its_finish_is_held() {
    let (r, stamp) = unregistered().await;
    let owner = r.replacer.owner();
    let tenant = capacity_tenant(KEYS.tenant).unwrap();
    let held = Held::new(&r.sink);
    r.replacer.cancel(r.slot, &stamp.original);
    eventually("blocked finish", || {
        r.carriers.lock()[&stamp.original].finishing
    })
    .await;
    assert!(owner.settlement_pending(r.slot, &stamp.original));
    assert!(r.replacer.start_telephone(&stamp).is_none());
    assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
    assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
    assert_ne!(r.carriers.held(&tenant), Units::default());
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Writes::default()
        }
    );
    drop(held);
    eventually("original committed", || {
        !owner.settlement_pending(r.slot, &stamp.original)
    })
    .await;
    assert_eq!(finished(&r, OP).unwrap().state, DurableState::Cancelled);
    assert!(r.replacer.start_telephone(&stamp).is_none());
    assert_eq!(r.carriers.held(&tenant), Units::default());
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    r.stop.cancel();
}

#[tokio::test]
async fn slot_reuse_cannot_redirect_a_held_sip_finish_or_reopen_its_callback() {
    for proof in [Physical::Gone, Physical::Uncertain] {
        let (r, stamp) = unregistered().await;
        let owner = r.replacer.owner();
        let token = r.replacer.start_telephone(&stamp).unwrap();
        r.replacer.cancel(r.slot, &stamp.original);
        eventually("parked before close", || {
            token.is_cancelled() && owner.settlement_pending(r.slot, &stamp.original)
        })
        .await;
        owner.close(r.slot).unwrap();
        let successor = owner
            .project_attach(grant().session, c("phone"), p("alice"), 1, "cnv", 1)
            .unwrap();
        assert_ne!(successor, r.slot);
        owner.project_owner(c("phone"), "public-phone", "idn-alice", successor, "cnv");
        let mut stale = stamp.clone();
        stale.slot = successor;
        let mut revision = stamp.clone();
        revision.accepted.accepted_revision += 1;
        for wrong in [&stale, &revision] {
            assert!(r.replacer.start_telephone(wrong).is_none());
            assert!(!r.carriers.telephone_done(wrong, proof));
        }
        assert_eq!(r.sink.writes().finishes, 0);
        let held = Held::new(&r.sink);
        assert!(r.carriers.telephone_done(&stamp, proof));
        eventually("held after turnover", || {
            r.carriers.lock()[&stamp.original].finishing
        })
        .await;
        assert!(owner.settlement_pending(stamp.slot, &stamp.original));
        assert!(!owner.settlement_pending(successor, &stamp.original));
        assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
        assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
        assert_eq!(r.sink.writes().finishes, 0);
        drop(held);
        eventually("recovered finish", || {
            !owner.settlement_pending(stamp.slot, &stamp.original)
        })
        .await;
        let done = r.replacer.stored(&stamp.accepted.key).unwrap().unwrap();
        assert_eq!(done.accepted, stamp.accepted);
        assert_eq!(
            done.state,
            match proof {
                Physical::Gone => DurableState::Cancelled,
                Physical::Uncertain => DurableState::Unknown,
            }
        );
        assert_eq!(
            r.sink.writes(),
            Writes {
                accepts: 1,
                externals: 0,
                finishes: 1,
                journal_entries: 2
            }
        );
        assert_eq!(owner.attached("public-phone").unwrap().slot, successor);
        assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
        assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
        r.stop.cancel();
    }
}
