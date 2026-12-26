//! A dial that this server ended itself. Its own end proves nothing about the
//! phone: `failed` needs a refusal that was received (connect-operations.md,
//! "`failed` requires known failure"). What this runtime kept for the dial is
//! free either way, because its own side is gone.
use super::*;

/// The SIP library's report at the end of a dial.
struct Ended(Option<u16>);
impl crate::TelephoneConnectionRuntimeObservation for Ended {
    fn observe_absent(&self, id: &str, generation: u64) -> Result<()> {
        if id == "core-first" && generation == 1 {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
    fn refused(&self) -> Option<u16> {
        self.0
    }
}

struct Dial {
    f: Fixture,
    caller: Caller,
    dial: String,
    signal: Arc<InitialTelephoneSignaling>,
    /// Connections in use while the phone rings.
    ringing: usize,
}
fn ringing() -> Dial {
    let mut f = Fixture::new();
    drop(f.packet_scope.take());
    let caller = Caller {
        keys: f.keys.clone(),
        parts: f.parts.clone(),
        request: f.request.clone(),
        policies: [f.policy.clone(), f.policy.clone()],
    };
    let request = caller.invitation("first", &[1]);
    caller.command(&f.store, 0, &request).unwrap();
    let (dial, signal) = caller.begin_dial_signal(&f.store, &request);
    let ringing = occupied(&f.store);
    Dial {
        f,
        caller,
        dial,
        signal,
        ringing,
    }
}

#[test]
fn a_phone_that_never_replied_leaves_its_dial_unknown_and_its_room_free() {
    let d = ringing();
    d.f.store
        .settle_initial_telephone_cleanup(&d.signal, &Ended(None))
        .unwrap();
    let record = read(&d.f.store, &d.caller.keys[0], &d.dial);
    assert_eq!(record.state, OperationState::Unknown);
    // Freed by this runtime's own end, so it is not a lost call and nobody
    // has to release it.
    assert_eq!(record.custody, None);
    assert_eq!(occupied(&d.f.store), d.ringing - 1);
    // A second report changes nothing.
    d.f.store
        .settle_initial_telephone_cleanup(&d.signal, &Ended(Some(487)))
        .unwrap();
    assert_eq!(
        state(&d.f.store, &d.caller.keys[0], &d.dial),
        OperationState::Unknown
    );
}

#[test]
fn a_phone_whose_refusal_arrived_leaves_its_dial_failed() {
    for status in [487, 486, 603] {
        let d = ringing();
        d.f.store
            .settle_initial_telephone_cleanup(&d.signal, &Ended(Some(status)))
            .unwrap();
        let record = read(&d.f.store, &d.caller.keys[0], &d.dial);
        assert_eq!(record.state, OperationState::Failed, "{status}");
        assert_eq!(record.custody, None);
        assert_eq!(occupied(&d.f.store), d.ringing - 1);
    }
}

#[test]
fn a_status_that_is_no_refusal_does_not_make_a_dial_failed() {
    for status in [0, 100, 180, 200, 299, 700] {
        let d = ringing();
        d.f.store
            .settle_initial_telephone_cleanup(&d.signal, &Ended(Some(status)))
            .unwrap();
        assert_eq!(
            state(&d.f.store, &d.caller.keys[0], &d.dial),
            OperationState::Unknown,
            "{status}"
        );
    }
}
