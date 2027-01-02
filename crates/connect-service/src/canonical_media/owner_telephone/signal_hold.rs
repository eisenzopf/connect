//! Test support only. Another holder owns a phone's control metadata at the
//! instant the service looks at one key of its confirmation, as the media
//! path does for a moment in production. Nothing is faked: the service asks
//! Core with the real event and gets Core's real answer.
use rvoip_core::{
    orchestrator::participant_control::DeviceReplacementEndpointEvent as Event,
    staged_streams::StreamController,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

struct Hold {
    operation: String,
    digits: String,
    time: Duration,
    held: Arc<AtomicUsize>,
}
static NEXT: Mutex<Option<Hold>> = Mutex::new(None);

impl crate::Service {
    /// The next time the phone of the move `operation` keys `digits`, its
    /// control metadata is held for `time` before that key is looked at. The
    /// count says how often this happened: at most once.
    pub fn hold_phone_confirmation_for_test(
        &self,
        operation: &str,
        digits: &str,
        time: Duration,
    ) -> Arc<AtomicUsize> {
        let held = Arc::new(AtomicUsize::new(0));
        *NEXT.lock().unwrap() = Some(Hold {
            operation: operation.into(),
            digits: digits.into(),
            time,
            held: held.clone(),
        });
        held
    }
}

pub(super) fn before(operation: &str, event: &Event, controller: &Arc<StreamController>) {
    let Event::Dtmf { digits } = event else {
        return;
    };
    let mut next = NEXT.lock().unwrap();
    if !next
        .as_ref()
        .is_some_and(|hold| hold.operation == operation && &hold.digits == digits)
    {
        return;
    }
    let hold = next.take().unwrap();
    drop(next);
    let holder =
        crate::canonical_native_streams::selection_probe::hold_metadata(controller.clone());
    hold.held.fetch_add(1, Ordering::SeqCst);
    std::thread::spawn(move || {
        std::thread::sleep(hold.time);
        drop(holder);
    });
}
