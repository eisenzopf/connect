//! Test support only. Another change of the call lands inside one step of a
//! called phone: between its look at the revision and its own change, or
//! between that change and its record. Nothing is faked: Core and the Store
//! give their real answers.
use super::policy::Leg;
use rvoip_core::staged_streams::StreamController;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhoneHearsStep {
    BeforeItsChange,
    BeforeItsRecord,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhoneHearsHold {
    Waiting,
    Inside,
    Moved,
    Released,
}
struct Hold {
    phone: String,
    step: PhoneHearsStep,
    state: watch::Sender<PhoneHearsHold>,
}
static NEXT: Mutex<Option<Hold>> = Mutex::new(None);

impl crate::Service {
    /// The next time this phone begins to hear somebody, it stops at `step`
    /// until something else has moved its revision, or until the test says
    /// `Released`. This happens at most once.
    pub fn hold_phone_hears_for_test(
        &self,
        phone: &str,
        step: PhoneHearsStep,
    ) -> watch::Sender<PhoneHearsHold> {
        let state = watch::channel(PhoneHearsHold::Waiting).0;
        *NEXT.lock().unwrap() = Some(Hold {
            phone: phone.into(),
            step,
            state: state.clone(),
        });
        state
    }
}

pub(super) async fn at(step: PhoneHearsStep, leg: &Leg, controller: &StreamController, seen: u64) {
    let hold = {
        let mut next = NEXT.lock().unwrap();
        if !next.as_ref().is_some_and(|hold| {
            hold.step == step && hold.phone == leg.signal.origin().connection_id()
        }) {
            return;
        }
        next.take().unwrap()
    };
    hold.state.send_replace(PhoneHearsHold::Inside);
    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < until && !leg.cancel.is_cancelled() {
        if *hold.state.borrow() == PhoneHearsHold::Released {
            return;
        }
        if controller.revision() != seen {
            hold.state.send_replace(PhoneHearsHold::Moved);
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
