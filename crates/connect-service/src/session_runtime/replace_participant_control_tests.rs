//! C1a counter-tests for the rvoip participant control.
use super::*;
use std::time::Duration;

#[derive(Default)]
struct Seen(Mutex<Vec<OwnerEvent>>, tokio::sync::Notify);
impl OwnerEvents for Seen {
    fn deliver(&self, _: SlotRef, event: OwnerEvent) {
        self.0.lock().expect("seen").push(event);
        self.1.notify_one();
    }
}

fn slot() -> SlotRef {
    connect_session_runtime::Runtime::new(1, 8)
        .open(connect_session_runtime::SessionKey {
            tenant: connect_session_runtime::TenantId::new("t1").expect("tenant"),
            session: connect_session_runtime::SessionId::new("s1").expect("session"),
        })
        .expect("slot")
}

/// C1a counter-test: with no staged replacement registered for the replace
/// (or for that connection), every preparation call is refused before
/// anything reaches rvoip, and no owner event is raised. The skeleton
/// refused everything; this refuses only what it cannot route.
#[tokio::test]
async fn an_unregistered_replace_is_refused_and_nothing_is_sent() {
    let seen = Arc::new(Seen::default());
    let control = RvoipParticipantControl::new(
        tokio::runtime::Handle::current(),
        OwnerEventPump::start(seen.clone()),
    );
    let calls = tokio::task::spawn_blocking(move || {
        let results = (
            control.attach("op-1", "phone"),
            control.plan("op-1", "phone"),
            control.activate("op-1", "phone", Plan { muted_only: true }),
            control.preroll("op-1", "phone"),
            control.observe("op-1", "phone"),
            control.start_endpoint("op-1", "phone"),
        );
        assert!(control.core_replacement("op-1").is_none());
        control.probe("op-1", "phone", true);
        control.decoder_observed("op-1", true);
        control.interrupt("op-1");
        control.forget("op-1");
        results
    })
    .await
    .expect("calls");
    assert_eq!(calls.0, Err(ControlError::Refused("staged replacement")));
    assert_eq!(calls.1, Err(LiveRefusal::Missing("staged replacement")));
    assert_eq!(calls.2, Err(ControlError::Refused("staged replacement")));
    assert_eq!(calls.3, Err(LiveRefusal::Missing("staged replacement")));
    assert_eq!(calls.4, Err(ControlError::Refused("staged replacement")));
    assert_eq!(calls.5, Err(LiveRefusal::Missing("staged replacement")));
    tokio::task::yield_now().await;
    assert!(seen.0.lock().expect("seen").is_empty());
}

/// C1a counter-test: only Core's `NotRequired` observation lets readiness
/// proceed. Media ready under a DTMF policy, pending digits, an answer or
/// an observation before media are all still pending.
#[test]
fn only_not_required_is_ready() {
    use EndpointConfirmationObservation as O;
    for observed in [
        O::Answered,
        O::MediaReady,
        O::BeforeAnswerOrMedia,
        O::IncorrectDigits,
        O::PendingDigits,
        O::AlreadyObserved,
        O::Confirmed,
        O::AlreadyConfirmed,
    ] {
        assert_eq!(
            confirmation(observed),
            Confirmation::Pending,
            "{observed:?}"
        );
    }
    assert_eq!(confirmation(O::NotRequired), Confirmation::NotRequired);
}

/// C1a counter-test: rvoip refusals keep their meaning. Only Core's
/// metadata try-lock is `MetadataBusy` (the retryable case); a cancelled
/// replacement is stale, a Core deadline expired, anything else forbidden.
#[test]
fn rvoip_refusals_map_to_what_preparation_decides_on() {
    use rvoip_core::participant_transitions::ParticipantTransitionError as T;
    let metadata = ParticipantControlError::Media(StreamControlError::MetadataBusy);
    assert!(busy(&metadata));
    assert_eq!(refusal(&metadata), LiveRefusal::Busy);
    for other in [
        ParticipantControlError::Media(StreamControlError::NotReady),
        ParticipantControlError::Transition(T::Conflict),
        ParticipantControlError::Authority,
        ParticipantControlError::Unsupported,
    ] {
        assert!(!busy(&other));
        assert_eq!(refusal(&other), LiveRefusal::Forbidden);
    }
    assert_eq!(
        refusal(&ParticipantControlError::Cancelled),
        LiveRefusal::Stale
    );
    assert_eq!(
        refusal(&ParticipantControlError::Deadline),
        LiveRefusal::Expired
    );
    assert_eq!(kind(&ParticipantControlError::Authority), "authority");
}

/// C1b: a busy refusal raises `CoreAvailable` from rvoip's metadata release
/// (a real control-metadata lock), once, and a cancelled replace raises
/// nothing.
#[tokio::test]
async fn core_available_comes_from_the_metadata_release() {
    use rvoip_core::staged_streams::metadata_release::ReleaseMutex;
    let seen = Arc::new(Seen::default());
    let pump = OwnerEventPump::start(seen.clone());
    let core = ReleaseMutex::new(());
    let held = core.lock().expect("hold");
    let (busy, refused) = metadata_release::recording(|| core.try_lock().is_err());
    assert!(busy, "Core is busy");
    assert_eq!(refused.len(), 1);
    let runtime = tokio::runtime::Handle::current();
    core_available_on_release(
        &runtime,
        pump.clone(),
        slot(),
        "op-1".into(),
        refused.clone(),
        CancellationToken::new(),
    );
    let unrelated = ReleaseMutex::new(());
    drop(unrelated.lock().unwrap());
    tokio::task::yield_now().await;
    assert!(seen.0.lock().unwrap().is_empty());
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    core_available_on_release(
        &runtime,
        pump,
        slot(),
        "op-2".into(),
        refused.clone(),
        cancelled.clone(),
    );
    drop(held);
    tokio::time::timeout(Duration::from_secs(3), seen.1.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        seen.0.lock().expect("seen").clone(),
        [OwnerEvent::CoreAvailable {
            original: "op-1".into()
        }]
    );
}
