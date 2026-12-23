//! A backup opened as another copy, beside a live original, must neither dial
//! nor hang up the provider calls that the original accepted.
use super::*;
use ProviderSessionVoiceAction as Action;

struct Copy {
    _host: crate::connection_control::TaskSessionHost,
    store: Arc<Store>,
    worker: Arc<ProviderSessionVoiceWorker>,
    origin: ProviderSessionVoiceOrigin,
}
impl Copy {
    /// The steps the provider host takes when it starts on this file.
    fn open(path: &std::path::Path) -> Self {
        let store = Store::open_owned_for_test(path, Limits::default()).unwrap();
        let host = store.session_host_for_test();
        let store = Arc::new(store);
        let worker = store.acquire_provider_session_voice_worker().unwrap();
        store.recover_provider_session_voice(&worker).unwrap();
        let mut pending = store.pending_provider_session_voice(&worker).unwrap();
        assert_eq!(pending.len(), 1);
        Self {
            _host: host,
            store,
            worker,
            origin: pending.remove(0),
        }
    }
    fn restore(f: &Fixture) -> Self {
        let path = f._dir.path().join("copy.sqlite3");
        f.store.backup(&path).unwrap();
        Self::open(&path)
    }
    fn begin(&self, action: Action) -> Result<Option<ProviderSessionVoiceDispatch>> {
        self.store
            .begin_provider_session_voice(&self.worker, &self.origin, action, &manifest())
    }
}
fn ringing(f: &Fixture) -> ProviderSessionVoiceOrigin {
    let o = f.origin();
    let w = f.worker();
    let started = f
        .begin(&w, &o, Action::Start)
        .capture(Ok(receipt(&o, "ringing", "created", false)));
    f.store.record_provider_session_voice(&started).unwrap();
    o
}
#[test]
fn a_restored_copy_reads_but_never_hangs_up_the_original_provider_call() {
    let f = Fixture::new();
    let o = ringing(&f);
    let copy = Copy::restore(&f);
    assert_eq!(copy.origin.id(), o.id());
    assert!(copy.begin(Action::End).unwrap().is_none());
    // The provider's own report still settles the call here.
    let seen = copy
        .begin(Action::Status)
        .unwrap()
        .unwrap()
        .capture(Ok(receipt(&copy.origin, "ended", "seen-ended", true)));
    let view = copy.store.record_provider_session_voice(&seen).unwrap();
    assert_eq!(view.state, ProviderCallState::Ended);
    assert!(view.closed_at.is_some());
    // The original still owns its one hang-up.
    f.begin(&f.worker(), &o, Action::End);
}
#[test]
fn a_restored_copy_never_dials_a_provider_call_the_original_prepared() {
    let f = Fixture::new();
    let o = f.origin();
    let copy = Copy::restore(&f);
    assert_eq!(copy.origin.id(), o.id());
    assert_eq!(
        copy.begin(Action::Start).unwrap_err().code,
        crate::RESTORED_COPY
    );
    // Any refusal of it here keeps the original's outcome unknown.
    assert!(copy
        .store
        .refuse_provider_session_voice_unstarted(&copy.origin, "cancelled")
        .unwrap());
    let view = load_view(&copy.store.connection().unwrap(), o.id()).unwrap();
    assert_eq!(view.state, ProviderCallState::Unknown);
    assert_eq!(view.problem.as_deref(), Some(crate::RESTORED_COPY));
    assert!(view.closed_at.is_some());
    assert!(copy
        .store
        .pending_provider_session_voice(&copy.worker)
        .unwrap()
        .is_empty());
    f.begin(&f.worker(), &o, Action::Start)
        .start_request()
        .unwrap();
}
#[test]
fn an_ordinary_reopen_still_hangs_up_its_own_provider_call() {
    let f = Fixture::new();
    ringing(&f);
    let path = f.store.path().to_owned();
    let Fixture {
        _session_host: host,
        _dir: dir,
        store,
        ..
    } = f;
    drop(host);
    drop(store);
    let same = Copy::open(&path);
    assert!(same.begin(Action::End).unwrap().is_some());
    drop(dir);
}
