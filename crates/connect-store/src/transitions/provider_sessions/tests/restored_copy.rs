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

const KNOWN: &str = "12345678-1234-1234-1234-123456789016";
const RANG_LATER: &str = "12345678-1234-1234-1234-123456789015";
#[test]
fn a_restored_copy_never_adopts_an_incoming_call_of_the_original() {
    let f = Fixture::incoming();
    let w = f.worker();
    let p = incoming_policy(&f, &w, "incoming");
    incoming_import(&f, &w, &p, KNOWN, "in-progress");
    let path = f._dir.path().join("copy.sqlite3");
    f.store.backup(&path).unwrap();
    // This one rings after the backup, so nothing in the copy names it.
    let later = incoming_import(&f, &w, &p, RANG_LATER, "in-progress")
        .calls
        .remove(0);
    let copy = Copy::open(&path);
    assert!(!copy.store.takes_incoming_calls());
    copy.store
        .configure_provider_voice_ingress(&copy.worker, p.clone())
        .unwrap();
    // A result of a search is refused too, wherever it came from.
    let since = journal::test_latest_since(&f.store.connection().unwrap()).unwrap();
    let foreign = f
        .store
        .begin_provider_voice_scan(&w, &p, &manifest())
        .unwrap()
        .capture(vec![incoming_receipt(since, RANG_LATER, "in-progress")])
        .unwrap();
    assert_eq!(
        copy.store
            .record_provider_voice_scan(&foreign)
            .err()
            .unwrap()
            .code,
        "authority-unavailable"
    );
    let refused = copy
        .store
        .begin_provider_voice_scan(&copy.worker, &p, &manifest())
        .err()
        .unwrap();
    assert_eq!(refused.code, "authority-unavailable");
    assert_eq!(
        journal::counts(&copy.store.connection().unwrap())
            .unwrap()
            .0,
        1
    );
    // Reading the known call goes on, ending it does not.
    assert!(copy.begin(Action::Status).unwrap().is_some());
    assert!(copy.begin(Action::End).unwrap().is_none());
    // A backup of the copy is no holder either.
    let second = f._dir.path().join("second.sqlite3");
    copy.store.backup(&second).unwrap();
    assert!(!Copy::open(&second).store.takes_incoming_calls());
    // The original goes on as before.
    f.begin(&w, &later, Action::End);
}
#[test]
fn an_ordinary_reopen_still_takes_incoming_calls() {
    let f = Fixture::incoming();
    let w = f.worker();
    let p = incoming_policy(&f, &w, "incoming");
    incoming_import(&f, &w, &p, KNOWN, "in-progress");
    let path = f.store.path().to_owned();
    let Fixture {
        _dir: dir,
        store,
        _mounted: mounted,
        ..
    } = f;
    drop(w);
    drop(mounted);
    drop(store);
    let same = Copy::open(&path);
    same.store
        .configure_provider_voice_ingress(&same.worker, p.clone())
        .unwrap();
    assert!(same
        .store
        .begin_provider_voice_scan(&same.worker, &p, &manifest())
        .is_ok());
    drop(dir);
}

/// The operator stops the copy, records the takeover and starts it again.
fn taken_over(copy: Copy) -> Copy {
    let path = copy.store.path().to_owned();
    drop(copy);
    let owner = InstallationOwnership::acquire(&path).unwrap();
    assert!(Store::take_over_provider_account(&owner, &path).unwrap());
    drop(owner);
    Copy::open(&path)
}
fn read(copy: &Copy, state: &str, event: &str) {
    let seen = copy
        .begin(Action::Status)
        .unwrap()
        .unwrap()
        .capture(Ok(receipt(&copy.origin, state, event, true)));
    copy.store.record_provider_session_voice(&seen).unwrap();
}
#[test]
fn after_a_takeover_each_end_of_the_original_call_needs_a_read_that_finds_it_live() {
    let f = Fixture::new();
    ringing(&f);
    let copy = taken_over(Copy::restore(&f));
    assert!(copy.store.takes_incoming_calls());
    let unread = |copy: &Copy| copy.begin(Action::End).err().unwrap().code;
    // Reads that started before the end was asked for do not count.
    read(&copy, "in-progress", "before-the-end");
    let early = copy.begin(Action::Status).unwrap().unwrap();
    assert_eq!(unread(&copy), crate::RESTORED_COPY);
    let early = early.capture(Ok(receipt(&copy.origin, "in-progress", "early", true)));
    copy.store.record_provider_session_voice(&early).unwrap();
    assert_eq!(unread(&copy), crate::RESTORED_COPY);
    // A failed read is no proof.
    let failed = copy
        .begin(Action::Status)
        .unwrap()
        .unwrap()
        .capture(Err(connect_connector_api::Failure::Uncertain));
    copy.store.record_provider_session_voice(&failed).unwrap();
    assert_eq!(unread(&copy), crate::RESTORED_COPY);
    // After ten seconds the call can be over.
    read(&copy, "in-progress", "too-old");
    std::thread::sleep(crate::LIVE_READ);
    assert_eq!(unread(&copy), crate::RESTORED_COPY);
    read(&copy, "in-progress", "live-now");
    assert!(copy.begin(Action::End).unwrap().is_some());
    assert!(copy.begin(Action::End).unwrap().is_none(), "once only");
}
#[test]
fn after_a_takeover_the_copy_still_never_dials_for_the_original() {
    let f = Fixture::new();
    f.origin();
    let copy = taken_over(Copy::restore(&f));
    assert_eq!(
        copy.begin(Action::Start).unwrap_err().code,
        crate::RESTORED_COPY
    );
}
#[test]
fn the_first_search_starts_at_the_takeover() {
    let f = Fixture::incoming();
    let w = f.worker();
    let p = incoming_policy(&f, &w, "incoming");
    incoming_import(&f, &w, &p, KNOWN, "in-progress");
    let path = f._dir.path().join("copy.sqlite3");
    f.store.backup(&path).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let before = crate::now();
    let copy = taken_over(Copy::open(&path));
    let scan = |copy: &Copy| {
        copy.store
            .configure_provider_voice_ingress(&copy.worker, p.clone())
            .unwrap();
        copy.store
            .begin_provider_voice_scan(&copy.worker, &p, &manifest())
            .unwrap()
    };
    let first = scan(&copy);
    let query = first.query().unwrap();
    assert!(query.since >= before);
    assert_eq!(query.scanned_until, query.since * 1000);
    drop(first);
    // The later start is saved with the first scan and replays.
    std::thread::sleep(std::time::Duration::from_millis(5));
    let first = scan(&copy);
    let until = first.query().unwrap().scan_until;
    assert!(until > query.scanned_until);
    copy.store
        .record_provider_voice_scan(&first.capture(vec![]).unwrap())
        .unwrap();
    let path = copy.store.path().to_owned();
    drop(copy);
    // The later start replays. A round that found nothing saved no cursor,
    // and the cursor stays a lag behind the present, so the next read
    // starts at the takeover again.
    let again = scan(&Copy::open(&path)).query().unwrap();
    assert_eq!(
        (again.since, again.scanned_until),
        (query.since, query.since * 1000)
    );
}
