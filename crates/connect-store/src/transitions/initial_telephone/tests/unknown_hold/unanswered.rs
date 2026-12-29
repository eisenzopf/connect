//! The server's own release of dials that nobody answered before a crash. The
//! rule is in docs/developer/telephone-unanswered-release.md.
use super::*;

/// Every dial of these tests has to be answered within this time, and its INVITE
/// says so.
const LIMIT: u32 = 30;
/// The dial, its limit and twice the 32 s of a SIP transaction.
const OVER: i64 = LIMIT as i64 + 32 + 32;

struct Phones {
    store: Option<Store>,
    host: Option<crate::connection_control::TaskSessionHost>,
    caller: Caller,
    dir: tempfile::TempDir,
    began: i64,
}
impl Phones {
    fn new(switched_on: bool) -> Self {
        let Fixture {
            packet_scope,
            _session_host: host,
            _dir: dir,
            store,
            ids,
            keys,
            parts,
            request,
            policy,
        } = Fixture::new();
        drop(packet_scope);
        let policy = InitialTelephonePolicy {
            release_unanswered: switched_on,
            ..policy
        };
        let other = InitialTelephonePolicy {
            endpoint_id: crate::provisioning::endpoint_fixture::verified(
                &store,
                &keys[0],
                &ids[2],
                "other-phone",
                "phone",
                EndpointTransport::Telephone,
                "+15555550122",
            ),
            endpoint_credential_id: keys[2].clone(),
            ..policy.clone()
        };
        Self {
            store: Some(store),
            host: Some(host),
            caller: Caller {
                keys,
                parts,
                request,
                policies: [policy, other],
            },
            dir,
            began: crate::now(),
        }
    }
    fn store(&self) -> &Store {
        self.store.as_ref().unwrap()
    }
    fn limit(&mut self, connections: usize) {
        self.store.as_mut().unwrap().limits.connections = connections;
    }
    fn invite(&self, session: &str) -> session_control::Request {
        let request = self.caller.invitation(session, &[1, 2]);
        self.caller.command(self.store(), 0, &request).unwrap();
        request
    }
    /// The server dies and starts again on this file.
    fn restart_on(&mut self, path: &std::path::Path) {
        self.restart_after(path, || {});
    }
    fn restart_after(&mut self, path: &std::path::Path, stopped: impl FnOnce()) {
        drop(self.store.take());
        let saved = self.host.take().unwrap().stop_for_restart();
        stopped();
        let store = Store::open_owned_for_test(path, Limits::default()).unwrap();
        self.host = Some(store.restored_session_host_for_test(saved, &self.caller.keys[0]));
        self.store = Some(store);
    }
    fn restart(&mut self) {
        let path = self.store().path.clone();
        self.restart_on(&path);
    }
    fn custody(&self, dial: &str) -> Option<CallCustody> {
        read(self.store(), &self.caller.keys[0], dial).custody
    }
    /// Appended journal facts. Nothing is written while this stays the same.
    fn written(&self) -> i64 {
        self.store()
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM main.journal", [], |r| r.get(0))
            .unwrap()
    }
}

#[test]
fn a_refused_request_frees_the_unanswered_dial_of_its_session_once_its_time_is_over() {
    let mut phones = Phones::new(true);
    let first = phones.invite("first");
    let second = phones.invite("second");
    let clock = crate::test_clock::Clock::at(phones.began);
    let dials = [&first, &second].map(|r| phones.caller.begin_dial(phones.store(), r));
    phones.restart();
    clock.set(phones.began + OVER - 1);
    let refused = phones.caller.dial(phones.store(), &first, 2).err().unwrap();
    assert_eq!(refused.code, "reconciliation-required");

    // Nobody asks, so nothing is written, however late it is.
    clock.set(phones.began + OVER + 1000);
    let written = phones.written();
    assert_eq!(occupied(phones.store()), 2);
    assert_eq!(phones.custody(&dials[0]), Some(CallCustody::Held));
    assert_eq!(phones.written(), written);

    phones.caller.dial(phones.store(), &first, 2).unwrap();
    assert_eq!(phones.custody(&dials[0]), Some(CallCustody::Released));
    // It frees no more than the request needs.
    assert_eq!(phones.custody(&dials[1]), Some(CallCustody::Held));
    let key = &phones.caller.keys[0];
    let now = read(phones.store(), key, &dials[0]);
    assert_eq!(now.state, OperationState::Unknown);
    // Ending the other Session finds its dial over in the same way.
    phones
        .store()
        .require_session_provider_releases(&second.conversation_id, &second.session_id)
        .unwrap();
    assert_eq!(phones.custody(&dials[1]), Some(CallCustody::Released));
    // A person's release comes too late and changes nothing.
    let late = phones
        .store()
        .execute_operation_action(key, release("late", &dials[0], now.revision))
        .unwrap_err();
    assert_eq!(late.code, "conflict");
}

#[test]
fn full_connections_free_the_unanswered_dials_of_other_sessions() {
    let mut phones = Phones::new(true);
    let lost = [phones.invite("first"), phones.invite("second")];
    let untouched = phones.invite("untouched");
    let clock = crate::test_clock::Clock::at(phones.began);
    let dials = lost
        .each_ref()
        .map(|r| phones.caller.begin_dial(phones.store(), r));
    phones.restart();
    phones.limit(2);
    clock.set(phones.began + OVER - 1);
    let refused = phones
        .caller
        .dial(phones.store(), &untouched, 1)
        .err()
        .unwrap();
    assert_eq!(refused.code, "capacity-exceeded");
    clock.set(phones.began + OVER + 2);
    phones.caller.dial(phones.store(), &untouched, 1).unwrap();
    for dial in &dials {
        assert_eq!(phones.custody(dial), Some(CallCustody::Released));
    }
}

#[test]
fn a_start_frees_all_unanswered_dials_and_later_starts_write_nothing() {
    let mut phones = Phones::new(true);
    let sessions = ["one", "two", "three", "four"].map(|session| phones.invite(session));
    let dials = sessions
        .each_ref()
        .map(|r| phones.caller.begin_dial(phones.store(), r));
    let clock = crate::test_clock::Clock::at(phones.began + OVER + 2);
    phones.restart();
    assert_eq!(occupied(phones.store()), 0);
    let moments = |phones: &Phones| dials.each_ref().map(|dial| phones.custody(dial));
    let released = [Some(CallCustody::Released); 4];
    assert_eq!(moments(&phones), released);
    let written = phones.written();
    for _ in 1..=2 {
        phones.restart();
        assert_eq!(moments(&phones), released);
        assert_eq!(occupied(phones.store()), 0);
        assert_eq!(phones.written(), written);
    }
    drop(clock);
    // A clock that was set back does not disturb a start.
    phones.restart();
    assert_eq!(moments(&phones), released);
}

#[test]
fn a_person_who_was_first_leaves_the_server_nothing_to_release() {
    let mut phones = Phones::new(true);
    let first = phones.invite("first");
    let dial = phones.caller.begin_dial(phones.store(), &first);
    let clock = crate::test_clock::Clock::at(phones.began + 1);
    phones.restart();
    clock.set(phones.began + OVER + 2);
    let revision = read(phones.store(), &phones.caller.keys[0], &dial).revision;
    phones
        .store()
        .execute_operation_action(&phones.caller.keys[0], release("person", &dial, revision))
        .unwrap();
    let written = phones.written();
    phones
        .store()
        .require_session_provider_releases(&first.conversation_id, &first.session_id)
        .unwrap();
    phones.restart();
    assert_eq!(phones.written(), written);
    assert_eq!(phones.custody(&dial), Some(CallCustody::Released));
    let now = read(phones.store(), &phones.caller.keys[0], &dial);
    assert_eq!(now.revision, revision + 1);
}

#[test]
fn a_dial_stays_held_when_its_trunk_was_off() {
    let mut phones = Phones::new(false);
    let first = phones.invite("first");
    let dial = phones.caller.begin_dial(phones.store(), &first);
    // The switch counts from the next dial on.
    for policy in &mut phones.caller.policies {
        policy.release_unanswered = true;
    }
    let _late = crate::test_clock::Clock::at(phones.began + OVER + 1000);
    phones.restart();
    let refused = phones.caller.dial(phones.store(), &first, 2).err().unwrap();
    assert_eq!(refused.code, "reconciliation-required");
    assert_eq!(phones.custody(&dial), Some(CallCustody::Held));
}

#[test]
fn a_restored_copy_frees_only_the_dials_that_it_made_itself() {
    let mut phones = Phones::new(true);
    let first = phones.invite("first");
    let second = phones.invite("second");
    let original = phones.caller.begin_dial(phones.store(), &first);
    let copy = phones.dir.path().join("copy.sqlite3");
    phones.store().backup(&copy).unwrap();
    let secret = |path: &std::path::Path| {
        let mut name = path.as_os_str().to_owned();
        name.push(".durable-installation");
        name
    };
    std::fs::copy(secret(&phones.store().path), secret(&copy)).unwrap();
    let clock = crate::test_clock::Clock::at(phones.began + OVER + 100);
    phones.restart_on(&copy);
    assert_eq!(phones.custody(&original), Some(CallCustody::Held));
    phones.restart_after(&copy, || {
        let owner = crate::InstallationOwnership::acquire(&copy).unwrap();
        assert!(Store::take_over_provider_account(&owner, &copy).unwrap());
    });
    let refused = phones.caller.dial(phones.store(), &first, 2).err().unwrap();
    assert_eq!(refused.code, "reconciliation-required");

    let own = phones.caller.begin_dial(phones.store(), &second);
    clock.set(phones.began + 2 * OVER + 200);
    phones.restart();
    assert_eq!(phones.custody(&own), Some(CallCustody::Released));
    assert_eq!(phones.custody(&original), Some(CallCustody::Held));
}

#[test]
fn ending_a_session_looks_only_at_its_own_dials_however_full_the_server_is() {
    let mut phones = Phones::new(true);
    let first = phones.invite("first");
    let second = phones.invite("second");
    let clock = crate::test_clock::Clock::at(phones.began);
    let dials = [&first, &second].map(|r| phones.caller.begin_dial(phones.store(), r));
    phones.restart();
    phones.limit(2);
    clock.set(phones.began + OVER + 2);
    assert_eq!(occupied(phones.store()), 2);
    phones
        .store()
        .require_session_provider_releases(&first.conversation_id, &first.session_id)
        .unwrap();
    assert_eq!(phones.custody(&dials[0]), Some(CallCustody::Released));
    // Full connections are no reason to touch the call of another Session.
    assert_eq!(phones.custody(&dials[1]), Some(CallCustody::Held));
}

/// Fail the journal commit that would first permit the INVITE to leave. An
/// allocated dialog alone must never be reinterpreted as a submitted call.
#[test]
fn first_dial_commit_failure_grants_no_signaling_and_recovers_without_a_provider_claim() {
    let mut phones = Phones::new(true);
    let first = phones.invite("before-dial");
    let retained = phones.invite("already-submitted");
    phones.caller.begin_dial(phones.store(), &retained);
    let operation = {
        let store = phones.store();
        let origin = phones.caller.dial(store, &first, 1).unwrap();
        let attempt = Arc::new(
            store
                .begin_initial_telephone_allocation(&origin)
                .unwrap()
                .unwrap(),
        );
        store
            .record_initial_telephone_allocation(
                &attempt,
                "core-before-dial",
                "before-dial@fixture",
            )
            .unwrap();
        let before = phones.written();
        let reached = Arc::new(std::sync::OnceLock::new());
        let capture = reached.clone();
        let boundary = store.authority_writer_boundary.clone();
        store.connection().unwrap().commit_hook(Some(move || {
            // Preserve the real commit boundary and veto an otherwise valid append.
            let _ = capture.set(boundary.before_commit());
            true
        }));
        let signal = store.begin_initial_telephone_signaling(attempt);
        let boundary = store.authority_writer_boundary.clone();
        store
            .connection()
            .unwrap()
            .commit_hook(Some(move || boundary.before_commit()));
        assert_eq!(reached.get(), Some(&false));
        assert_eq!(signal.err().unwrap().code, "storage-unavailable");
        assert_eq!(phones.written(), before);
        let call = crate::transitions::private_execution::sip::call(
            &store.connection().unwrap(),
            origin.record_id(),
        )
        .unwrap()
        .unwrap();
        assert!(call.binding.is_some());
        assert!(!call.submitted);
        // Check the live directory before recovery can discard a leaked hold.
        store
            .require_session_provider_releases(&first.conversation_id, &first.session_id)
            .unwrap();
        assert_eq!(
            store
                .require_session_provider_releases(&retained.conversation_id, &retained.session_id)
                .unwrap_err()
                .code,
            "reconciliation-required"
        );
        origin.operation_id().to_owned()
    };
    phones.restart();
    let who = &phones.caller.keys[0];
    let result = read(phones.store(), who, &operation);
    assert_eq!(result.state, OperationState::Failed);
    assert!(result.custody.is_none());
    let after = phones.written();
    phones.restart();
    let again = read(phones.store(), &phones.caller.keys[0], &operation);
    assert_eq!(again.record_id, result.record_id);
    assert_eq!(again.state, OperationState::Failed);
    assert!(again.custody.is_none());
    assert_eq!(phones.written(), after);
}
