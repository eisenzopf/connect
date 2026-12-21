//! Custodian metadata only; no physical call, IO permit or reader is fabricated.
use super::*;
use crate::changed_rows::Changed as _;
use crate::PrivateInitialTelephonePhase::*;

impl Scene {
    pub(super) fn phase(&self) -> Result<crate::PrivateInitialTelephonePhase> {
        self.f.store.private_initial_telephone_phase(&self.phone)
    }
}

/// Counts exactly what the call's watcher waits for: committed Store writes.
pub(super) struct Commits(std::sync::atomic::AtomicUsize);
impl crate::StoreChangeSignal for Commits {
    fn changed(&self, _: &crate::StoreChange) {}
    fn committed(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
impl Commits {
    pub(super) fn watch(store: &Store) -> std::sync::Arc<Self> {
        let commits = std::sync::Arc::new(Self(Default::default()));
        let signal: std::sync::Arc<dyn crate::StoreChangeSignal> = commits.clone();
        store.register_store_changes(&signal).unwrap();
        commits
    }
    pub(super) fn take(&self) -> usize {
        self.0.swap(0, std::sync::atomic::Ordering::SeqCst)
    }
}

/// The watcher reads a phase only after a commit or at the expiry the probe
/// returned, so each write that moves the phase must signal a commit.
/// `Closed` is covered beside its own fixture in `returning`.
#[test]
fn every_private_sip_phase_write_signals_a_commit_and_names_its_expiry() {
    let s = Scene::with_controller(Some("phase-commits"));
    let commits = Commits::watch(&s.f.store);
    let until = || {
        let (phase, until) =
            s.f.store
                .private_initial_telephone_phase_until(&s.phone)
                .unwrap();
        assert!(until.expect("an open phase names its expiry") > crate::now());
        phase
    };
    assert_eq!(until(), Quarantined);
    // Reading a phase is not a change of one.
    assert_eq!(commits.take(), 0);
    let receipt = s.applied();
    assert_eq!(until(), Prepared);
    assert!(commits.take() > 0, "prepared without a commit");
    s.f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    assert_eq!(until(), Applied);
    assert!(commits.take() > 0, "applied without a commit");
    s.f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    commits.take();
    s.f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(until(), Established);
    assert!(commits.take() > 0, "established without a commit");
}

/// A prepared attempt that nobody applies ends with its lease, and nothing
/// commits then. The probe must name a moment no later than that lease.
#[test]
fn a_prepared_private_sip_phase_names_its_operation_lease() {
    let s = Scene::with_controller(Some("phase-lease"));
    let _receipt = s.applied();
    let lease: i64 =
        s.f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT lease_expires_at FROM private_execution_operations WHERE record_id=?1",
                [s.root.record_id()],
                |r| r.get(0),
            )
            .unwrap();
    let (phase, until) =
        s.f.store
            .private_initial_telephone_phase_until(&s.phone)
            .unwrap();
    assert_eq!(phase, Prepared);
    assert!(until.unwrap() <= lease);
}

#[test]
fn private_sip_phase_tracks_original_claim_application_and_sealed_lifetime_without_idle_readers() {
    let s = Scene::with_controller(Some("phase-controller"));
    assert_eq!(s.phase().unwrap(), Quarantined);
    let public = s.f.store.session_ready_origins.lock().unwrap().len();
    let receipt = s.applied();
    assert_eq!(s.phase().unwrap(), Prepared);
    assert!(s
        .f
        .store
        .try_private_initial_telephone_admission_read(s.phone.clone())
        .is_err());
    assert!(s.packets().is_err());
    s.f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    assert_eq!(s.phase().unwrap(), Applied);
    assert!(s.packets().unwrap().current());
    s.f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    s.f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    s.change_fixture()
        .execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&s.root.credential],
        )
        .changed();
    assert_eq!(s.phase().unwrap(), Established);
    let writer = [AuthorityScope::conversation(&s.f.cid, AuthorityMode::Write).unwrap()];
    drop(s.f.store.try_acquire_authority(&writer).unwrap());
    assert_eq!(
        s.f.store.session_ready_origins.lock().unwrap().len(),
        public
    );
    assert_eq!(s.f.count("initial_telephone_operations"), 1);
}

#[test]
fn private_sip_phase_keeps_presence_after_media_withdrawal_but_current_route_still_required() {
    let s = Scene::with_controller(Some("phase-purpose"));
    let receipt = s.captured();
    s.f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    for key in [&s.f.keys[0], &s.policy.endpoint_credential_id] {
        let mut operations = s.f.store.revalidate(key).unwrap().scope.operations;
        operations.retain(|p| p != "connection.offer" && p != "stream.subscribe");
        s.change_fixture()
            .execute(
                "UPDATE credentials SET operations=?2 WHERE id=?1",
                params![key, serde_json::to_string(&operations).unwrap()],
            )
            .changed();
    }
    assert!(s.packets().is_err());
    assert_eq!(s.phase().unwrap(), Established);
    s.change_fixture()
        .execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&s.policy.route_credential_id],
        )
        .changed();
    assert!(s.phase().is_err());
}

#[test]
fn private_sip_phase_rechecks_original_physical_authority_and_pending_controller() {
    for sealed in [false, true] {
        for fault in 0..5 {
            let s = Scene::with_controller(Some("phase-physical"));
            let receipt = s.captured();
            if sealed {
                s.f.store
                    .complete_native_consultation(&receipt)
                    .unwrap()
                    .unwrap();
            }
            let (sql, key) = match fault {
                0 => (
                    "UPDATE credentials SET revoked=1 WHERE id=?1",
                    s.root.credential.as_str(),
                ),
                1 => (
                    "UPDATE devices SET revoked=1 WHERE id=?1",
                    "private-sip-device",
                ),
                2 => (
                    "UPDATE credentials SET recipients='[]' WHERE id=?1",
                    s.policy.route_credential_id.as_str(),
                ),
                3 => (
                    "UPDATE connections SET generation=generation+1 WHERE id=?1",
                    s.phone.connection_id(),
                ),
                _ => (
                    "UPDATE participants SET active=0 WHERE participant_id=?1",
                    s.f.pids[2].as_str(),
                ),
            };
            s.change_fixture().execute(sql, [key]).unwrap();
            assert_eq!(
                s.phase().is_ok(),
                sealed && fault == 0,
                "sealed={sealed}, fault={fault}"
            );
        }
    }
}

#[test]
fn private_sip_phase_cannot_bootstrap_original_call_in_another_runtime() {
    let s = Scene::with_controller(Some("phase-backup"));
    let receipt = s.captured();
    s.f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    let path = s.f._dir.path().join("phase-backup.sqlite3");
    s.f.store.backup(&path).unwrap();
    let restored = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    assert!(restored.private_initial_telephone_phase(&s.phone).is_err());
    assert_eq!(s.phase().unwrap(), Established);
}

#[test]
fn answered_private_sip_can_finish_quarantined_admission_before_connected_record() {
    let s = Scene::with_connection_state(Some("phase-before-connected"), false, false);
    assert_eq!(s.phase().unwrap(), Quarantined);
    let admission =
        s.f.store
            .try_private_initial_telephone_admission_read(s.phone.clone())
            .unwrap();
    assert!(admission.current() && admission.is_private_admission() && !admission.is_connected());
    drop(admission);
    assert!(s.packets().is_err());
    assert!(s.read().is_err());
    s.change_fixture()
        .execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&s.policy.route_credential_id],
        )
        .changed();
    assert!(s.phase().is_err());
}

mod snapshots;
