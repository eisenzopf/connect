//! Actual initial SIP media projection: command SQL independence and fail closed
//! bounded observer custody. No synthetic packet grant or copied read algorithm.
use super::*;

fn answered(f: &Fixture) -> Arc<InitialTelephoneMediaOrigin> {
    let signal = Arc::new(f.signal());
    let capture = signal.capture_answer(signal.sip_call_id(), "pcmu").unwrap();
    f.store
        .record_initial_telephone_answer(&capture)
        .unwrap()
        .media
        .unwrap()
}

#[test]
fn current_initial_sip_read_uses_committed_wal_while_command_sql_is_owned() {
    let f = Fixture::new();
    let media = answered(&f);
    let command = f.store.connection().unwrap();
    let read = f
        .store
        .try_initial_telephone_media_read(media.clone())
        .unwrap();
    assert!(read.current());
    assert!(!read.is_connected(), "an answer does not invent readiness");
    assert_eq!(read.origin().connection_id(), media.connection_id());
    assert_eq!(read.endpoint_actor().identity_id, f.ids[1]);
    assert_eq!(read.member().participant_id, f.parts[1]);
    // A returned media lease retains the file interval, never observer SQL.
    let observers: Vec<_> = f
        .store
        .packet_connections
        .iter()
        .map(|c| c.try_lock().unwrap())
        .collect();
    assert_eq!(observers.len(), crate::packet_observation::OBSERVERS);
    assert!(observers[0]
        .execute("CREATE TABLE forbidden_packet_write(value)", [])
        .is_err());
    drop(observers);
    drop(read);
    drop(command);
}

/// An end or a leave is heard before it is saved. Nothing is written then, so
/// no writer withdraws the reads that the phone's packets hold.
#[test]
fn a_held_phone_read_ends_with_its_person_before_anything_is_saved() {
    for everybody in [false, true] {
        let f = Fixture::new();
        let media = answered(&f);
        let read = || f.store.try_initial_telephone_media_read(media.clone());
        let held = read().unwrap();
        let who = (!everybody).then(|| f.parts[1].as_str());
        let sid = media.source().session_id.clone();
        f.store
            .silence_runtime_roster(&sid, Some(&f.parts[0]))
            .unwrap();
        assert!(held.current(), "somebody else goes");
        f.store.silence_runtime_roster(&sid, who).unwrap();
        assert!(!held.current(), "the phone is still heard");
        assert_eq!(read().unwrap_err().code, "forbidden");
    }
}

#[test]
fn exhausted_observers_refuse_then_recover_without_preserving_withdrawn_rights() {
    let f = Fixture::new();
    let media = answered(&f);
    let observers: Vec<_> = f
        .store
        .packet_connections
        .iter()
        .map(|c| c.try_lock().unwrap())
        .collect();
    assert_eq!(
        f.store
            .try_initial_telephone_media_read(media.clone())
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(observers);
    drop(
        f.store
            .try_initial_telephone_media_read(media.clone())
            .unwrap(),
    );
    f.store
        .revoke(&f.store.revalidate(&f.keys[0]).unwrap(), &f.keys[1])
        .unwrap();
    let command = f.store.connection().unwrap();
    assert_eq!(
        f.store
            .try_initial_telephone_media_read(media)
            .unwrap_err()
            .code,
        Error::unauthorized().code
    );
    drop(command);
}

#[test]
fn cached_initial_sip_facts_do_not_cross_the_original_runtime_epoch() {
    let mut f = Fixture::new();
    let media = answered(&f);
    drop(
        f.store
            .try_initial_telephone_media_read(media.clone())
            .unwrap(),
    );
    // Controlled lifetime change without a SQL commit. A matching database
    // stamp cannot replace the original runtime/installation binding.
    f.store.runtime_epoch.push_str("-successor");
    assert_eq!(
        f.store
            .try_initial_telephone_media_read(media)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn reopened_observer_generation_cannot_reuse_withdrawn_initial_sip_permission() {
    let mut f = Fixture::new();
    let media = answered(&f);
    drop(
        f.store
            .try_initial_telephone_media_read(media.clone())
            .unwrap(),
    );
    drop(f.packet_scope.take());
    assert!(f.store.reap_idle_packet_observers().unwrap());
    f.store
        .revoke(&f.store.revalidate(&f.keys[0]).unwrap(), &f.keys[1])
        .unwrap();
    f.packet_scope = Some(f.store.retain_packet_observers().unwrap());
    let command = f.store.connection().unwrap();
    assert_eq!(
        f.store
            .try_initial_telephone_media_read(media)
            .unwrap_err()
            .code,
        Error::unauthorized().code,
        "reopened SQL counters and retained facts cannot restore revoked authority"
    );
    drop(command);
    assert!(
        f.store.revalidate(&f.keys[0]).is_ok(),
        "ordinary current administration remains independent"
    );
}
