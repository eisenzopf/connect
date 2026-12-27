//! A started handoff whose reservation the Session owner holds tries the
//! owner's prepared locks. A refused try must leave audio asked to let go
//! until the next try has ended, as on the other handoff writers.
use super::*;
use connect_protocol::transitions::OutgoingDisposition;

#[tokio::test]
async fn a_started_handoff_of_a_session_owner_keeps_audio_asked_until_its_next_try() {
    let (f, _, _, consultation, chosen) = owner_transfer_fixture();
    f.engage_session();
    super::super::super::handoff_reads::add_policy(&f, 0);
    let owner = enroll(&f, "session", consultation.record_id(), &chosen);
    let legs = [chosen[0].clone(), chosen[2].clone(), chosen[1].clone()];
    let command = handoff_command(&f, consultation.record_id(), &legs);
    admit_owned_handoff_by(&f, &command, 0);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(3));
    let origin = f
        .store
        .owned_native_handoff_origin(&f.keys[0], command, &wait)
        .unwrap();
    let plan = super::super::super::handoff_custody::plan(
        &f,
        &legs,
        &origin,
        OutgoingDisposition::Observe,
    );
    let read = owner
        .planning_read(&f.store, &origin, &legs, &wait)
        .unwrap();
    let lease = f
        .store
        .prepare_owned_native_handoff(read, plan, &owner)
        .unwrap()
        .unwrap();
    assert!(lease.session_owner_reservation().is_some());
    let signal = f.store.authority.release_signal();
    let (attempt, read) = loop {
        let seen = signal.seen();
        let turn = f
            .store
            .try_begin_prepared_native_handoff(&lease, lease.expires_at(), &wait, || Ok(()))
            .unwrap();
        if let Some(started) = turn {
            break started;
        }
        wait.block(signal, seen).unwrap();
    };
    drop(read);
    let admission = attempt.admission();
    super::super::super::handoff_custody::audio_readers::overlapping_audio_gives_way(&f, |wait| {
        f.store
            .try_native_handoff_started_scene_write(&admission, wait)
            .map(drop)
            .map(|()| true)
    })
    .await;
}
