//! Wire admission must survive restart and roll back on durable-write failure.
use super::media_fixture::*;
use crate::{Limits, Store};

#[test]
fn committed_start_admissions_survive_another_store_handle_and_restart() {
    let (f, _) = call_setup();
    f.store
        .execute(&f.key.id, &call_start(&f, "start"))
        .unwrap();
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert!(f.store.begin_voice_dispatch(&job).unwrap().is_some());
    let reopened = Store::open(f.store.path(), Limits::default()).unwrap();
    assert!(!reopened.begin_voice_dispatch(&job).unwrap().is_some());
    reopened.recover_voice_calls().unwrap();
    assert!(!reopened.begin_voice_dispatch(&job).unwrap().is_some());
    assert!(reopened.claim_voice_job().unwrap().is_none());

    let (f, _, s) = sip_setup();
    f.store
        .execute(&f.key.id, &sip_start(&f, "start", &s))
        .unwrap();
    let job = f.store.claim_sip_leg_job().unwrap().unwrap();
    assert!(f.store.sip_dispatch_allowed(&job).unwrap());
    let reopened = Store::open(f.store.path(), Limits::default()).unwrap();
    assert!(!reopened.sip_dispatch_allowed(&job).unwrap());
    reopened.recover_sip_legs().unwrap();
    assert!(!reopened.sip_dispatch_allowed(&job).unwrap());
    assert!(reopened.claim_sip_leg_job().unwrap().is_none());
}

#[test]
fn failed_start_admission_write_does_not_consume_the_dispatch_fence() {
    let (f, _) = call_setup();
    f.store
        .execute(&f.key.id, &call_start(&f, "start"))
        .unwrap();
    f.store.connection().unwrap().execute_batch(
        "CREATE TRIGGER fail_admission BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=50 BEGIN SELECT RAISE(ABORT,'fixture'); END;",
    ).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store.claim_voice_job().err().unwrap().code,
        "storage-unavailable"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_admission")
        .unwrap();
    let job = f.store.claim_voice_job().unwrap().unwrap();
    assert!(f.store.begin_voice_dispatch(&job).unwrap().is_some());
    assert!(!f.store.begin_voice_dispatch(&job).unwrap().is_some());
}

#[test]
fn failed_end_admission_write_leaves_the_exact_generation_claimed() {
    let (f, _, s) = sip_setup();
    let leg = active_sip(&f, &s);
    f.store
        .execute(&f.key.id, &sip_end(&f, "end", &leg))
        .unwrap();
    let pending = f.store.pending_sip_end_for_test(&leg);
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_end BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind=50 AND NEW.mutation_id GLOB 'telephone_progress_sip_*'
         BEGIN SELECT RAISE(ABORT,'fixture'); END;",
        )
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store.claim_sip_leg_job().unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(f.store.pending_sip_end_for_test(&leg), pending);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_end")
        .unwrap();
    let job = crate::append_budget::measure(&f.store, "sip.end.claim-retry", (1, 0), || {
        f.store.claim_sip_leg_job().unwrap().unwrap()
    });
    assert_eq!(job.action, crate::SipLegAction::End);
    assert_eq!(job.leg.id, leg);
    assert_eq!(job.end_intent_id, Some(pending.0));
    assert!(crate::append_budget::measure(
        &f.store,
        "sip.end.wire-gate",
        (0, 0),
        || { f.store.sip_dispatch_allowed(&job).unwrap() }
    ));
    let reopened = Store::open(f.store.path(), Limits::default()).unwrap();
    assert!(!reopened.sip_dispatch_allowed(&job).unwrap());
    reopened.recover_sip_legs().unwrap();
    assert!(reopened.claim_sip_leg_job().unwrap().is_none());
}

#[test]
fn competing_store_handles_admit_only_one_physical_voice_start() {
    let (f, _) = call_setup();
    f.store
        .execute(&f.key.id, &call_start(&f, "start"))
        .unwrap();
    let job = f.store.claim_voice_job().unwrap().unwrap();
    let other = Store::open(f.store.path(), Limits::default()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            barrier.wait();
            f.store.begin_voice_dispatch(&job).unwrap().is_some()
        });
        let second = scope.spawn(|| {
            barrier.wait();
            other.begin_voice_dispatch(&job).unwrap().is_some()
        });
        assert_ne!(first.join().unwrap(), second.join().unwrap());
    });
}

#[test]
fn a_call_settled_in_a_restored_copy_starts_no_next_step_of_its_task() {
    let (f, task) = call_setup();
    f.run(&invoke(&task, "start", call_start(&f, "start")))
        .unwrap();
    let job = f.store.claim_voice_job().unwrap().unwrap();
    f.store
        .finish_voice_job(&job, "in-progress", Some("provider-call"), None, None)
        .unwrap();
    let path = f.store.path().with_file_name("restored-copy.sqlite3");
    f.store.backup(&path).unwrap();
    let copy = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let facts = || -> u64 {
        copy.connection()
            .unwrap()
            .query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
                r.get(0)
            })
            .unwrap()
    };
    copy.recover_voice_calls().unwrap();
    let read = copy.claim_voice_job().unwrap().unwrap();
    assert_eq!(read.action, crate::VoiceAction::Poll);
    let before = facts();
    copy.finish_voice_job(&read, "ended", Some("provider-call"), None, None)
        .unwrap();
    // The only new fact is the call's own result: no message, dial or task step.
    assert_eq!(facts(), before + 1);
    assert_eq!(copy.voice_evidence(&job.call.id).unwrap().0.state, "ended");
    assert!(copy.claim_voice_job().unwrap().is_none());
    assert!(copy.claim_sip_leg_job().unwrap().is_none());
}
