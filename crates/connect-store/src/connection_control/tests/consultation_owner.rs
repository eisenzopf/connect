//! The Store asks the live Session right before it commits a consultation
//! command, and tells it afterwards what became of the record.
use super::*;
use crate::{ConsultationCommand, ConsultationOwner, ConsultationRecord, ConsultationTurn};
use connect_protocol::transitions::{OperationAction, OperationState};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Told {
    Decide(ConsultationTurn),
    Recorded(String, ConsultationRecord),
    Ended(String, bool),
    CancelAsked(String),
}

#[derive(Default)]
pub(super) struct Live {
    refuses: AtomicBool,
    told: Mutex<Vec<Told>>,
}

impl Live {
    pub(super) fn install(f: &Fixture) -> Arc<Self> {
        let live = Arc::new(Self::default());
        f.store.install_consultation_owner(live.clone()).unwrap();
        live
    }
    pub(super) fn refuse(&self, refuses: bool) {
        self.refuses.store(refuses, Ordering::Release);
    }
    pub(super) fn told(&self) -> Vec<Told> {
        std::mem::take(&mut *self.told.lock().unwrap())
    }
    fn hear(&self, told: Told) {
        self.told.lock().unwrap().push(told);
    }
}

impl ConsultationOwner for Live {
    fn decide(&self, turn: &ConsultationTurn) -> crate::Result<()> {
        self.hear(Told::Decide(turn.clone()));
        if self.refuses.load(Ordering::Acquire) {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn recorded(&self, turn: &ConsultationTurn, record: ConsultationRecord) {
        self.hear(Told::Recorded(turn.record.clone(), record));
    }
    fn ended(&self, turn: &ConsultationTurn, cancelled: bool) {
        self.hear(Told::Ended(turn.record.clone(), cancelled));
    }
    fn invitation(&self, _: &str, _: &str, _: &str) -> Option<String> {
        None
    }
    fn cancel_asked(&self, turn: &ConsultationTurn) {
        self.hear(Told::CancelAsked(turn.record.clone()));
    }
}

fn cancel(f: &Fixture, key: &str, target: &str) -> OperationState {
    let action = |action| f.store.execute_operation_action(key, action).unwrap();
    action(OperationAction::Cancel {
        operation_id: format!("cancel-{target}"),
        target_operation_id: target.into(),
        reason: None,
    });
    action(OperationAction::Get {
        operation_id: target.into(),
    })
    .state
}

#[test]
fn a_consultation_is_decided_once_with_its_people_and_ends_with_its_cancel() {
    let f = Fixture::new();
    let live = Live::install(&f);
    let (f, sources, command, origin) = consultation_reads::fixture_sources(f, false, 3);
    let record = origin.record_id().to_owned();
    let told = live.told();
    let [Told::Decide(turn), Told::Recorded(kept, ConsultationRecord::Kept)] = told.as_slice()
    else {
        panic!("{told:?}");
    };
    assert_eq!((kept, &turn.record), (&record, &record));
    assert_eq!(turn.consultation, record);
    assert_eq!(turn.session, "session");
    assert_eq!(turn.conversation, f.cid);
    assert_eq!(turn.revision, command.expected_revision);
    assert_eq!(turn.expires_at, origin.request().expires_at);
    let mut private = vec![f.pids[0].clone(), f.pids[2].clone()];
    private.sort();
    let people = ConsultationCommand::Consult {
        agent: sources[0].connection_id().into(),
        remote: sources[1].connection_id().into(),
        private,
    };
    assert_eq!(turn.command, people);
    // A repetition is answered from the journal. The Session is not asked.
    live.refuse(true);
    let again = f.store.admit_transition_command(&f.keys[0], command);
    assert_eq!(again.unwrap().record_id, record);
    assert_eq!(live.told(), []);
    let cancelled = cancel(&f, &f.keys[0], "native-consultation");
    assert_eq!(cancelled, OperationState::Cancelled);
    assert_eq!(live.told(), [Told::Ended(record, true)]);
}

#[test]
fn a_return_that_the_session_refuses_is_not_recorded_and_can_be_asked_again() {
    let (f, command, key, parent) = consultation_returns::fixture();
    let live = Live::install(&f);
    let entries = || f.count("durable_journal_facts");
    let before = entries();
    live.refuse(true);
    let refused = f.store.admit_transition_command(&key, command.clone());
    assert_eq!(refused.unwrap_err().code, "forbidden");
    assert_eq!(entries(), before);
    let told = live.told();
    let [Told::Decide(turn)] = told.as_slice() else {
        panic!("{told:?}");
    };
    assert_eq!(turn.command, ConsultationCommand::Return);
    assert_eq!(turn.consultation, parent);
    live.refuse(false);
    let accepted = f
        .store
        .admit_transition_command(&key, command.clone())
        .unwrap();
    assert_ne!(accepted.record_id, parent);
    let told = live.told();
    assert!(
        matches!(&told[..], [Told::Decide(turn), Told::Recorded(id, ConsultationRecord::Kept)]
        if turn.record == accepted.record_id && *id == accepted.record_id)
    );
}

/// Nobody may keep waiting for a record that is not there.
#[test]
fn a_failed_commit_says_that_the_record_is_absent() {
    let (f, command, key, _) = consultation_returns::fixture();
    let live = Live::install(&f);
    f.store.connection().unwrap().commit_hook(Some(|| true));
    assert!(f.store.admit_transition_command(&key, command).is_err());
    let told = live.told();
    assert!(
        matches!(&told[..], [Told::Decide(turn), Told::Recorded(id, ConsultationRecord::Absent)]
            if turn.record == *id),
        "{told:?}"
    );
}

#[test]
fn an_expired_consultation_is_settled_by_name_and_only_when_it_is_due() {
    let f = Fixture::new();
    let live = Live::install(&f);
    let (f, _, _, origin) = consultation_reads::fixture_sources(f, false, 3);
    let record = origin.record_id();
    live.told();
    assert!(!f.store.settle_expired_consultation(record).unwrap());
    assert_eq!(live.told(), []);
    let _late = crate::test_clock::Clock::at(origin.request().expires_at + 1);
    assert!(f.store.settle_expired_consultation(record).unwrap());
    assert_eq!(live.told(), [Told::Ended(record.to_owned(), false)]);
    assert!(!f.store.settle_expired_consultation(record).unwrap());
}

/// The owner never exposes an invitation in this fixture. A caller that
/// vanished between admission and returning the result cannot strand it.
#[test]
fn party_loss_settles_an_unexpired_original_without_an_invitation_once() {
    let f = Fixture::new();
    let live = Live::install(&f);
    let (f, _, _, origin) = consultation_reads::fixture_sources(f, false, 3);
    let record = origin.record_id();
    let owner: Arc<dyn ConsultationOwner> = live.clone();
    let other: Arc<dyn ConsultationOwner> = Arc::new(Live::default());
    let end = |id: &str| f.store.settle_departed_consultation(&owner, id).unwrap();
    let facts = || f.count("durable_journal_facts");
    live.told();
    assert!(!f.store.settle_expired_consultation(record).unwrap());
    let before = facts();
    assert_eq!(
        f.store
            .settle_departed_consultation(&other, record)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(!end("not-committed"));
    assert_eq!(facts(), before);
    assert!(end(record));
    assert!(!end(record));
    assert_eq!(facts(), before + 1);
    assert_eq!(live.told(), [Told::Ended(record.to_owned(), false)]);
    let result = f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "native-consultation".into(),
            },
        )
        .unwrap();
    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(result.problem.unwrap()["code"], "private-leg-ended");
}

/// The first private sound never came. The people were connected all the same,
/// so only a return, a handoff or a loss ends their talk for the Session.
#[test]
fn an_interruption_after_the_switch_ends_nothing_for_the_session() {
    let (f, sources, _, origin) = consultation_attempts::fixture();
    let receipt = consultation_attempts::capture(&f, &sources, &origin);
    let live = Live::install(&f);
    let owner: Arc<dyn ConsultationOwner> = live.clone();
    assert!(
        !f.store
            .settle_departed_consultation(&owner, origin.record_id())
            .unwrap(),
        "an applied switch awaiting its report owns the outcome"
    );
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    f.store
        .record_native_consultation_interrupted(&receipt, "timeout")
        .unwrap();
    assert_eq!(live.told(), []);
}
