//! The narrow durable boundary of a runtime-owned command (D6).
//!
//! The Session runtime keeps every live decision in memory. What must survive
//! a restart is written through [`DurableSink`], behind the owner turn, by the
//! service's ordered durable worker:
//!
//! 1. one accepted record at admission ([`DurableSink::reserve`]);
//! 2. for each external attempt (a signed takeover or drain sent to devices,
//!    a SIP re-INVITE or BYE, a provider call) the operation moves to
//!    Committing and the attempt is recorded *before* it is sent
//!    ([`DurableSink::begin_external`]);
//! 3. one finished record: the outcome, the operation update and the journal
//!    entries for clients, in one transaction ([`DurableSink::finish`]).
//!
//! Nothing else is written. In-memory work (capture, preparation, readiness,
//! the cut decision, old-receiver retirement) is never journalled. A deadline
//! finishes as Failed with code `expired`. No receipt or notice reports a
//! command done before its finish has committed.
//!
//! The service binds the trait to `connect-durable`
//! ([`super::durable_binding::DurableBinding`]); tests use [`MemorySink`].
pub(crate) use connect_durable::ReplacementAuthority;
pub(crate) use connect_session_runtime::binding::DurableKeys;
use connect_session_runtime::OriginalId;
use std::collections::HashMap;
use std::sync::Mutex;

/// The runtime shares a namespace across owners. Scope its internal key
/// to the durable principal, without changing the client's original ID.
pub(crate) fn replacement_id(tenant: i64, principal: i64, operation: &str) -> Option<OriginalId> {
    scoped_id(
        b"connect:connection.replace:v1\0",
        tenant,
        principal,
        operation,
    )
}

pub(crate) fn offer_id(tenant: i64, principal: i64, operation: &str) -> Option<OriginalId> {
    scoped_id(
        b"connect:connection.offer:v1\0",
        tenant,
        principal,
        operation,
    )
}

fn scoped_id(domain: &[u8], tenant: i64, principal: i64, operation: &str) -> Option<OriginalId> {
    use sha2::{Digest, Sha256};
    OriginalId::new(operation).ok()?;
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(tenant.to_be_bytes());
    digest.update(principal.to_be_bytes());
    digest.update(operation.as_bytes());
    OriginalId::new(&hex::encode(digest.finalize())).ok()
}

/// The caller-scoped identity of one command. A retry with the same key and
/// digest is a replay; with another digest it conflicts.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct OperationKey {
    pub(crate) tenant: String,
    /// The authenticated owner (identity) that submitted the command.
    pub(crate) owner: String,
    pub(crate) operation: String,
    /// The durable keys of `tenant` and `owner`, from the submitter's
    /// credential binding (assigned at provisioning). The durable binding
    /// writes them as they are: no lookup, no provisioning on accept.
    pub(crate) keys: DurableKeys,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AcceptRecord {
    pub(crate) key: OperationKey,
    pub(crate) command_type: &'static str,
    pub(crate) digest: String,
    pub(crate) conversation: String,
    /// The conversation's integer key, from the Session owner.
    pub(crate) conversation_k: i64,
    pub(crate) session: String,
    pub(crate) connection: Option<String>,
    pub(crate) expected_revision: Option<u64>,
    pub(crate) authority: Option<ReplacementAuthority>,
    /// The terminal reserve admission took (connect-durable column).
    pub(crate) terminal_reserve: u16,
    /// The command's deadline, Unix milliseconds; recovery closes an
    /// operation past it Expired instead of Interrupted.
    pub(crate) expires_at: Option<i64>,
}

/// The durable handle of an accepted command, carried by the live move.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AcceptedRef {
    pub(crate) key: OperationKey,
    pub(crate) record_id: String,
    pub(crate) created_at: i64,
    /// Re-admitting an Interrupted operation preserves its ID and advances
    /// its acceptance revision. Stale handles can no longer act on it.
    pub(crate) accepted_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DurableState {
    Accepted,
    Committing,
    Completed,
    Failed,
    Cancelled,
    Unknown,
}

impl DurableState {
    pub(crate) fn is_final(&self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Unknown
        )
    }
}

/// What a finished command records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Finish {
    Completed {
        result_json: String,
    },
    /// One typed problem (G5b): the record stores its durable code and,
    /// when that code does not name it, `{"problem": ..}` in the payload.
    Failed {
        problem: connect_media::replace::FinishProblem,
    },
    Cancelled,
    /// An external attempt's outcome could not be established.
    Unknown,
    /// The deadline passed after an attempt was sent and the media path
    /// (C4) proved by its teardown that nothing took effect: stored
    /// Failed/expired. A plain deadline after an attempt stays Unknown.
    ExpiredAfterTeardown,
    /// The media path lost the replace before anything was sent (owner
    /// stop, endpoint gone). Closed out exactly as start-up recovery does
    /// (`Close::Interrupted`), which leaves the operation ID retryable;
    /// after an attempt was sent it is Unknown instead.
    Interrupted,
}

impl Finish {
    pub(crate) fn expired() -> Self {
        Self::Failed {
            problem: connect_media::replace::FinishProblem::Expired,
        }
    }

    /// The client code the operation record reports for a failed finish.
    pub(crate) fn code(&self) -> Option<&'static str> {
        match self {
            Self::Failed { problem } => Some(problem.code()),
            Self::ExpiredAfterTeardown => {
                Some(connect_media::replace::FinishProblem::Expired.code())
            }
            Self::Interrupted => Some("interrupted"),
            _ => None,
        }
    }

    fn state(&self) -> DurableState {
        match self {
            Self::Completed { .. } => DurableState::Completed,
            Self::Failed { .. } | Self::ExpiredAfterTeardown | Self::Interrupted => {
                DurableState::Failed
            }
            Self::Cancelled => DurableState::Cancelled,
            Self::Unknown => DurableState::Unknown,
        }
    }
}

/// One external attempt, recorded before it is sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExternalAttempt {
    /// Stable across retries of the same logical attempt.
    pub(crate) id: String,
    /// Who carries it out, for example `device-takeover` or `sip-reinvite`.
    pub(crate) provider: &'static str,
    pub(crate) idempotency_key: String,
}

/// One client-visible journal entry written with the finish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JournalNote {
    pub(crate) recipient: String,
    pub(crate) kind: &'static str,
    /// Validated input only. The journal stores the committed state and
    /// address. The operation outcome owns the full result.
    pub(crate) body_json: std::sync::Arc<str>,
    /// The recipient's active participant and epoch, as the owner knew them.
    pub(crate) membership: Option<(String, u64)>,
}

/// The durable view of one command, as recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DurableRecord {
    pub(crate) accepted: AcceptedRef,
    pub(crate) conversation_id: Option<String>,
    pub(crate) session_id: Option<String>,
    pub(crate) connection_id: Option<String>,
    pub(crate) expected_revision: Option<u64>,
    pub(crate) authority: Option<ReplacementAuthority>,
    /// Public operation timestamps, in Unix seconds.
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
    pub(crate) expires_at: Option<i64>,
    pub(crate) digest: String,
    pub(crate) state: DurableState,
    pub(crate) outcome: Option<Finish>,
    pub(crate) attempts: Vec<ExternalAttempt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Accept {
    /// A new command: its accepted record committed.
    New(AcceptedRef),
    /// The same command again: its current record.
    Replay(DurableRecord),
    /// The same operation ID with a different intent.
    Conflict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DurableError {
    /// The write definitely did not commit.
    Refused,
    /// The write may have committed; retry the same call.
    Unknown,
    /// The record is final or unknown to the sink.
    NotOpen,
}

pub(crate) use super::durable_binding::Reservation;

/// The narrow durable boundary. Every method runs on the ordered durable
/// worker's blocking thread, never inside an owner turn or on a media path.
pub(crate) trait DurableSink: Send + Sync + 'static {
    #[cfg(test)]
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        self.reserve(record, &Reservation::default())
    }
    fn reserve(
        &self,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> Result<Accept, DurableError>;
    /// Committing plus the attempt, in one transaction, before sending.
    /// Re-recording the same attempt ID is idempotent.
    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError>;
    /// Outcome, operation update and journal entries in one transaction.
    /// Finishing an already finished record with the same outcome is a no-op.
    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError>;
    /// The stored record of `key`, one read (status after this process
    /// forgot the replace, or after a restart). Not on any live path.
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError>;
}

/// Counted writes, for statement and work budgets in tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Writes {
    pub(crate) accepts: u64,
    pub(crate) externals: u64,
    pub(crate) finishes: u64,
    pub(crate) journal_entries: u64,
}

/// In-memory sink for tests. Behaves like the durable store: replays, one
/// finish, Committing before an attempt, and an optional injected failure.
#[derive(Default)]
pub(crate) struct MemorySink {
    inner: Mutex<MemoryInner>,
}

#[derive(Default)]
struct MemoryInner {
    records: HashMap<OperationKey, DurableRecord>,
    journal: Vec<(String, JournalNote)>,
    writes: Writes,
    next: u64,
    fail_next: Option<DurableError>,
}

impl MemorySink {
    /// Unfinished records (tests).
    pub(crate) fn unfinished(&self) -> Result<Vec<DurableRecord>, DurableError> {
        Ok(self
            .lock()
            .records
            .values()
            .filter(|r| !r.state.is_final())
            .cloned()
            .collect())
    }

    pub(crate) fn writes(&self) -> Writes {
        self.lock().writes
    }

    pub(crate) fn record(&self, key: &OperationKey) -> Option<DurableRecord> {
        self.lock().records.get(key).cloned()
    }

    pub(crate) fn journal(&self) -> Vec<(String, JournalNote)> {
        self.lock().journal.clone()
    }

    /// The next write fails with `error` and records nothing.
    pub(crate) fn fail_next(&self, error: DurableError) {
        self.lock().fail_next = Some(error);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemoryInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl MemoryInner {
    fn injected(&mut self) -> Result<(), DurableError> {
        match self.fail_next.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn open(&mut self, accepted: &AcceptedRef) -> Result<&mut DurableRecord, DurableError> {
        match self.records.get_mut(&accepted.key) {
            Some(record) if record.accepted == *accepted => Ok(record),
            _ => Err(DurableError::NotOpen),
        }
    }
}

impl DurableSink for MemorySink {
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        Ok(self.record(key))
    }

    fn reserve(&self, record: &AcceptRecord, _: &Reservation) -> Result<Accept, DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        if let Some(existing) = inner.records.get(&record.key) {
            return Ok(
                if existing.digest == record.digest && existing.authority == record.authority {
                    Accept::Replay(existing.clone())
                } else {
                    Accept::Conflict
                },
            );
        }
        inner.next += 1;
        let accepted = AcceptedRef {
            key: record.key.clone(),
            record_id: format!("mem-{}", inner.next),
            created_at: chrono::Utc::now().timestamp(),
            accepted_revision: 1,
        };
        inner.records.insert(
            record.key.clone(),
            DurableRecord {
                accepted: accepted.clone(),
                conversation_id: Some(record.conversation.clone()),
                session_id: Some(record.session.clone()),
                connection_id: record.connection.clone(),
                expected_revision: record.expected_revision,
                authority: record.authority.clone(),
                created_at: accepted.created_at,
                updated_at: accepted.created_at,
                expires_at: record.expires_at.map(|ms| ms / 1000),
                digest: record.digest.clone(),
                state: DurableState::Accepted,
                outcome: None,
                attempts: Vec::new(),
            },
        );
        inner.writes.accepts += 1;
        Ok(Accept::New(accepted))
    }

    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        let record = inner.open(accepted)?;
        if record.state.is_final() {
            return Err(DurableError::NotOpen);
        }
        if let Some(old) = record.attempts.iter().find(|a| a.id == attempt.id) {
            return if old == attempt {
                Ok(())
            } else {
                Err(DurableError::Refused)
            };
        }
        record.state = DurableState::Committing;
        record.attempts.push(attempt.clone());
        inner.writes.externals += 1;
        Ok(())
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        let mut inner = self.lock();
        inner.injected()?;
        let record = inner.open(accepted)?;
        if record.state.is_final() {
            return if record.outcome.as_ref() == Some(outcome) {
                Ok(record.clone())
            } else {
                Err(DurableError::NotOpen)
            };
        }
        record.state = outcome.state();
        record.outcome = Some(outcome.clone());
        let done = record.clone();
        let id = accepted.record_id.clone();
        inner
            .journal
            .extend(journal.iter().map(|note| (id.clone(), note.clone())));
        inner.writes.finishes += 1;
        inner.writes.journal_entries += journal.len() as u64;
        Ok(done)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_runtime_original_is_stable_and_owner_scoped() {
        let id = replacement_id(1, 2, "op").unwrap();
        assert_eq!(replacement_id(1, 2, "op").unwrap(), id);
        assert_ne!(replacement_id(2, 2, "op").unwrap(), id);
        assert_ne!(replacement_id(1, 1, "op").unwrap(), id);
        assert_ne!(replacement_id(1, 2, "other").unwrap(), id);
        assert!(replacement_id(1, 2, "").is_none());
    }

    fn record(operation: &str, digest: &str) -> AcceptRecord {
        AcceptRecord {
            key: OperationKey {
                tenant: "tnt".into(),
                owner: "idn".into(),
                operation: operation.into(),
                keys: DurableKeys {
                    tenant: 1,
                    principal: 1,
                },
            },
            command_type: "connection.replace",
            digest: digest.into(),
            conversation: "cnv".into(),
            conversation_k: 7,
            session: "ses".into(),
            connection: Some("conn-1".to_owned()),
            expected_revision: Some(7),
            authority: None,
            terminal_reserve: 1,
            expires_at: None,
        }
    }

    #[test]
    fn accept_replays_the_same_intent_and_conflicts_on_another() {
        let sink = MemorySink::default();
        let Accept::New(accepted) = sink.accept(&record("op", "d1")).unwrap() else {
            panic!("first accept");
        };
        let Accept::Replay(replay) = sink.accept(&record("op", "d1")).unwrap() else {
            panic!("replay");
        };
        assert_eq!(replay.accepted, accepted);
        assert_eq!(sink.accept(&record("op", "d2")).unwrap(), Accept::Conflict);
        assert_eq!(sink.writes().accepts, 1);
    }

    #[test]
    fn an_attempt_is_committing_before_it_is_sent_and_finish_is_once() {
        let sink = MemorySink::default();
        let Accept::New(accepted) = sink.accept(&record("op", "d")).unwrap() else {
            panic!()
        };
        let attempt = ExternalAttempt {
            id: "op:takeover:1".into(),
            provider: "device-takeover",
            idempotency_key: "op:1".into(),
        };
        sink.begin_external(&accepted, &attempt).unwrap();
        sink.begin_external(&accepted, &attempt).unwrap();
        let key = accepted.key.clone();
        assert_eq!(sink.record(&key).unwrap().state, DurableState::Committing);
        assert_eq!(sink.writes().externals, 1);
        let done = Finish::Completed {
            result_json: "{}".into(),
        };
        let note = JournalNote {
            recipient: "idn".into(),
            kind: "operation_updated",
            body_json: "{}".into(),
            membership: None,
        };
        sink.finish(&accepted, &done, std::slice::from_ref(&note))
            .unwrap();
        sink.finish(&accepted, &done, &[note]).unwrap();
        assert_eq!(
            sink.finish(&accepted, &Finish::Cancelled, &[]),
            Err(DurableError::NotOpen)
        );
        assert_eq!(sink.writes().finishes, 1);
        assert_eq!(sink.journal().len(), 1);
        assert!(sink.unfinished().unwrap().is_empty());
        assert_eq!(
            sink.begin_external(&accepted, &attempt),
            Err(DurableError::NotOpen)
        );
    }

    #[test]
    fn an_injected_failure_records_nothing() {
        let sink = MemorySink::default();
        sink.fail_next(DurableError::Unknown);
        assert_eq!(sink.accept(&record("op", "d")), Err(DurableError::Unknown));
        assert!(matches!(
            sink.accept(&record("op", "d")).unwrap(),
            Accept::New(_)
        ));
    }
}
