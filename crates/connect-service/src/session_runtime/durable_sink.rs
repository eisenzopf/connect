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
//! ([`super::durable_binding::DurableBinding`]). Tests also exercise a
//! separate in-memory sink with controllable commit outcomes.
pub(crate) use connect_durable::ReplacementAuthority;
pub(crate) use connect_session_runtime::binding::DurableKeys;
use connect_session_runtime::OriginalId;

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

pub(crate) fn session_end_id(tenant: i64, principal: i64, operation: &str) -> Option<OriginalId> {
    scoped_id(b"connect:session.end:v1\0", tenant, principal, operation)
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
    /// A cancellation admitted before issue, applied after definitive
    /// nonpublication. The journal knows if the operation reached Committing.
    CancelledAfterNonpublication,
    /// An external attempt's outcome could not be established.
    Unknown,
    /// The exact SIP cut was applied but the successor was not certified.
    /// Preserve topology without a client result or live grant.
    UnknownAfterCut,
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
    pub(crate) fn resolved_cancel(&self, begun: bool) -> Option<Self> {
        matches!(self, Self::CancelledAfterNonpublication).then_some(if begun {
            // Committing cannot transition to Cancelled (connect-operations).
            Self::Failed {
                problem: connect_media::replace::FinishProblem::NotPublished,
            }
        } else {
            Self::Cancelled
        })
    }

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
            Self::Cancelled | Self::CancelledAfterNonpublication => DurableState::Cancelled,
            Self::Unknown | Self::UnknownAfterCut => DurableState::Unknown,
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
    /// What the saved operation attempted outside, as its record shows it.
    pub(crate) effects: Vec<connect_protocol::transitions::OperationEffect>,
}

impl DurableRecord {
    /// Only the exact signed finish can advance the membership revision.
    /// This predicate never grants a successor or changes the public outcome.
    pub(crate) fn applied_cut(&self) -> bool {
        self.state == DurableState::Completed
            || (self.state == DurableState::Unknown
                && self.outcome == Some(Finish::UnknownAfterCut)
                && self.authority.as_ref().and_then(|a| a.transport)
                    == Some(connect_durable::ReplacementTransport::Telephone))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Accept {
    /// A new command: its accepted record committed.
    New(AcceptedRef),
    /// The same command again: its current record.
    Replay(DurableRecord),
    /// The same operation ID with a different intent.
    Conflict,
    /// The writer proved there was no room for this new operation.
    Capacity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DurableError {
    /// The write definitely did not commit.
    Refused,
    /// The write may have committed; retry the same call.
    Unknown,
    /// An authorized, identical original outlived its full receipt.
    Gone,
    /// The record is final or unknown to the sink.
    NotOpen,
}

pub(crate) use super::durable_binding::Reservation;
/// Binds the one confirmed native incarnation to a synchronous finish.
/// The writer alone supplies the append closure and retains its verdict.
pub(crate) type PublicationPin = std::sync::Arc<InstalledPublication>;

pub(crate) enum Denial {
    Lost,
    Busy(rvoip_core::staged_streams::metadata_release::Refused),
}

pub(crate) struct InstalledPublication {
    apply: Box<dyn Fn(&mut dyn FnMut()) -> Option<Denial> + Send + Sync>,
    denied: std::sync::Mutex<Option<Denial>>,
    completion: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<bool>>>,
    pub(crate) deadline: tokio::time::Instant,
}

impl InstalledPublication {
    pub(crate) fn new(
        deadline: tokio::time::Instant,
        completion: tokio::sync::oneshot::Sender<bool>,
        apply: impl Fn(&mut dyn FnMut()) -> Option<Denial> + Send + Sync + 'static,
    ) -> PublicationPin {
        std::sync::Arc::new(Self {
            apply: Box::new(apply),
            deadline,
            completion: std::sync::Mutex::new(Some(completion)),
            denied: Default::default(),
        })
    }

    pub(super) fn publish(&self, commit: &mut dyn FnMut()) {
        let denied = (self.apply)(commit);
        *self.denied.lock().unwrap_or_else(|p| p.into_inner()) = denied;
    }

    pub(super) fn take_denial(&self) -> Option<Denial> {
        self.denied.lock().unwrap_or_else(|p| p.into_inner()).take()
    }

    fn take_completion(&self) -> Option<tokio::sync::oneshot::Sender<bool>> {
        self.completion
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    pub(super) fn answer(&self, committed: bool) {
        if let Some(answer) = self.take_completion() {
            let _ = answer.send(committed);
        }
    }

    /// Release the physical owner's projection guards without asserting a
    /// writer outcome. Only a proven rollback may send a negative answer.
    pub(super) fn abandon(&self) {
        drop(self.take_completion());
    }
}

pub(crate) type Finished = (DurableRecord, Option<connect_durable::SuccessorPublication>);

/// The narrow durable boundary. Every method runs on the ordered durable
/// worker's blocking thread, never inside an owner turn or on a media path.
pub(crate) trait DurableSink: Send + Sync + 'static {
    /// Sample before queuing a write. Progress only authorizes checking the
    /// original again. It never attests that a particular job committed.
    #[cfg(not(test))]
    fn progress(&self) -> Option<std::sync::Arc<connect_durable::WriteProgress>>;
    #[cfg(test)]
    fn progress(&self) -> Option<std::sync::Arc<connect_durable::WriteProgress>> {
        None
    }
    /// Called only after the corresponding live replacement view is visible.
    #[cfg(not(test))]
    fn announce_replacement(
        &self,
        original: &AcceptedRef,
        state: connect_protocol::transitions::OperationState,
    );
    #[cfg(test)]
    fn announce_replacement(
        &self,
        _: &AcceptedRef,
        _: connect_protocol::transitions::OperationState,
    ) {
    }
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
    fn finish_installed(
        &self,
        _accepted: &AcceptedRef,
        _outcome: &Finish,
        _journal: &[JournalNote],
        _pin: PublicationPin,
    ) -> Result<Finished, DurableError> {
        Err(DurableError::Refused)
    }

    /// A cold or repeated answer has no authority to activate a transport.
    fn finish_published(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<Finished, DurableError> {
        self.finish(accepted, outcome, journal)
            .map(|record| (record, None))
    }
    /// Fixture access to the raw replacement record. Service dispatch uses
    /// the shared typed operation lookup instead.
    #[cfg(test)]
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError>;
}

#[cfg(test)]
mod memory;
#[cfg(test)]
pub(crate) use memory::{MemorySink, Writes};
#[cfg(test)]
mod tests;
