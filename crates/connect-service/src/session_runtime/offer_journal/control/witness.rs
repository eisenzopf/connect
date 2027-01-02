//! One result belongs to the physical attempt whose slot admitted the
//! adapter call. A frozen parent remains usable to record an observation
//! after withdrawal. It grants no authority to publish or dispatch.
use super::*;
use crate::session_runtime::offer_journal::attempt::Attempt;
use connect_protocol::{
    native_capabilities::Advertisement,
    native_gates::GateObservation,
    native_streams::{CodecObservation, QualityObservation},
};
use connect_session_runtime::connection::ControlEffect;
use std::sync::Weak;

/// The ordinary typed observations serialize to their existing wire shape.
/// No untyped payload or record from storage is an applied observation.
#[derive(serde::Serialize)]
#[serde(untagged)]
pub(in crate::session_runtime::offer_journal) enum Applied<'a> {
    End { connection_id: &'a str, ended: bool },
    Catalog(&'a Advertisement),
    Selection(&'a SelectionObservation),
    Gates(&'a GateObservation),
    Codecs(&'a CodecObservation),
    Quality(&'a QualityObservation),
}

impl Applied<'_> {
    fn effect(
        &self,
        command: Command,
        origin: &connect_store::ControlOrigin,
        expected: Option<u64>,
    ) -> Result<ControlEffect> {
        use ControlEffect::*;
        let connection = &origin.connection_id;
        let generation = origin.generation;
        match self {
            Self::End {
                connection_id,
                ended: true,
            } if command == Command::ConnectionEnd && *connection_id == connection => {
                Ok(FenceAndJoin)
            }
            Self::Catalog(a)
                if command == Command::CapabilityAdvertise
                    && a.connection_id == *connection
                    && a.connection_generation == generation
                    && Some(a.stream_revision) == expected
                    && a.by_participant == origin.participant_id =>
            {
                Ok(RecordCapabilityCatalog)
            }
            Self::Selection(s)
                if matches!(
                    (command, s.command_type),
                    (Command::StreamSubscribe, Wire::Subscribe)
                        | (Command::StreamUnsubscribe, Wire::Unsubscribe)
                        | (Command::StreamReconcile, Wire::Reconcile)
                ) && s.connection_id == *connection
                    && s.connection_generation == generation
                    && Some(s.expected_revision) == expected =>
            {
                Ok(ReplaceProgram)
            }
            Self::Gates(g)
                if command == Command::ConnectionUpdate
                    && g.connection_id == *connection
                    && g.connection_generation == generation
                    && expected.and_then(|r| r.checked_add(1)) == Some(g.stream_revision) =>
            {
                Ok(ReplaceProgram)
            }
            Self::Codecs(c) if command == Command::ConnectionUpdate => {
                c.validate(
                    connection,
                    Some(generation),
                    expected.ok_or_else(Error::forbidden)?,
                )?;
                Ok(PrepareParameters)
            }
            Self::Quality(q)
                if command == Command::ConnectionUpdate
                    && q.connection_id == *connection
                    && q.connection_generation == generation
                    && Some(q.stream_revision) == expected =>
            {
                q.validate()?;
                Ok(PublishQuality)
            }
            _ => Err(Error::forbidden()),
        }
    }
}

#[derive(Clone)]
pub(in crate::session_runtime::offer_journal) struct Witness {
    attempt: Weak<Attempt>,
    binding: Arc<connect_store::ControlBinding>,
    effect: ControlEffect,
    bytes: Arc<[u8]>,
}

impl PartialEq for Witness {
    fn eq(&self, other: &Self) -> bool {
        self.attempt.ptr_eq(&other.attempt)
            && Arc::ptr_eq(&self.binding, &other.binding)
            && self.effect == other.effect
            && self.bytes == other.bytes
    }
}
impl Eq for Witness {}

impl Witness {
    pub(in crate::session_runtime::offer_journal) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl Open {
    /// The command-specific caller has already validated the adapter result.
    /// Keep its custody with the bytes, including across a failed append.
    pub(in crate::session_runtime::offer_journal) fn control_witness(
        &self,
        origin: &connect_store::ControlOrigin,
        operation: &str,
        expected_revision: Option<u64>,
        outcome: Applied<'_>,
    ) -> Result<Witness> {
        let request = &self.request;
        let binding = request.parent.as_ref().ok_or_else(Error::forbidden)?;
        if !self.attempt.activating()
            || !self.issued_control()
            || request.operation != operation
            || request.source.connection_id.as_deref() != Some(origin.connection_id.as_str())
            || request.source.expected_revision != expected_revision
            || &binding.origin != origin
        {
            return Err(Error::forbidden());
        }
        if let Applied::Codecs(observed) = &outcome {
            if !self
                .attempt
                .codec
                .get()
                .is_some_and(|selection| selection.matches(observed))
            {
                return Err(Error::forbidden());
            }
        }
        Ok(Witness {
            attempt: Arc::downgrade(&self.attempt),
            binding: binding.clone(),
            effect: outcome.effect(
                request.command().map_err(|_| Error::forbidden())?,
                origin,
                expected_revision,
            )?,
            bytes: serde_json::to_vec(&outcome)
                .map_err(|_| Error::storage())?
                .into(),
        })
    }

    pub(in crate::session_runtime::offer_journal) fn select_answer(
        &self,
        answer: &Answer,
    ) -> durable::Result<()> {
        let attempt = &self.attempt;
        let conflict = durable::Error::Conflict("offer terminal already selected");
        if let Some(selected) = attempt.answer.get() {
            return (selected == answer).then_some(()).ok_or(conflict);
        }
        let invalid = durable::Error::Forbidden("unverified control disposition");
        if let Some(turn) = attempt.turn.get() {
            let issued = self.issued_control();
            match answer {
                Answer::Control(witness) => {
                    let original = witness.attempt.ptr_eq(&Arc::downgrade(attempt));
                    let binding = self
                        .request
                        .parent
                        .as_ref()
                        .is_some_and(|p| Arc::ptr_eq(p, &witness.binding));
                    turn.applied(issued && original, witness.effect == turn.effect(), binding)
                }
                Answer::CodecRefused(proof) => turn.refused(
                    issued && proof.belongs_to(attempt),
                    turn.effect() == ControlEffect::PrepareParameters,
                ),
                Answer::GatesRefused(proof) => turn.refused(
                    issued && proof.belongs_to(attempt),
                    turn.effect() == ControlEffect::ReplaceProgram,
                ),
                // A generic codec refusal is insufficient after dispatch.
                // Other paths have a synchronous setter or a
                // reconciliation report of NoEffect. A generic failure
                // or a late cancellation never proves a rollback.
                Answer::Failed(_) | Answer::Cancelled => {
                    use durable::FailureCode as Code;
                    use ControlEffect::*;
                    let explicit = match answer {
                        Answer::Failed(Code::Conflict) => {
                            matches!(turn.effect(), PublishQuality | RecordCapabilityCatalog)
                        }
                        Answer::Failed(Code::Refused) => {
                            matches!(turn.effect(), PublishQuality | RecordCapabilityCatalog)
                                || self.request.command().ok() == Some(Command::StreamReconcile)
                        }
                        _ => false,
                    };
                    turn.refused(issued, explicit || attempt.stopped_before_activation())
                }
                Answer::Unknown => turn.unresolved(issued, self.attempt.acknowledged()),
                Answer::Ready(_) => return Err(invalid),
            }
            .map_err(|_| invalid)?;
        } else if self.request.ready.is_none()
            && (self.issued_control() || !matches!(answer, Answer::Failed(_) | Answer::Cancelled))
        {
            // Only an unclaimed control may be refused without a turn.
            return Err(invalid);
        } else if matches!(
            answer,
            Answer::Control(_) | Answer::CodecRefused(_) | Answer::GatesRefused(_)
        ) {
            return Err(invalid);
        }
        (attempt.answer.get_or_init(|| answer.clone()) == answer)
            .then_some(())
            .ok_or(conflict)
    }
}
