//! Private physical work. Only the committed attempt can certify an observation.
//! Decoder frames and readiness signals stay with the live Session.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Step {
    Prepare,
    Allocate,
    Start,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Setup {
    pub step: Step,
    pub target: String,
    pub generation: u64,
    pub endpoint: String,
    pub device: String,
    pub binding: Option<u64>,
    /// Commitment to the exact request. Never store an envelope or media.
    pub request: [u8; 32],
}

/// Private capability returned to one job. It carries no live authority.
pub struct Ticket {
    pub(crate) issuance: Arc<AtomicBool>,
    writer: u64,
    op: OpKey,
    accepted_revision: u64,
    seq: i64,
}

#[derive(Clone)]
pub(super) enum SetupState {
    Pending(Box<Setup>, i64),
    Confirmed(Box<Setup>),
    // Consumes the Start attempt without ever authorizing the device cut.
    CancelledStart,
    // The dial and the cut are independent external effects. A single
    // terminal batch contains both answers when the cut was issued.
    Dial(EffectKey),
    DialAnswer(EffectState, i64),
    // A proved topology change with an unresolved SIP operation.
    WithdrawnCut,
}

impl Original {
    pub(super) fn pending(&self) -> Option<i64> {
        match &self.setup {
            Some(SetupState::Pending(_, seq)) => Some(*seq),
            _ => None,
        }
    }

    pub(super) fn cancelled_start(&self) -> bool {
        matches!(self.setup, Some(SetupState::CancelledStart))
    }

    pub(super) fn check_setup(&self, setup: &Setup) -> Result<()> {
        check::id(&setup.device, "target device")?;
        check::id(&setup.endpoint, "target endpoint")?;
        check::id(&setup.target, "target connection")?;
        let scope = self
            .row
            .source
            .as_ref()
            .and_then(|s| s.replacement())
            .ok_or(Error::Storage)?;
        if !matches!(
            scope.transport,
            Some(ReplacementTransport::Native | ReplacementTransport::Webrtc)
        ) || self.row.state != OperationState::Accepted
            || self.active.is_some()
            || self.pending().is_some()
            || setup.generation == 0
            || setup.target == scope.source_connection_id
            || setup.target == scope.retained_connection_id
            || scope
                .candidate_connection_id
                .as_ref()
                .is_some_and(|id| id != &setup.target)
            || (setup.step == Step::Prepare) != setup.binding.is_none()
            || setup.request == [0; 32]
        {
            return Err(Error::Conflict("invalid setup scope"));
        }
        match &self.setup {
            None if setup.step == Step::Prepare => Ok(()),
            Some(SetupState::Confirmed(old))
                if matches!(
                    (old.step, setup.step),
                    (Step::Prepare, Step::Allocate) | (Step::Allocate, Step::Start)
                ) && old.target == setup.target
                    && old.generation == setup.generation
                    && old.device == setup.device
                    && old.endpoint == setup.endpoint
                    && (old.binding.is_none() || old.binding == setup.binding) =>
            {
                Ok(())
            }
            _ => Err(Error::Conflict("out-of-order replacement setup")),
        }
    }
}

impl Tx<'_> {
    /// A restart retry keeps its public record ID. Require the revision
    /// captured by the preparing owner before this job entered the queue.
    pub fn begin_setup(
        &mut self,
        record_id: &str,
        accepted_revision: u64,
        setup: Setup,
    ) -> Result<Ticket> {
        let op = self
            .live
            .moves
            .ids
            .as_ref()
            .ok_or(Error::Storage)?
            .decode::<OpKey>(record_id)?;
        let current = self.live.moves.by_key.get(&op).ok_or(Error::NotFound)?;
        if current.row.accepted_revision != accepted_revision {
            return Err(Error::Conflict("superseded setup admission"));
        }
        if current.row.owner_epoch != self.epoch as u64
            || self.movement.completed.contains_key(&op)
            || !self.movement.facts.is_empty()
        {
            return Err(Error::Conflict("setup requires a committed live original"));
        }
        current.check_setup(&setup)?;
        let now = now_ms();
        if current.row.expires_at.is_some_and(|time| time <= now) {
            return Err(Error::Forbidden("expired setup"));
        }
        let fact = current.fact(
            now,
            current.row.revision,
            Phase::Attempt {
                original_seq: current.seq,
            },
        )?;
        self.stage_move(fact, Change::Setup(Box::new(setup)))?;
        let seq = self
            .live
            .moves
            .by_key
            .get(&op)
            .and_then(|original| original.pending())
            .ok_or(Error::Storage)?;
        Ok(Ticket {
            writer: self.keys.writer,
            op,
            accepted_revision,
            seq,
            issuance: self.issue(),
        })
    }

    /// Record the observation before exposing the milestone to the next caller.
    pub fn confirm_setup(&mut self, ticket: Ticket) -> Result<()> {
        self.settle_setup(ticket, Change::Prepared)
    }

    /// Record that this preparation ended before it asked the media core for
    /// anything. Its end is then known, and the operation can end as failed.
    /// Never use it once that question was put, whatever the answer.
    pub fn record_unstarted_setup(&mut self, ticket: Ticket) -> Result<()> {
        self.settle_setup(ticket, Change::Unstarted)
    }

    /// Record only the exact Core preparation's successful pre-cut cancel.
    /// A lost route, timeout or failed cancel cannot substitute for this
    /// observation. The caller must still finish the public operation.
    pub fn record_cancelled_start(
        &mut self,
        ticket: Ticket,
        record_id: &str,
        accepted_revision: u64,
    ) -> Result<()> {
        let ids = self.live.moves.ids.as_ref().ok_or(Error::Storage)?;
        if ticket.accepted_revision != accepted_revision
            || ids.decode::<OpKey>(record_id)? != ticket.op
        {
            return Err(Error::Conflict("mismatched Start cancellation"));
        }
        self.settle_setup(ticket, Change::CancelledStart)
    }

    fn settle_setup(&mut self, ticket: Ticket, change: Change) -> Result<()> {
        let current = self
            .live
            .moves
            .by_key
            .get(&ticket.op)
            .ok_or(Error::NotFound)?;
        if !ticket.issuance.load(Ordering::Acquire)
            || ticket.writer != self.keys.writer
            || current.row.owner_epoch != self.epoch as u64
            || current.row.accepted_revision != ticket.accepted_revision
            || current.pending() != Some(ticket.seq)
            || current.row.state != OperationState::Accepted
            || self.movement.completed.contains_key(&ticket.op)
        {
            return Err(Error::Conflict("stale setup ticket"));
        }
        let fact = current.fact(
            now_ms(),
            current.row.revision,
            Phase::Settlement {
                original_seq: current.seq,
                attempt_seq: ticket.seq,
                terminal: false,
            },
        )?;
        self.stage_move(fact, change)
    }
}

impl Reads<'_> {
    pub fn movement_setup_pending(&self, op: OpKey) -> bool {
        self.moves
            .and_then(|l| l.by_key.get(&op))
            .and_then(|original| original.pending())
            .is_some()
    }
}
