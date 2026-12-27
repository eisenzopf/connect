//! A terminal result may advance only the same physical owner, command,
//! enrollment and stream revision that were reserved before dispatch.
use super::*;
use connect_protocol::native_streams::{CodecBinding, QualityObservation};
use streams::Change;

/// What one successful control moves together.
struct Next {
    revision: u64,
    capture: Option<Arc<Capture>>,
    streams: Change,
    /// Every stream the connection has after a selection.
    selected: Option<Vec<CodecBinding>>,
}
impl Next {
    fn new(revision: u64, capture: Option<Arc<Capture>>, streams: Change) -> Self {
        Self {
            revision,
            capture,
            streams,
            selected: None,
        }
    }
    fn unchanged(revision: u64) -> Self {
        Self::new(revision, None, Change::Keep)
    }
    fn selection(observed: SelectionObservation) -> Result<Self> {
        let selected = observed.stream_bindings.clone();
        let streams = Change::selection(&observed);
        Ok(Self {
            selected,
            ..Self::new(
                observed.stream_revision,
                Capture::selection(observed)?,
                streams,
            )
        })
    }
}

impl PreparedControl {
    pub(super) fn require_acceptance(&self, row: &durable::DeviceAcceptance) -> Result<()> {
        let wire = self.intent();
        let ceiling = self.audience();
        let seal = self.binding()?.seal(
            wire.command.name(),
            &wire.operation_id,
            ceiling.recipients(),
            ceiling.control_memberships(),
        )?;
        let source = &row.source;
        let actor = source.control(row.command).ok_or_else(Error::forbidden)?;
        let command = match wire.command {
            Command::End => durable::Command::ConnectionEnd,
            Command::Update => durable::Command::ConnectionUpdate,
            Command::Advertise => durable::Command::CapabilityAdvertise,
            Command::Subscribe => durable::Command::StreamSubscribe,
            Command::Unsubscribe => durable::Command::StreamUnsubscribe,
            Command::Reconcile => durable::Command::StreamReconcile,
            _ => return Err(Error::forbidden()),
        };
        if row.digest != seal
            || row.command != command
            || source.subscription() != self.subscription_key()?
            || (row.owner.tenant().get(), row.owner.get()) != self.keys()
            || row.journal != self.conversation_key()
            || Some(row.expires_at) != self.expires_at().checked_mul(1000)
            || source.session_id != wire.session_id
            || source.conversation_id != wire.conversation_id
            || source.connection_id.as_deref() != Some(wire.connection_id.as_str())
            || wire.expected_revision != source.expected_revision
            || actor.actor_participant_id != self.origin().participant_id()
            || actor.actor_epoch != self.origin().membership_epoch()
            || actor.initiator_identity != self.owner()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    fn next_revision(&self, row: &durable::OperationRecord) -> Result<Next> {
        let wire = self.intent();
        let bytes = row.outcome.as_deref().ok_or_else(Error::forbidden)?;
        match (wire.command, row.command) {
            (Command::Subscribe, durable::Command::StreamSubscribe)
            | (Command::Unsubscribe, durable::Command::StreamUnsubscribe) => {
                let observed: SelectionObservation =
                    serde_json::from_slice(bytes).map_err(|_| Error::forbidden())?;
                self.require_selection(&observed)?;
                Next::selection(observed)
            }
            (Command::Update, durable::Command::ConnectionUpdate) => {
                if wire.codec_update() {
                    let observed: connect_protocol::native_streams::CodecObservation =
                        serde_json::from_slice(bytes).map_err(|_| Error::forbidden())?;
                    observed.validate(
                        self.origin().connection_id(),
                        Some(self.origin().generation()),
                        self.stream_revision(),
                    )?;
                    let capture = Capture::new(
                        observed.stream_revision,
                        self.origin().generation(),
                        Some(observed.codec_bindings.clone()),
                    )?;
                    return Ok(Next::new(
                        observed.stream_revision,
                        Some(capture),
                        Change::Replace(observed.codec_bindings),
                    ));
                }
                if wire.quality_interval_ms().is_none() {
                    let observed: connect_protocol::native_gates::GateObservation =
                        serde_json::from_slice(bytes).map_err(|_| Error::forbidden())?;
                    self.require_gate(&observed)?;
                    return Ok(Next::new(
                        observed.stream_revision,
                        None,
                        Change::Gates(observed.gate_streams),
                    ));
                }
                let observed: QualityObservation =
                    serde_json::from_slice(bytes).map_err(|_| Error::forbidden())?;
                observed.validate()?;
                if observed.connection_id != wire.connection_id
                    || observed.connection_generation != self.origin().generation()
                    || observed.stream_revision != self.stream_revision()
                    || wire.quality_interval_ms() != Some(observed.quality_interval_ms)
                {
                    return Err(Error::forbidden());
                }
                Ok(Next::unchanged(observed.stream_revision))
            }
            _ => Err(Error::forbidden()),
        }
    }
}

impl ControlSlot {
    /// No SQL or asynchronous work is allowed between publishing the
    /// revision and making a successful operation observation visible.
    pub fn publish(
        &mut self,
        control: &PreparedControl,
        proof: &mut durable::ControlPublication,
        row: &durable::OperationRecord,
    ) -> Result<()> {
        let signal = self.dispatched.as_ref().ok_or_else(Error::forbidden)?;
        if !self.original(control) || self.resolved {
            return Err(Error::forbidden());
        }
        let (next, catalog, hint) = match control.intent().command {
            Command::Advertise => (
                Next::unchanged(self.revision),
                Some(control.catalog_result(row)?),
                None,
            ),
            Command::Reconcile => {
                let (observed, hint) = control.reconciliation_result(row)?;
                (Next::selection(observed)?, None, hint)
            }
            _ => (control.next_revision(row)?, None, None),
        };
        let Next {
            revision,
            capture,
            streams,
            selected,
        } = next;
        let selector = matches!(
            control.intent().command,
            Command::Subscribe | Command::Unsubscribe
        )
        .then(|| control.committed_record(row).map(Arc::<str>::from))
        .transpose()?;
        let mut current = self.active.control.lock().map_err(|_| Error::storage())?;
        if current
            .held
            .as_ref()
            .is_none_or(|held| !held.ptr_eq(&self.audience))
        {
            return Err(Error::forbidden());
        }
        if control.intent().command == Command::Reconcile
            && current.selector.as_deref() != control.subscription_record_id()
        {
            return Err(Error::forbidden());
        }
        proof.consume(signal, row).map_err(|_| Error::forbidden())?;
        self.active
            .stream_revision
            .compare_exchange(self.revision, revision, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::forbidden())?;
        self.active.streams()?.control(
            self.revision,
            revision,
            control.origin().generation(),
            streams,
        );
        // A physical change can commit without a descriptor. If that cost
        // this connection its prior readiness, a later complete capture may
        // now satisfy the last missing member without new packet evidence.
        let recovered = if let Some(next) = capture {
            let complete = next.capabilities.is_some();
            let prior = current.capture.replace(next);
            complete
                && prior.is_some_and(|old| {
                    old.capabilities.is_none()
                        && self
                            .active
                            .first_flow
                            .get()
                            .is_some_and(|flow| flow.stream_revision < old.revision)
                })
        } else {
            false
        };
        current.answered.record(selected.as_deref());
        if selector.is_some()
            || revision != self.revision
            || control.intent().command == Command::Reconcile
        {
            current.hint = hint;
        }
        if let Some(selector) = selector {
            current.selector = Some(selector);
        }
        if let Some(item) = catalog {
            self.active.catalog.store(Some(item));
        }
        self.resolved = true;
        drop(current);
        if revision != self.revision {
            self.active.revision_changed.notify(usize::MAX);
        }
        if recovered {
            let origin = control.origin();
            if let Some(owner) = origin.owner.upgrade() {
                owner.store_changed(
                    &[crate::StoreChange::SessionInput(origin.session_id().into())],
                    false,
                    &[],
                );
            }
        }
        Ok(())
    }
}
