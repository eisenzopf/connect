//! Publish the exact durable completion behind the active status lock.
use super::super::durable;
use super::{Arc, Error, Observation, OperationState, Registered, Result, Status};

impl Registered {
    pub(crate) fn publish(&self, committed: durable::OperationRecord) -> Result<()> {
        self.publish_inner(committed, None, None)
    }

    pub(crate) fn publish_control(
        &self,
        committed: durable::OperationRecord,
        plan: &connect_store::PreparedControl,
        slot: &mut connect_store::ControlSlot,
    ) -> Result<()> {
        self.publish_inner(committed, Some((plan, slot)), None)
    }

    /// Install future negotiation metadata under the same visibility
    /// boundary as the selected result. Never run the callback on a stale
    /// or rolled-back publication, or on a different command.
    pub(crate) fn publish_catalog(
        &self,
        committed: durable::OperationRecord,
        plan: &connect_store::PreparedControl,
        slot: &mut connect_store::ControlSlot,
        install: impl FnOnce(),
    ) -> Result<()> {
        self.publish_inner(committed, Some((plan, slot)), Some(Box::new(install)))
    }

    fn publish_inner(
        &self,
        committed: durable::OperationRecord,
        control: Option<(
            &connect_store::PreparedControl,
            &mut connect_store::ControlSlot,
        )>,
        catalog: Option<Box<dyn FnOnce() + '_>>,
    ) -> Result<()> {
        let expected = self
            .inner
            .open
            .committed
            .get()
            .ok_or_else(Error::forbidden)?;
        let needs_catalog = expected.command == durable::Command::CapabilityAdvertise
            && expected.state == durable::OperationState::Succeeded;
        if expected != &committed || catalog.is_some() != needs_catalog {
            return Err(Error::forbidden());
        }
        let writer = self
            .inner
            .open
            .writer
            .upgrade()
            .ok_or_else(Error::storage)?;
        let observation = Observation::projected(
            &self.key,
            self.inner.scope.record.clone(),
            committed,
            self.inner.scope.observed_generation,
            Some(writer.ids()),
        )?;
        let Status::Stored(done) = observation.status else {
            return Err(Error::storage());
        };
        if (!done.state.terminal() && done.state != OperationState::Unknown)
            || observation.scope.accepted_revision != self.inner.scope.accepted_revision
        {
            return Err(Error::forbidden());
        }
        let mut current = self.inner.state.lock().map_err(|_| Error::storage())?;
        if current.subscription_record_id != done.subscription_record_id
            || current.state.terminal()
            || current.state == OperationState::Unknown
            || (done.state == OperationState::Completed
                && ((current.cancel_requested
                    && self.inner.scope.command == connect_store::RuntimeConnectionCommand::Offer)
                    || current.state != OperationState::Committing))
        {
            return Err(Error::forbidden());
        }
        if done.state == OperationState::Completed
            && matches!(
                expected.command,
                durable::Command::ConnectionUpdate
                    | durable::Command::CapabilityAdvertise
                    | durable::Command::StreamSubscribe
                    | durable::Command::StreamUnsubscribe
                    | durable::Command::StreamReconcile
            )
        {
            let (plan, slot) = control.ok_or_else(Error::forbidden)?;
            if self
                .inner
                .scope
                .audience
                .as_ref()
                .is_none_or(|a| !Arc::ptr_eq(a, plan.audience()))
            {
                return Err(Error::forbidden());
            }
            // Keep operations.get and late cancel behind the revision CAS.
            // An absent proof or wrong physical leaves the original pending.
            let mut proof = self
                .inner
                .open
                .attempt
                .control
                .lock()
                .map_err(|_| Error::storage())?;
            slot.publish(plan, proof.as_mut().ok_or_else(Error::forbidden)?, expected)?;
            proof.take();
            drop(proof);
            if let Some(install) = catalog {
                install();
            }
        }
        *current = *done;
        let (state, revision) = (current.state, current.revision);
        drop(current);
        // A committed device result can still be behind physical publication.
        // Notify only once operation.get can return the exact observed state.
        // The guard above admits terminal states or Unknown. Both need
        // a wake, even though only a terminal result can release work.
        self.inner.open.journal.announce(
            &self.key.owner,
            &self.key.operation,
            &self.inner.scope.record,
            state,
            revision,
        );
        Ok(())
    }
}
