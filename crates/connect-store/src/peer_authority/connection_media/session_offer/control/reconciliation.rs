//! Reserve an internal materialization only from a current, committed
//! explicit subscription. Peer command parsing never constructs this turn.
use super::*;
use connect_protocol::native_streams::{ReconciliationHint, SelectionObservation};

impl Store {
    pub fn prepare_session_reconciliation(
        &self,
        origin: &Arc<NativeMediaOrigin>,
        source: &NativeReconciliationRead,
        operation: &str,
        plan: serde_json::Value,
    ) -> Result<(PreparedControl, ControlSlot)> {
        source.require(self)?;
        let selector = source.selector.as_ref().ok_or_else(Error::forbidden)?;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let owner = current_owner(self, origin)?;
        if !owner
            .session_offers
            .lookup(origin.session_id(), origin.connection_id())?
            .is_some_and(|installed| Arc::ptr_eq(origin, &installed))
            || source.parent != active.record
            || source.credential != active.actor.credential_id
            || source.device != origin.binding.device.id
            || source.key != origin.binding.key_id
        {
            return Err(Error::forbidden());
        }
        let wire = Intent {
            operation_id: operation.into(),
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            expected_revision: Some(source.stream_revision()),
            by_participant: None,
            command: Command::Reconcile,
            payload: serde_json::json!({
                "subscription_record_id": source.subscription_record_id(),
                "plan": plan,
            }),
        };
        wire.validate()?;
        let digest = digest(&wire)?;
        let audience = active.control_audience()?;
        let prepared = PreparedControl {
            owner: active.actor.identity_id.clone(),
            tenant: source.credential_metadata().tenant_id.clone(),
            conversation: active.view.session.conversation_k,
            keys: audience.keys,
            stream_revision: source.stream_revision(),
            until: source.expires_at.min(crate::now() + 30),
            origin: origin.clone(),
            audience: audience.control(
                &owner,
                operation,
                digest,
                RuntimeConnectionCommand::Reconcile(digest),
                origin,
                &selector.membership,
            ),
            wire,
        };
        let slot = prepared.reserve_current(Some(selector))?;
        prepared.check_reconciliation(self, source)?;
        Ok((prepared, slot))
    }
}

impl PreparedControl {
    /// Reconciliation is a child of the last explicit selection. A
    /// successful automatic child never becomes the next parent.
    pub(in crate::peer_authority::connection_media::session_offer) fn reconciliation_result(
        &self,
        row: &OperationRecord,
    ) -> Result<(SelectionObservation, Option<Arc<ReconciliationHint>>)> {
        if row.command != connect_durable::Command::StreamReconcile {
            return Err(Error::forbidden());
        }
        let observed: SelectionObservation =
            serde_json::from_slice(row.outcome.as_deref().ok_or_else(Error::forbidden)?)
                .map_err(|_| Error::forbidden())?;
        self.require_selection(&observed)?;
        if self.wire.payload["plan"]["resources_changed"] != observed.resources_changed {
            return Err(Error::forbidden());
        }
        if observed.resources_changed {
            return Ok((observed, None));
        }
        let hint = ReconciliationHint {
            operation_id: self.wire.operation_id.clone(),
            record_id: self.committed_record(row)?,
            command_type: Command::Reconcile,
            expected_revision: observed.expected_revision,
            state: connect_protocol::transitions::OperationState::Completed,
            revision: row.revision,
            subscription_record_id: self
                .subscription_record_id()
                .ok_or_else(Error::forbidden)?
                .into(),
            stream_revision: observed.stream_revision,
            journal_hint: true,
            resources_changed: false,
        };
        hint.validate()?;
        Ok((observed, Some(Arc::new(hint))))
    }

    /// Validate an outstanding server turn against its original source.
    /// Reading an old receipt or swapping a same-revision selector cannot
    /// supply an adapter dispatch right.
    pub fn check_reconciliation(
        &self,
        store: &Store,
        source: &NativeReconciliationRead,
    ) -> Result<()> {
        source.require(store)?;
        let active = self.origin.session_active().ok_or_else(Error::forbidden)?;
        let selector = source.selector.as_ref().ok_or_else(Error::forbidden)?;
        let state = active.control.lock().map_err(|_| Error::storage())?;
        if self.wire.command != Command::Reconcile
            || !selector.matches(active, state.selector.as_ref())
            || source.subscription_record_id()
                != self.subscription_record_id().ok_or_else(Error::forbidden)?
            || state
                .held
                .as_ref()
                .is_none_or(|held| !held.ptr_eq(&Arc::downgrade(&self.audience)))
            || source.stream_revision() != self.stream_revision
            || active.revision()? != self.stream_revision
            || crate::now() >= self.until
            || !active.current()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub fn subscription_record_id(&self) -> Option<&str> {
        if self.wire.command != Command::Reconcile {
            return None;
        }
        self.wire.payload["subscription_record_id"].as_str()
    }

    /// Recover the typed key only from the same writer that published
    /// this Session's original. Caller-supplied keys never enter this path.
    pub fn subscription_key(&self) -> Result<Option<connect_durable::OpKey>> {
        if self.wire.command != Command::Reconcile {
            return Ok(None);
        }
        let record = self.subscription_record_id().ok_or_else(Error::forbidden)?;
        let writer = self
            .origin()
            .owner
            .upgrade()
            .and_then(|owner| owner.session_writer.get()?.durable.upgrade())
            .ok_or_else(Error::forbidden)?;
        let key = writer
            .ids()
            .decode::<connect_durable::OpKey>(record)
            .map_err(|_| Error::forbidden())?;
        if writer.ids().encode(key) != record {
            return Err(Error::forbidden());
        }
        Ok(Some(key))
    }

    pub fn binding(&self) -> Result<crate::ControlBinding> {
        let mut binding =
            crate::ControlBinding::new(self.reference()?, self.audience.request_digest())?;
        if self.wire.command == Command::Reconcile {
            binding.bind_reconciliation(&self.wire)?;
        }
        Ok(binding)
    }
}
