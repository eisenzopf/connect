//! Reserve an internal materialization only from a current, committed
//! explicit subscription. Peer command parsing never constructs this turn.
use super::*;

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
            ),
            wire,
        };
        let slot = prepared.reserve_current(Some(selector))?;
        prepared.check_reconciliation(self, source)?;
        Ok((prepared, slot))
    }
}

impl PreparedControl {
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

    pub fn binding(&self) -> Result<crate::ControlBinding> {
        let mut binding =
            crate::ControlBinding::new(self.reference()?, self.audience.request_digest())?;
        if self.wire.command == Command::Reconcile {
            binding.bind_reconciliation(&self.wire)?;
        }
        Ok(binding)
    }
}
