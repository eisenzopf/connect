//! A cancellation fences new IO immediately after its own decision commits.
//! An already submitted frame still needs its actual local observation.
use super::*;
use connect_protocol::transitions::OperationAction;

#[cfg(test)]
thread_local! {
    static BEFORE_CANCEL_COMMIT: std::cell::Cell<Option<Box<dyn Fn() + Send>>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
impl Store {
    pub(crate) fn before_signal_cancel_commit_for_test(hook: impl Fn() + Send + 'static) {
        BEFORE_CANCEL_COMMIT.set(Some(Box::new(hook)));
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    pub(super) original: i64,
    pub(super) operation: String,
    pub(super) record: String,
    pub(super) at: i64,
}

pub(super) type Decisions = HashMap<Key, (Arc<Receipt>, Decision, [u8; 32])>;

impl Decision {
    pub(super) fn record(&self, s: &Source) -> OperationRecord {
        OperationRecord {
            operation_id: self.operation.clone(),
            record_id: self.record.clone(),
            command_type: "operation.cancel".into(),
            conversation_id: Some(s.conversation.clone()),
            session_id: Some(s.session.clone()),
            connection_id: None,
            expected_revision: None,
            subscription_record_id: None,
            state: OperationState::Completed,
            revision: 1,
            expires_at: None,
            created_at: self.at,
            updated_at: self.at,
            cancel_requested: false,
            result: Some(
                json!({"target_operation_id":s.operation,"state_at_decision":"preparing",
                "disposition":"cancellation_requested","evidence_id":null}),
            ),
            problem: None,
            effects: vec![],
            causal_event_ids: vec![],
            custody: None,
            events_omitted: 0,
        }
    }
}

impl Receipt {
    pub(crate) fn permits_io(&self) -> bool {
        !self.cancelled.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(super) fn cancel(
        self: &Arc<Self>,
        store: &Store,
        action: &OperationAction,
        membership: crate::runtime_membership::Generation,
        expires: i64,
    ) -> Result<OperationRecord> {
        let OperationAction::Cancel {
            operation_id,
            target_operation_id,
            reason,
        } = action
        else {
            return Err(conflict());
        };
        if operation_id == target_operation_id
            || target_operation_id != &self.source.operation
            || reason
                .as_ref()
                .is_some_and(|r| r.len() > 512 || r.chars().any(char::is_control))
        {
            return Err(Error::forbidden());
        }
        connect_protocol::transitions::id(operation_id)?;
        let writer = witness::writer(store)?;
        let digest = writer.ids().signal_witness(
            &serde_jcs::to_vec(&(
                "signal-cancel-v1",
                &self.source.tenant,
                &self.source.owner,
                self.original,
                action,
            ))
            .map_err(|_| Error::storage())?,
        );
        let index = store.signals()?;
        let key = (self.source.owner.clone(), operation_id.clone());
        let mut state = self.lock()?;
        if let Some((original, d, hash)) = index
            .decisions
            .lock()
            .map_err(|_| Error::storage())?
            .get(&key)
        {
            if !Arc::ptr_eq(self, original) || digest != *hash {
                return Err(conflict());
            }
            return Ok(d.record(&self.source));
        }
        if !self.permits_io() || state.done {
            return Err(conflict());
        }
        let _reservation = index.reserve(store, &key)?;
        let owner = store.require_runtime_owner()?;
        let d = Decision {
            original: self.original,
            operation: operation_id.clone(),
            record: format!("opr_{}", uuid::Uuid::new_v4()),
            at: crate::now(),
        };
        let phase = Phase::Immediate {
            mutation_id: d.operation.clone(),
            digest,
        };
        // The receipt lock and the ordered writer may both have blocked
        // since admission. SQL authority alone cannot pin the Session roster.
        #[cfg(test)]
        let before = BEFORE_CANCEL_COMMIT.take();
        self.address.append(
            store,
            phase,
            d.at,
            state.revision + 1,
            &evidence::Change::Cancel(&d),
            move || {
                #[cfg(test)]
                if let Some(hook) = &before {
                    hook();
                }
                owner.current() && membership.current() && crate::now() < expires
            },
        )?;
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Release);
        state.revision += 1;
        state.updated = d.at;
        let mut decisions = index.decisions.lock().map_err(|_| Error::storage())?;
        index
            .operations
            .write()
            .map_err(|_| Error::storage())?
            .insert(d.operation.clone());
        decisions.insert(key, (self.clone(), d.clone(), digest));
        drop(decisions);
        drop(state);
        drop(_reservation);
        store.announce_runtime_operation(
            &self.source.owner,
            &d.operation,
            &d.record,
            OperationState::Completed.as_str(),
            1,
            false,
        );
        Ok(d.record(&self.source))
    }
}
