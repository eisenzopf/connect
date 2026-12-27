//! Immutable application operation references. The original is indexed by
//! principal and logical ID as well as its public record ID. A lookup always
//! goes back through the owning domain's current authorization checks.
pub(crate) mod history;
use super::{receipts::Saved as Receipt, *};
use crate::transitions::rows::Saved;
use connect_protocol::transitions::{OperationRecord, OperationState};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, RwLock},
};

#[derive(Default)]
struct State {
    enrollments: HashMap<String, crate::enrollment::journal::Proof>,
    names: HashMap<(String, String), String>,
    records: HashMap<String, Arc<Original>>,
    // Snapshot discovery only. Materialization and authorization stay with
    // the original domain, even for reads against the same membership epoch.
    snapshots: HashMap<(String, String), BTreeSet<(i64, String)>>,
    roles: HashMap<String, connect_protocol::provisioning::ProvisioningOutcome>,
}
#[derive(Default)]
pub(crate) struct Originals {
    pub(crate) identities: Arc<crate::identity::directory::Directory>,
    pub(crate) routing: crate::participant_routes::bindings::Directory,
    pub(crate) enrollment_rows: crate::enrollment::installed::Registry,
    pub(crate) credentials: crate::identity::grants::Credentials,
    pub(crate) resources: crate::provisioning::resources::Directory,
    state: RwLock<State>,
    pub(crate) signing: crate::peer_credentials::bindings::Bindings,
}

pub(crate) trait ControlReceipt: Send + Sync {
    fn materialize(&self) -> Result<Receipt>;
    /// Only the operation owner's addressed copy may appear on their record.
    fn causal_event(&self) -> Result<Option<String>> {
        Ok(None)
    }
}
impl ControlReceipt for Receipt {
    fn materialize(&self) -> Result<Receipt> {
        Ok(self.clone())
    }
}
pub(crate) struct Original {
    pub tenant: String,
    pub owner: String,
    pub id: String,
    pub command: String,
    pub digest: String,
    pub conversation: Option<String>,
    pub at: i64,
    pub receipt: Option<Arc<dyn ControlReceipt>>,
    pub result: Option<serde_json::Value>,
}
impl Original {
    pub(crate) fn record(&self) -> Result<String> {
        let name =
            serde_json::to_vec(&("application-record/v1", &self.tenant, &self.owner, &self.id))
                .map_err(|_| Error::storage())?;
        Ok(format!(
            "opr_{}",
            uuid::Uuid::from_bytes(
                Sha256::digest(name)[..16]
                    .try_into()
                    .map_err(|_| Error::storage())?
            )
        ))
    }
    fn view(&self, id: &str) -> Result<Saved> {
        let receipt = self
            .receipt
            .as_ref()
            .map(|value| value.materialize())
            .transpose()?;
        let (session_id, connection_id, expected_revision) = match receipt.as_ref() {
            Some(receipt) => match &receipt.operation {
                Operation::ConnectionPrepare { request } => (
                    Some(request.intent.session_id.clone()),
                    receipt
                        .result
                        .is_ok()
                        .then(|| request.intent.connection_id.clone()),
                    request.intent.expected_revision,
                ),
                _ => (None, None, None),
            },
            None => (None, None, None),
        };
        let problem = receipt
            .and_then(|receipt| receipt.result.err())
            .map(|error| serde_json::to_value(error).map_err(|_| Error::storage()))
            .transpose()?;
        let state = if problem.is_some() {
            OperationState::Failed
        } else {
            OperationState::Completed
        };
        Ok(Saved {
            record: OperationRecord {
                operation_id: self.id.clone(),
                record_id: id.into(),
                command_type: self.command.clone(),
                conversation_id: self.conversation.clone(),
                session_id,
                connection_id,
                expected_revision,
                subscription_record_id: None,
                state,
                revision: 1,
                expires_at: None,
                created_at: self.at,
                updated_at: self.at,
                cancel_requested: false,
                result: self.result.clone(),
                problem,
                effects: vec![],
                causal_event_ids: match &self.receipt {
                    Some(source) => source.causal_event()?.into_iter().collect(),
                    None => vec![],
                },
                custody: None,
                events_omitted: 0,
            },
            tenant: self.tenant.clone(),
            owner: self.owner.clone(),
            digest: self.digest.clone(),
            intent: None,
            ledger: false,
            control: self.receipt.is_some(),
            initial_telephone: false,
            native: false,
            native_stream: false,
            received_dtmf: false,
            native_consultation: false,
            native_provider: false,
            native_return: false,
            native_handoff: false,
            unsupported_handoff_model: false,
            native_replacement: false,
            telephone_commit_attempt: false,
            native_decision: false,
            tombstoned: false,
            generation: 0,
            worker: None,
            lease_until: None,
            runtime: None,
            cleanup: false,
        })
    }
}
impl Originals {
    pub(crate) fn with_identities(identities: Arc<crate::identity::directory::Directory>) -> Self {
        Self {
            identities,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn count_for_test(&self) -> u64 {
        self.state.read().unwrap().names.len() as u64
    }
    pub(crate) fn enrollment(
        &self,
        tenant: &str,
        owner: &str,
        id: &str,
    ) -> Result<Option<(String, crate::enrollment::journal::Proof)>> {
        let s = self.state.read().map_err(|_| Error::storage())?;
        let Some(name) = s.names.get(&(owner.into(), id.into())) else {
            return Ok(None);
        };
        let p = s
            .enrollments
            .get(name)
            .ok_or_else(|| Error::new("conflict", "Unrelated logical operation"))?;
        if p.tenant != tenant {
            return Err(Error::forbidden());
        }
        Ok(Some((name.clone(), p.clone())))
    }
    pub(crate) fn install_enrollments(
        &self,
        proofs: Vec<crate::enrollment::journal::Proof>,
    ) -> Result<()> {
        self.install_enrollment_group(proofs, None)
    }
    pub(crate) fn install_enrollment_group(
        &self,
        proofs: Vec<crate::enrollment::journal::Proof>,
        bootstrap: Option<[String; 2]>,
    ) -> Result<()> {
        crate::enrollment::journal::group(&proofs)?;
        let mut records = bootstrap.into_iter().flatten();
        let mut state = self.state.write().map_err(|_| Error::storage())?;
        let mut insert = |p: crate::enrollment::journal::Proof| -> Result<()> {
            let original = p.original();
            let name = (original.owner.clone(), original.id.clone());
            // A reservation admitted before activation already has a public
            // record name. Retain it through settlement and cold recovery.
            let id = if p.settlement() {
                state.names.get(&name).cloned().ok_or_else(Error::storage)?
            } else if let Some(id) = records.next() {
                id
            } else {
                original.record()?
            };
            match state.enrollments.get(&id) {
                None if !p.settlement()
                    && !state.names.contains_key(&name)
                    && !state.records.contains_key(&id) => {}
                Some(old) if old.accepts(&p) && state.names.get(&name) == Some(&id) => {}
                _ => return Err(Error::storage()),
            }
            p.publish(self, &id)?;
            state.names.insert(name, id.clone());
            state.records.insert(id.clone(), Arc::new(original));
            state.enrollments.insert(id, p);
            Ok(())
        };
        for proof in proofs {
            if let Some(cancel) = proof.cancellation() {
                insert(cancel)?;
            }
            insert(proof)?;
        }
        Ok(())
    }

    pub(crate) fn role(
        &self,
        identity: &str,
    ) -> Result<Option<connect_protocol::provisioning::ProvisioningOutcome>> {
        Ok(self
            .state
            .read()
            .map_err(|_| Error::storage())?
            .roles
            .get(identity)
            .cloned())
    }
    pub(crate) fn bootstrap_roles(&self, c: &Connection) -> Result<()> {
        use connect_protocol::provisioning::ProvisioningOutcome;
        let mut q=c.prepare("SELECT identity_id,tenant_id,role,private_sources,active,revision FROM tenant_record_readers")
            .map_err(|_|Error::storage())?;
        let mut state = self.state.write().map_err(|_| Error::storage())?;
        let mut rows = q.query([]).map_err(|_| Error::storage())?;
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            let err = |_: rusqlite::Error| Error::storage();
            let identity_id: String = row.get(0).map_err(err)?;
            state.roles.insert(
                identity_id.clone(),
                ProvisioningOutcome::RecordReadRole {
                    identity_id,
                    tenant_id: row.get(1).map_err(err)?,
                    role: row.get(2).map_err(err)?,
                    private_sources: row.get(3).map_err(err)?,
                    active: row.get(4).map_err(err)?,
                    revision: row.get(5).map_err(err)?,
                },
            );
        }
        Ok(())
    }
    pub(crate) fn install(&self, value: Original) -> Result<()> {
        let id = value.record()?;
        let name = (value.owner.clone(), value.id.clone());
        let mut s = self.state.write().map_err(|_| Error::storage())?;
        if s.names.contains_key(&name) || s.records.contains_key(&id) {
            return Err(Error::storage());
        }
        if value.command == "record-read-role.configure" {
            use connect_protocol::provisioning::ProvisioningOutcome;
            let outcome: ProvisioningOutcome =
                serde_json::from_value(value.result.clone().ok_or_else(Error::storage)?)
                    .map_err(|_| Error::storage())?;
            let ProvisioningOutcome::RecordReadRole {
                identity_id,
                tenant_id,
                revision,
                ..
            } = &outcome
            else {
                return Err(Error::storage());
            };
            let base = match s.roles.get(identity_id) {
                None => 0,
                Some(ProvisioningOutcome::RecordReadRole {
                    tenant_id: old,
                    revision: current,
                    ..
                }) if old == tenant_id => *current,
                _ => return Err(Error::storage()),
            };
            if value.tenant != *tenant_id
                || base.checked_add(1) != Some(*revision)
                || *revision > 9_007_199_254_740_991
            {
                return Err(Error::storage());
            }
            s.roles.insert(identity_id.clone(), outcome);
        }
        // Both live publication and the authenticated cold fold enter
        // here. Private provisioning and enrollment carry no conversation.
        if let Some(cid) = &value.conversation {
            s.snapshots
                .entry((value.owner.clone(), cid.clone()))
                .or_default()
                .insert((value.at, id.clone()));
        }
        s.names.insert(name, id.clone());
        s.records.insert(id, Arc::new(value));
        Ok(())
    }
}
pub(crate) fn installed(c: &Connection) -> Option<Arc<Originals>> {
    let owner = crate::authority_facts::active_owner(c)?;
    Some(owner.session_writer.get()?.originals.clone())
}
/// Copy only the requested issuer's conversation keys. Release the index
/// before the renderer can re-enter this registry or a domain owner.
pub(crate) fn snapshot_ids(c: &Connection, actor: &Actor, cid: &str) -> Result<Vec<(i64, String)>> {
    #[cfg(test)]
    crate::events::snapshot_test_probe::source_read(|reads| reads.owners += 1);
    actor.require("operation.get")?;
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(Vec::new());
    };
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let Some(writer) = owner.session_writer.get() else {
        return Ok(Vec::new());
    };
    crate::authority_facts::used_process_state();
    let state = writer
        .originals
        .state
        .read()
        .map_err(|_| Error::storage())?;
    let key = (actor.identity_id.clone(), cid.to_owned());
    Ok(state
        .snapshots
        .get(&key)
        .map(|ids| ids.iter().cloned().collect())
        .unwrap_or_default())
}
pub(crate) fn find(c: &Connection, tenant: &str, owner: &str, id: &str) -> Result<Option<String>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let state = index.state.read().map_err(|_| Error::storage())?;
    let Some(name) = state.names.get(&(owner.into(), id.into())) else {
        return Ok(None);
    };
    let record = state.records.get(name).ok_or_else(Error::storage)?;
    if record.tenant != tenant {
        return Err(Error::forbidden());
    }
    Ok(Some(name.clone()))
}
pub(crate) fn get(c: &Connection, id: &str) -> Result<Option<Arc<Original>>> {
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let state = index.state.read().map_err(|_| Error::storage())?;
    Ok(state.records.get(id).cloned())
}
pub(crate) fn row(c: &Connection, id: &str) -> Result<Option<Saved>> {
    #[cfg(test)]
    crate::events::snapshot_test_probe::source_read(|reads| reads.operations += 1);
    let Some(index) = installed(c) else {
        return Ok(None);
    };
    let s = index.state.read().map_err(|_| Error::storage())?;
    let Some(v) = s.records.get(id) else {
        return Ok(None);
    };
    let mut saved = v.view(id)?;
    if let Some(p) = s.enrollments.get(id) {
        p.project(&mut saved.record)?;
    }
    Ok(Some(saved))
}
