//! Return intent is bound to one known applied private context. Native restore
//! execution/observations use their own custody, never a generic worker lease.
use super::*;
use std::sync::Weak;
mod custody;
pub use custody::{
    NativeConsultationReturnApplied, NativeConsultationReturnAttempt,
    NativeConsultationReturnLease, NativeConsultationReturnPreparation,
};

/// Operation IDs of returns that only the server itself makes.
const SERVER_RETURN: &str = "consultant-revoked-";

/// A client can neither use nor imitate an ID the server makes.
pub(super) fn refuse_server_id(operation_id: &str) -> Result<()> {
    if operation_id.starts_with(SERVER_RETURN) {
        return Err(Error::new(
            "invalid-request",
            "This operation ID is reserved for the server",
        ));
    }
    Ok(())
}

/// The permission one recorded or requested transition needs.
pub(super) fn scope<'a>(command: &'a str, operation_id: &str) -> &'a str {
    if command == "session.consult.return" && operation_id.starts_with(SERVER_RETURN) {
        return "session.consult";
    }
    command
}

#[derive(Clone)]
pub struct NativeConsultationReturnOrigin {
    pub(crate) owner: Weak<crate::InstallationOwnership>,
    pub(crate) runtime: String,
    pub(crate) record: String,
    pub(crate) credential: String,
    pub(crate) digest: String,
    pub(crate) request: TransitionRequest,
}
impl std::fmt::Debug for NativeConsultationReturnOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeConsultationReturnOrigin(redacted)")
    }
}
impl NativeConsultationReturnOrigin {
    pub fn record_id(&self) -> &str {
        &self.record
    }
    pub fn request(&self) -> &TransitionRequest {
        &self.request
    }
    pub fn consultation_record_id(&self) -> &str {
        match &self.request.intent {
            TransitionIntent::ConsultReturn {
                consultation_record_id,
                ..
            } => consultation_record_id,
            _ => "",
        }
    }
    pub(crate) fn require(&self, store: &Store, c: &Connection) -> Result<Actor> {
        Ok(self.require_issued(store, c)?.0)
    }

    pub(crate) fn require_issued(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<(Actor, rows::Saved, Option<private_execution::IssuedReturn>)> {
        let owner = store.require_runtime_owner()?;
        if self.runtime != store.runtime_epoch()
            || !self
                .owner
                .upgrade()
                .is_some_and(|p| Arc::ptr_eq(&p, &owner))
            || !owner.current()
        {
            return Err(Error::forbidden());
        }
        let actor = actor_from_connection(c, &self.credential)?;
        actor.require(scope("session.consult.return", &self.request.operation_id))?;
        let row = rows::by_record(c, &self.record)?;
        if !matches!(
            row.record.state,
            OperationState::Accepted | OperationState::Preparing
        ) || row.digest != self.digest
            || rows::request(&row)? != self.request
        {
            return Err(Error::forbidden());
        }
        let issued = private_execution::issued_return(c, &self.record)?;
        let exact = match &issued {
            Some(a) => a.target.source == self.consultation_record_id()
                && a.runtime == self.runtime
                && a.credential == self.credential
                && a.digest == self.digest,
            None => c.query_row(
                "SELECT EXISTS(SELECT 1 FROM issued_native_returns WHERE operation_record_id=?1
                 AND consultation_record_id=?2 AND runtime_epoch=?3 AND credential_id=?4 AND original_digest=?5)",
                params![self.record,self.consultation_record_id(),self.runtime,self.credential,self.digest],
                |r|r.get(0),
            ).map_err(|_|Error::storage())?,
        };
        if !exact {
            return Err(Error::forbidden());
        }
        authority::execution(c, &actor, &row, store)?;
        Ok((actor, row, issued))
    }
}
impl Store {
    /// The return the server itself makes when the person consulted was
    /// revoked. It ends what the issuer started, so it needs only the issuer's
    /// permission to consult. `None` once a return or a handoff has already
    /// ended the consultation. A retry repeats the same operation.
    pub fn admit_consultation_fenced_return(
        &self,
        credential: &str,
        record: &str,
        consultant: &crate::NativeMediaOrigin,
    ) -> Result<Option<(TransitionCommand, OperationRecord)>> {
        let command = {
            let c = self.connection()?;
            let actor = actor_from_connection(&c, credential)?;
            let context = match target(&c, self, record) {
                Ok(context) => context,
                Err(error) if error.code == "conflict" => return Ok(None),
                Err(error) => return Err(error),
            };
            if context.candidate != consultant.connection_id()
                || context.session != consultant.session_id()
                || !consultant.session_offer_fenced()
            {
                return Err(Error::forbidden());
            }
            let operation_id = format!("{SERVER_RETURN}{record}");
            let tenant = authority::tenant(&c, &actor)?;
            let issued = rows::find(&c, &tenant, &actor.identity_id, &operation_id)?;
            let expected_revision = match issued {
                Some(row) => rows::request(&row)?.expected_revision,
                None => {
                    crate::runtime_membership::adapters::live(&c, &context.session)?
                        .session
                        .topology_revision
                }
            };
            TransitionCommand {
                operation_id,
                conversation_id: context.conversation,
                session_id: context.session,
                connection_id: Some(context.primary),
                expected_revision,
                intent: TransitionIntent::ConsultReturn {
                    consultation_record_id: record.into(),
                    retained_connid: context.remote,
                },
                payload_extensions: Default::default(),
            }
        };
        let admitted = self.admit_command(credential, command.clone())?;
        Ok(Some((command, admitted)))
    }
    pub fn native_consultation_return_origin(
        &self,
        credential: &str,
        mut command: TransitionCommand,
    ) -> Result<NativeConsultationReturnOrigin> {
        command.normalize()?;
        if !matches!(command.intent, TransitionIntent::ConsultReturn { .. }) {
            return Err(Error::forbidden());
        }
        let _held = self.transition_operation_authority(
            credential,
            &command.operation_id,
            &[scope("session.consult.return", &command.operation_id)],
            None,
        )?;
        let c = self.connection()?;
        let actor = actor_from_connection(&c, credential)?;
        let row = rows::find(
            &c,
            &authority::tenant(&c, &actor)?,
            &actor.identity_id,
            &command.operation_id,
        )?
        .ok_or_else(Error::forbidden)?;
        let request = command.with_expiry(row.record.expires_at.ok_or_else(Error::storage)?);
        if rows::request(&row)? != request {
            return Err(Error::forbidden());
        }
        let owner = self.require_runtime_owner()?;
        let origin = NativeConsultationReturnOrigin {
            owner: Arc::downgrade(&owner),
            runtime: self.runtime_epoch().into(),
            record: row.record.record_id,
            digest: row.digest,
            credential: credential.into(),
            request,
        };
        origin.require(self, &c)?;
        Ok(origin)
    }
}

pub(crate) struct Target {
    mounted: bool,
    pub source: String,
    pub owner: String,
    pub conversation: String,
    pub session: String,
    pub primary: String,
    pub remote: String,
    pub candidate: String,
    pub selection: serde_json::Value,
    pub audience: serde_json::Value,
}
impl Target {
    pub(super) fn mounted(&self) -> bool {
        self.mounted
    }
}

fn missing_pair() -> Error {
    Error::new(
        "reconciliation-required",
        "A return requires a known applied native consultation",
    )
}

pub(crate) fn target(c: &Connection, store: &Store, record: &str) -> Result<Target> {
    use super::private_execution::links;
    use crate::runtime_membership::topology::attempts::control;
    // The original selects the authority. Never turn a missing or retired
    // signed pair into a second attempt through the historical tables.
    let (
        owner,
        conversation,
        session,
        primary,
        candidate,
        selection,
        audience,
        runtime,
        restored,
        mounted,
    ) = if let Some(parent) = control::parent(c, record)? {
        let p = parent.progress;
        let pair = links::applied_lifetime(c, record, false)?.ok_or_else(missing_pair)?;
        if p.command != "session.consult"
            || p.record != record
            || parent.admission.runtime != pair.runtime
            || parent.admission.connection.as_ref() != Some(&pair.primary)
        {
            return Err(Error::forbidden());
        }
        if !pair.native {
            // A private SIP consultant is a separate, accepted call. Its
            // signed physical child must match even after a known End.
            use super::private_execution::sip::{captured, Captured};
            let selected: serde_json::Value =
                serde_json::from_str(&pair.selection).map_err(|_| Error::storage())?;
            let ports = selected["private"]
                .as_array()
                .filter(|p| p.len() == 2)
                .ok_or_else(Error::forbidden)?;
            let phone = ports
                .iter()
                .find(|p| p["connection_id"] == pair.candidate)
                .ok_or_else(Error::forbidden)?;
            if phone["consultation_record_id"] != record
                || phone["source_kind"] != "private-initial-sip"
                || !ports
                    .iter()
                    .any(|v| v["connection_id"] == pair.primary && v["source_kind"].is_null())
                || !matches!(
                    captured(c, phone, Some(&pair.runtime), Some(&p.session))?,
                    Some(Captured::Live { .. } | Captured::Retired)
                )
            {
                return Err(Error::forbidden());
            }
        }
        (
            p.issuer,
            p.conversation,
            p.session,
            pair.primary,
            pair.candidate,
            pair.selection,
            pair.audience,
            pair.runtime,
            pair.restored,
            true,
        )
    } else {
        if crate::operations::application::history::installed(c)?
            .is_some_and(|names| !names.prior_record(record))
        {
            return Err(missing_pair());
        }
        let saved:Option<(String,String,String,String,String,String,String,String,Option<i64>)>=c.query_row(
        "SELECT o.owner_id,o.conversation_id,o.session_id,l.primary_connection_id,l.connection_id,n.selection_json,l.audience_json,n.runtime_epoch,v.restored_at
         FROM issued_native_consultations n JOIN consultation_candidate_bindings l ON l.operation_record_id=n.operation_record_id
         JOIN private_execution_operations o ON o.record_id=n.operation_record_id AND o.command_type='session.consult'
         JOIN issued_consultation_effects e ON e.id=n.effect_id AND e.state='confirmed'
         LEFT JOIN confirmed_private_lifetimes v ON v.operation_record_id=n.operation_record_id
         WHERE n.operation_record_id=?1 AND n.started=1 AND n.applied_json IS NOT NULL",
        [record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?)),
    ).optional().map_err(|_|Error::storage())?;
        let (
            owner,
            conversation,
            session,
            primary,
            candidate,
            selection,
            audience,
            runtime,
            restored,
        ) = saved.ok_or_else(missing_pair)?;
        let applied:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed' WHERE r.consultation_record_id=?1 AND r.applied_json IS NOT NULL)",[record],|r|r.get(0)).map_err(|_|Error::storage())?;
        (
            owner,
            conversation,
            session,
            primary,
            candidate,
            selection,
            audience,
            runtime,
            restored.is_some() || applied,
            false,
        )
    };
    if restored || links::media::consumed(c, &session, &runtime, record)? {
        return Err(Error::new(
            "conflict",
            "Private context is already restored",
        ));
    }
    if runtime != store.runtime_epoch() {
        return Err(Error::forbidden());
    }
    let resolved = crate::connection_control::private_consultation::replacement_lineage::resolve(
        c, record, &selection, &primary, &runtime,
    )?;
    // The resolver replaces precisely one slot in the immutable selection.
    // Only a completed consultation may move. A return on the unchanged
    // primary may recover an applied pair even before decoding completed.
    if mounted && resolved.primary != primary {
        let confirmed = links::applied_lifetime(c, record, true)?.ok_or_else(Error::forbidden)?;
        if confirmed.restored
            || confirmed.selection != selection
            || confirmed.runtime != runtime
            || confirmed.primary != primary
            || confirmed.audience != audience
            || confirmed.candidate != candidate
            || resolved.private_expires_at.is_none()
        {
            return Err(Error::forbidden());
        }
    }
    let primary = resolved.primary;
    let selection = resolved.selection;
    let remote = selection["remote"]["connection_id"]
        .as_str()
        .ok_or_else(Error::storage)?
        .into();
    Ok(Target {
        mounted,
        source: record.into(),
        owner,
        conversation,
        session,
        primary,
        remote,
        candidate,
        selection,
        audience: serde_json::from_str(&audience).map_err(|_| Error::storage())?,
    })
}
pub(super) fn admitted(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    request: &TransitionRequest,
    record: &str,
) -> Result<Option<crate::transitions::private_execution::Pending>> {
    use crate::transitions::private_execution as execution;
    let TransitionIntent::ConsultReturn {
        consultation_record_id,
        ..
    } = &request.intent
    else {
        return Ok(None);
    };
    let context = target(c, store, consultation_record_id)?;
    let pending = execution::stage(
        store,
        c,
        record,
        execution::Change::Return {
            target: execution::Target {
                source: consultation_record_id.clone(),
                context: crate::provisioning::canonical_json(&context.selection)?,
                audience: crate::provisioning::canonical_json(&context.audience)?,
            },
            credential: actor.credential_id.clone(),
            runtime: store.runtime_epoch().into(),
        },
    )?;
    if pending.is_none() {
        return Err(Error::storage());
    }
    Ok(execution::limit(
        pending,
        actor.expires_at.min(request.expires_at),
    ))
}
// The exact existing recovery decision is shared with control admission, so a
// read-only Get acquires a Writer only when it actually settles this original
// return. This never grants permission to start or repeat its physical effect.
pub(super) fn recovery_disposition(
    c: &Connection,
    row: &rows::Saved,
    store: &Store,
) -> Result<Option<OperationState>> {
    if row.record.state.terminal()
        || row.record.state == OperationState::Unknown
        || crate::runtime_membership::topology::attempts::reporter::awaited(
            c,
            &row.record.record_id,
        )?
    {
        return Ok(None);
    }
    let (started, runtime) = match private_execution::issued_return(c, &row.record.record_id)? {
        Some(issued) => (issued.started, issued.runtime),
        None => c.query_row(
            "SELECT started,runtime_epoch FROM issued_native_returns WHERE operation_record_id=?1",
            [&row.record.record_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).map_err(|_| Error::storage())?,
    };
    if row.record.expires_at.is_none_or(|t| t <= crate::now())
        || (store.recover_foreign_runtime && runtime != store.runtime_epoch())
        || (row.worker.is_some() && row.lease_until.is_none_or(|t| t <= crate::now()))
    {
        return Ok(Some(if started {
            OperationState::Unknown
        } else {
            OperationState::Failed
        }));
    }
    Ok(None)
}
pub(super) fn recover_one(c: &Connection, row: &rows::Saved, store: &Store) -> Result<bool> {
    if let Some(next) = recovery_disposition(c, row, store)? {
        crate::transitions::private_execution::require_standalone(c)?;
        let started = next == OperationState::Unknown;
        if !crate::transitions::private_execution::owns(c, &row.record.record_id)? {
            c.execute("UPDATE operation_effects SET state=?2 WHERE operation_record_id=?1 AND state IN ('prepared','submitting')",params![row.record.record_id,if started{"unknown"}else{"cancelled"}]).map_err(|_|Error::storage())?;
        }
        crate::operations::update_operation(
            c,
            crate::operations::Prior::state(row.record.state),
            "UPDATE operations SET state=?2 WHERE record_id=?1",
            params![row.record.record_id, next.as_str()],
        )?;
        custody::touch(c, &row.record.record_id, store)?;
        workers::invalidate(c, &row.record.record_id)?;
        return Ok(true);
    }
    Ok(false)
}
