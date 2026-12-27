//! Initial allocation custody for an original private SIP reservation.
use super::*;
use crate::transitions::private_execution::sip;
use crate::SipConsultationReservation;

pub(super) fn source(
    store: &Store,
    c: &Connection,
    credential: &str,
    connection: &str,
    policy: &InitialTelephonePolicy,
) -> Result<(
    (InitialTelephoneSource, Actor, Actor, i64),
    Vec<AuthorityScope>,
)> {
    source_inner(store, c, credential, connection, policy, false)
}
pub(super) fn admission_source(
    store: &Store,
    c: &Connection,
    credential: &str,
    connection: &str,
    policy: &InitialTelephonePolicy,
) -> Result<(
    (InitialTelephoneSource, Actor, Actor, i64),
    Vec<AuthorityScope>,
)> {
    source_inner(store, c, credential, connection, policy, true)
}
fn source_inner(
    store: &Store,
    c: &Connection,
    credential: &str,
    connection: &str,
    policy: &InitialTelephonePolicy,
    admitted: bool,
) -> Result<(
    (InitialTelephoneSource, Actor, Actor, i64),
    Vec<AuthorityScope>,
)> {
    let (origin, original_policy, required, projection) =
        SipConsultationReservation::initial_parts(store, c, connection, admitted)?;
    if credential != origin.credential || policy != &original_policy {
        return Err(Error::forbidden());
    }
    let (source, _) = project(c, &origin, connection, policy, projection)?;
    Ok((source, required))
}

fn project(
    c: &Connection,
    origin: &crate::NativeConsultationOrigin,
    connection: &str,
    policy: &InitialTelephonePolicy,
    projection: crate::connection_control::sip_consultation::InitialProjection,
) -> Result<((InitialTelephoneSource, Actor, Actor, i64), Actor)> {
    let crate::connection_control::sip_consultation::InitialProjection {
        controller: caller,
        endpoint,
        route,
        target,
        mut audience,
        kind,
        platform,
        address,
        destination,
        owner,
        revision,
        device,
    } = projection;
    let caller_member = crate::audience::member(
        c,
        &caller.identity_id,
        &origin.request.conversation_id,
        true,
    )?;
    audience.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
    let expires = caller
        .expires_at
        .min(endpoint.expires_at)
        .min(route.expires_at)
        .min(origin.request.expires_at);
    Ok((
        (
            InitialTelephoneSource {
                parent: InitialTelephoneParent::Consultation {
                    record_id: origin.record_id().into(),
                    connection_id: connection.into(),
                },
                conversation_id: origin.request.conversation_id.clone(),
                session_id: origin.request.session_id.clone(),
                caller: caller_member,
                target,
                audience,
                endpoint_id: policy.endpoint_id.clone(),
                endpoint_revision: revision,
                device_id: device,
                device_kind: kind,
                device_platform: platform,
                destination,
                address,
                route_owner_id: owner,
            },
            endpoint,
            route,
            expires,
        ),
        caller,
    ))
}

pub(super) fn allocation_scopes(
    origin: &InitialTelephoneOrigin,
    mut required: Vec<AuthorityScope>,
    write: bool,
) -> Result<Vec<AuthorityScope>> {
    required.extend(scopes(&origin.source, write)?);
    AuthorityScope::merged(&required)
}

impl Store {
    /// Materialize the private initial-call intent on the already reserved ID.
    /// This grants no public invitation, physical allocation or media readiness.
    pub fn prepare_private_initial_telephone(
        &self,
        reservation: &SipConsultationReservation,
    ) -> Result<InitialTelephoneOrigin> {
        let required = {
            let c = self.connection()?;
            let (origin, policy, mut required, projection) = reservation.current_parts(self, &c)?;
            let ((source, _, _, _), _) =
                project(&c, origin, reservation.connection_id(), policy, projection)?;
            required.extend(scopes(&source, true)?);
            AuthorityScope::merged(&required)?
        };
        let held = self.acquire_authority(
            &required,
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (parent, policy, mut required, projection) = reservation.current_parts(self, &tx)?;
        let ((source, _, _, expiry), caller) =
            project(&tx, parent, reservation.connection_id(), policy, projection)?;
        required.extend(scopes(&source, true)?);
        if !self.authority_covers(&held, &AuthorityScope::merged(&required)?) {
            return Err(Error::forbidden());
        }
        let (hash, json) = digest(
            &serde_json::json!({"parent":source.parent,"target":source.target.participant_id,"policy":policy}),
        )?;
        let operation = format!(
            "tpinit_{}",
            hex::encode(Sha256::digest(format!(
                "{}\0{}",
                parent.record_id(),
                reservation.connection_id()
            )))
        );
        let tenant = authority::tenant(&tx, &caller)?;
        let mounted = sip::installed(&tx, parent.record_id())?;
        if mounted {
            if let Some(saved) = sip::private_original(
                &tx,
                parent.record_id(),
                reservation.connection_id(),
                self.runtime_epoch(),
            )? {
                if saved.digest != hash
                    || saved.operation != operation
                    || sip::find(&tx, &tenant, &caller.identity_id, &operation)?.as_deref()
                        != Some(saved.record.as_str())
                {
                    return Err(conflict());
                }
                if saved.credential != caller.credential_id
                    || saved.source != source
                    || saved.policy != *policy
                {
                    return Err(Error::forbidden());
                }
                // Replays keep the initial Operation, authorization and deadline.
                authority::read(&tx, &caller, &rows::by_record(&tx, parent.record_id())?)?;
                let origin = InitialTelephoneOrigin {
                    owner: Arc::downgrade(&self.require_runtime_owner()?),
                    runtime: self.runtime_epoch().into(),
                    credential: caller.credential_id,
                    record: saved.record.clone(),
                    operation,
                    connection: reservation.connection_id().into(),
                    source,
                    policy: policy.clone(),
                    expires_at: saved.expires,
                    ring_limit: crate::ringing::ring_limit_until(saved.expires),
                };
                tx.commit().map_err(|_| Error::storage())?;
                return Ok(origin);
            }
        }
        let record = if let Some(row) = rows::find(&tx, &tenant, &caller.identity_id, &operation)? {
            if mounted
                || !row.initial_telephone
                || row.digest != hash
                || row.record.connection_id.as_deref() != Some(reservation.connection_id())
            {
                return Err(conflict());
            }
            read(&tx, &caller, &row)?;
            row.record.record_id
        } else {
            capacity(&tx, self, 1)?;
            let unclaimed = match crate::transitions::private_execution::sip::unclaimed(&tx, parent.record_id())? {
                Some(current) => current,
                None => tx.query_row("SELECT state='accepted' AND lease_owner IS NULL AND cancel_requested=0 AND NOT EXISTS(SELECT 1 FROM issued_consultation_effects WHERE operation_record_id=?1) FROM private_execution_operations WHERE record_id=?1",[parent.record_id()],|r|r.get(0)).map_err(|_|Error::storage())?,
            };
            if !unclaimed || sip::session_unknown(&tx, &source.session_id)? {
                return Err(conflict());
            }
            let record = format!("opr_{}", uuid::Uuid::new_v4());
            let expires = (crate::now() + i64::from(policy.timeout_seconds)).min(expiry);
            let ring_limit = crate::ringing::ring_limit_until(expires);
            if mounted {
                use crate::transitions::private_execution::sip::{self, Action, Start};
                let start = Start::new(
                    &tx,
                    source.clone(),
                    policy.clone(),
                    caller.credential_id.clone(),
                    operation.clone(),
                    record.clone(),
                    hash,
                    json,
                    expires,
                    self.transition_runtime.as_str().to_owned(),
                )?
                .dialled_by(self, ring_limit);
                sip::commit(
                    self,
                    tx,
                    parent.record_id(),
                    Action::Prepare(Box::new(start)),
                )?;
                return Ok(InitialTelephoneOrigin {
                    owner: Arc::downgrade(&self.require_runtime_owner()?),
                    runtime: self.runtime_epoch().into(),
                    credential: caller.credential_id,
                    record,
                    operation,
                    connection: reservation.connection_id().into(),
                    source,
                    policy: policy.clone(),
                    expires_at: expires,
                    ring_limit,
                });
            }
            crate::operations::namespace::insert!(
                tx,
                "digest,command_type,conversation_id,session_id,connection_id,intent_json,state,created_at,updated_at,expires_at,ledger_version",
                "?5,'connection.offer',?6,?7,?8,?9,'accepted',?10,?10,?11,1",
                params![record,tenant,caller.identity_id,operation,hash,source.conversation_id,source.session_id,reservation.connection_id(),json,crate::now(),expires],
            )?;
            tx.execute("INSERT INTO initial_telephone_operations(operation_record_id,parent_record_id,parent_kind,caller_credential_id,target_participant_id,endpoint_id,source_json,policy_json) VALUES(?1,?2,'consultation',?3,?4,?5,?6,?7)",params![record,parent.record_id(),caller.credential_id,source.target.participant_id,policy.endpoint_id,serde_json::to_string(&source).map_err(|_|Error::storage())?,serde_json::to_string(policy).map_err(|_|Error::storage())?]).map_err(|_|Error::storage())?;
            for member in &source.audience {
                tx.execute(
                    "INSERT INTO operation_members VALUES(?1,?2,?3,?4)",
                    params![
                        record,
                        member.participant_id,
                        member.identity_id,
                        member.membership_epoch
                    ],
                )
                .map_err(|_| Error::storage())?;
            }
            tx.execute(
                "INSERT INTO operation_endpoints VALUES(?1,?2,?3)",
                params![record, policy.endpoint_id, source.endpoint_revision],
            )
            .map_err(|_| Error::storage())?;
            rows::event(&tx, &record, "operation_accepted", self)?;
            record
        };
        // Only a standalone reservation reaches the table-backed receipt.
        let row = rows::by_record(&tx, &record)?;
        let (saved_credential,saved_source,saved_policy):(String,String,String)=tx.query_row("SELECT caller_credential_id,source_json,policy_json FROM issued_initial_telephone_operations WHERE operation_record_id=?1",[&record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(|_|Error::storage())?;
        if saved_credential != caller.credential_id
            || serde_json::from_str::<InitialTelephoneSource>(&saved_source)
                .map_err(|_| Error::storage())?
                != source
            || serde_json::from_str::<InitialTelephonePolicy>(&saved_policy)
                .map_err(|_| Error::storage())?
                != *policy
        {
            return Err(Error::forbidden());
        }
        let expires_at = row.record.expires_at.ok_or_else(Error::storage)?;
        let origin = InitialTelephoneOrigin {
            owner: Arc::downgrade(&self.require_runtime_owner()?),
            runtime: self.runtime_epoch().into(),
            credential: caller.credential_id,
            record,
            operation,
            connection: reservation.connection_id().into(),
            source,
            policy: policy.clone(),
            expires_at,
            ring_limit: crate::ringing::ring_limit_until(expires_at),
        };
        tx.commit().map_err(|_| Error::storage())?;
        Ok(origin)
    }
}
