//! Protected fresh SIP-candidate reservation. This is metadata, never allocation,
//! signaling, readiness, or a substitute native signing identity.
use super::*;
use crate::transitions::private_execution::sip::reservation::{self as issued, Issued, Slot};
use crate::{
    AuthorityMode, AuthorityScope, AuthorityWait, InitialTelephonePolicy, NativeConsultationOrigin,
};
use connect_protocol::transitions::TransitionIntent;
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    participant_id: String,
    membership_epoch: u64,
    endpoint_revision: u64,
    device_id: String,
    audience: Vec<(String, String, u64)>,
    policy: InitialTelephonePolicy,
}
#[derive(Clone)]
pub struct SipConsultationReservation {
    origin: NativeConsultationOrigin,
    connection: String,
    binding: Binding,
}
impl std::fmt::Debug for SipConsultationReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SipConsultationReservation(redacted)")
    }
}
// Ephemeral projection of a single authorized observation. Never retain a
// credential, address or member view in the issued reservation.
pub(crate) struct InitialProjection {
    pub(crate) controller: crate::Actor,
    pub(crate) endpoint: crate::Actor,
    pub(crate) route: crate::Actor,
    pub(crate) target: connect_protocol::membership::MemberView,
    pub(crate) audience: Vec<connect_protocol::membership::MemberView>,
    pub(crate) kind: String,
    pub(crate) platform: String,
    pub(crate) address: String,
    pub(crate) destination: String,
    pub(crate) owner: String,
    pub(crate) revision: u64,
    pub(crate) device: String,
}

impl SipConsultationReservation {
    pub fn connection_id(&self) -> &str {
        &self.connection
    }
    pub fn consultation_record_id(&self) -> &str {
        self.origin.record_id()
    }
    pub fn participant_id(&self) -> &str {
        &self.binding.participant_id
    }
    pub(crate) fn current_parts<'a>(
        &'a self,
        store: &Store,
        c: &Connection,
    ) -> Result<(
        &'a NativeConsultationOrigin,
        &'a InitialTelephonePolicy,
        Vec<AuthorityScope>,
        InitialProjection,
    )> {
        let (controller, scopes) = self.origin.require(store, c)?;
        let (binding, scopes, _, projection) =
            admitted_facts(c, &self.origin, &self.binding.policy, controller, scopes)?;
        if binding != self.binding {
            return Err(Error::forbidden());
        }
        self.require_slot(store, c, false)?;
        Ok((&self.origin, &self.binding.policy, scopes, projection))
    }

    fn require_slot(&self, store: &Store, c: &Connection, admitted: bool) -> Result<()> {
        self.owner(store)?;
        let slot = self.matched(c)?;
        let unused = match slot {
            Some(slot) => slot.usable(admitted),
            None => c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections WHERE id=?1 AND generation=1 AND ((state='preparing' AND observed_runtime_id IS NULL AND readiness_json IS NULL) OR (?2 AND state IN ('ready','active') AND observed_runtime_id=?3 AND readiness_json IS NOT NULL)))",params![self.connection_id(),admitted,store.runtime_epoch()],|r|r.get(0)).map_err(|_|Error::storage())?,
        };
        if !unused {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn from_connection(store: &Store, c: &Connection, connection: &str) -> Result<Self> {
        Self::from_connection_inner(store, c, connection, false)
            .map(|(reservation, _, _)| reservation)
    }

    /// Return the exact authority scopes derived for this reservation. They are
    /// valid only within this admission and never travel with the issued leg.
    pub(crate) fn initial_parts(
        store: &Store,
        c: &Connection,
        connection: &str,
        admitted: bool,
    ) -> Result<(
        NativeConsultationOrigin,
        InitialTelephonePolicy,
        Vec<AuthorityScope>,
        InitialProjection,
    )> {
        let (reservation, scopes, projection) =
            Self::from_connection_inner(store, c, connection, admitted)?;
        Ok((
            reservation.origin,
            reservation.binding.policy,
            scopes,
            projection,
        ))
    }

    fn from_connection_inner(
        store: &Store,
        c: &Connection,
        connection: &str,
        admitted: bool,
    ) -> Result<(Self, Vec<AuthorityScope>, InitialProjection)> {
        let (record,credential,digest,runtime,policy):(String,String,String,String,String)=match issued::by_connection(c, connection)? {
            Some(slot) => (slot.record, slot.leg.credential, slot.digest, slot.runtime, slot.leg.sip_policy.ok_or_else(Error::forbidden)?),
            None => c.query_row("SELECT operation_record_id,credential_id,original_digest,runtime_epoch,policy_json FROM issued_sip_consultation_reservations WHERE connection_id=?1",[connection],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?,
        };
        let (origin, controller, scopes) = NativeConsultationOrigin::from_private_leg(
            store, c, record, credential, digest, runtime,
        )?;
        let policy = serde_json::from_str(&policy).map_err(|_| Error::storage())?;
        let (binding, scopes, _, projection) =
            admitted_facts(c, &origin, &policy, controller, scopes)?;
        let reservation = Self {
            origin,
            connection: connection.into(),
            binding,
        };
        reservation.require_slot(store, c, admitted)?;
        Ok((reservation, scopes, projection))
    }
    fn owner(&self, store: &Store) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        if self.origin.runtime != store.runtime_epoch()
            || !owner.current()
            || !self
                .origin
                .owner
                .upgrade()
                .is_some_and(|old| std::sync::Arc::ptr_eq(&old, &owner))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn match_issued(&self, slot: &Issued) -> Result<()> {
        let leg = &slot.leg;
        let binding = &self.binding;
        if slot.record != self.origin.record
            || slot.digest != self.origin.digest
            || slot.runtime != self.origin.runtime
            || slot.session != self.origin.request.session_id
            || leg.connection != self.connection
            || leg.credential != self.origin.credential
            || Some(&leg.primary) != self.origin.request.connection_id.as_ref()
            || leg.endpoint != binding.policy.endpoint_id
            || leg.revision != binding.endpoint_revision
            || leg.device != binding.device_id
            || leg.participant != binding.participant_id
            || leg.epoch != binding.membership_epoch
            || leg.audience
                != serde_json::to_string(&binding.audience).map_err(|_| Error::storage())?
            || leg.sip_policy.as_ref()
                != Some(&serde_json::to_string(&binding.policy).map_err(|_| Error::storage())?)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn matched(&self, c: &Connection) -> Result<Option<Box<Issued>>> {
        match issued::slot(c, self.origin.record_id())? {
            Slot::Issued(slot) => {
                self.match_issued(&slot)?;
                return Ok(Some(slot));
            }
            Slot::Imported
                if crate::operations::application::history::installed(c)?
                    .is_none_or(|names| names.prior_connection(self.connection_id())) => {}
            _ => return Err(Error::forbidden()),
        }
        let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM issued_sip_consultation_reservations WHERE connection_id=?1 AND operation_record_id=?2 AND credential_id=?3 AND original_digest=?4 AND runtime_epoch=?5 AND primary_connection_id=?6 AND endpoint_id=?7 AND endpoint_revision=?8 AND device_id=?9 AND participant_id=?10 AND membership_epoch=?11 AND audience_json=?12 AND policy_json=?13)",params![self.connection,self.origin.record,self.origin.credential,self.origin.digest,self.origin.runtime,self.origin.request.connection_id,self.binding.policy.endpoint_id,self.binding.endpoint_revision,self.binding.device_id,self.binding.participant_id,self.binding.membership_epoch,serde_json::to_string(&self.binding.audience).map_err(|_|Error::storage())?,serde_json::to_string(&self.binding.policy).map_err(|_|Error::storage())?],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !exact {
            return Err(Error::forbidden());
        }
        let canonical: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_native_connections c JOIN issued_sip_consultation_reservations s ON s.connection_id=c.id JOIN private_execution_operations o ON o.record_id=s.operation_record_id WHERE c.id=?1 AND c.session_id=o.session_id AND c.tenant_id=o.tenant_id AND c.endpoint_id=s.endpoint_id AND c.participant_id=s.participant_id AND c.membership_epoch=s.membership_epoch AND EXISTS(SELECT 1 FROM json_each(s.audience_json) a WHERE json_extract(a.value,'$[0]')=c.identity_id AND json_extract(a.value,'$[1]')=c.participant_id AND json_extract(a.value,'$[2]')=c.membership_epoch))",
            [self.connection_id()], |r| r.get(0),
        ).map_err(|_|Error::storage())?;
        if !canonical {
            return Err(Error::forbidden());
        }
        Ok(None)
    }
}
fn facts(
    store: &Store,
    c: &Connection,
    origin: &NativeConsultationOrigin,
    policy: &InitialTelephonePolicy,
) -> Result<(Binding, Vec<AuthorityScope>, String)> {
    let (controller, scopes) = origin.require(store, c)?;
    admitted_facts(c, origin, policy, controller, scopes)
        .map(|(binding, scopes, tenant, _)| (binding, scopes, tenant))
}

fn admitted_facts(
    c: &Connection,
    origin: &NativeConsultationOrigin,
    policy: &InitialTelephonePolicy,
    controller: crate::Actor,
    mut scopes: Vec<AuthorityScope>,
) -> Result<(Binding, Vec<AuthorityScope>, String, InitialProjection)> {
    policy.validate()?;
    let TransitionIntent::Consult {
        private_participants,
        ..
    } = &origin.request.intent
    else {
        return Err(Error::forbidden());
    };
    if private_participants.len() != 2 {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private SIP preparation requires two private Participants",
        ));
    }
    let primary = origin
        .request
        .connection_id
        .as_deref()
        .ok_or_else(Error::forbidden)?;
    // The signed primary can be held solely by the Session owner. Resolve
    // the same scoped appearance as native_consultation_target on every check.
    let primary_pid =
        crate::peer_authority::connection_participant(c, &origin.request.session_id, primary)?;
    let ep = crate::identity::actor_from_connection(c, &policy.endpoint_credential_id)?;
    let route = crate::identity::actor_from_connection(c, &policy.route_credential_id)?;
    ep.require("connection.offer")?;
    ep.require("session.accept")?;
    ep.require("stream.subscribe")?;
    route.require("sip_dial")?;
    let tenant = crate::transitions::authority::tenant(c, &controller)?;
    if crate::transitions::authority::tenant(c, &ep)? != tenant
        || crate::transitions::authority::tenant(c, &route)? != tenant
    {
        return Err(Error::forbidden());
    }
    let target =
        crate::audience::member(c, &ep.identity_id, &origin.request.conversation_id, true)?;
    if target.participant_id == primary_pid
        || !private_participants.contains(&target.participant_id)
    {
        return Err(Error::forbidden());
    }
    let (revision, device, address, caps, transport, secret, owner, kind, platform): (
        u64,
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        String,
        String,
    ) = if let Some(e) = super::preparation::endpoint(c, &policy.endpoint_id)? {
        if !e.verified()
            || e.device.identity != ep.identity_id
            || e.device.tenant != tenant
            || !matches!(e.transport.as_str(), "sip" | "telephone")
        {
            return Err(Error::forbidden());
        }
        (
            e.revision,
            e.device.spec.id,
            e.address,
            serde_json::to_string(&e.capabilities).map_err(|_| Error::storage())?,
            e.transport.as_str().to_owned(),
            e.secret_ref,
            e.route_owner,
            e.device.spec.kind,
            e.device.spec.platform,
        )
    } else {
        c.query_row("SELECT e.revision,e.device_id,e.address,e.capabilities_json,e.transport,e.secret_ref,e.route_owner_id,d.kind,d.platform FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.tenant_id=?3 AND e.verification_state='verified' AND e.transport IN ('sip','telephone')",params![policy.endpoint_id,ep.identity_id,tenant],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
    };
    let caps: Vec<String> = serde_json::from_str(&caps).map_err(|_| Error::storage())?;
    if !caps.iter().any(|m| m == "audio")
        || secret.as_deref() != Some(policy.route_reference.as_str())
        || owner != route.identity_id
    {
        return Err(Error::forbidden());
    }
    let destination = crate::session_gateways::destination(&transport, &address, policy)?;
    let view = crate::runtime_membership::adapters::ready(
        c,
        &origin.request.conversation_id,
        &origin.request.session_id,
    )?;
    if view.session.media != ["audio"] {
        return Err(Error::new(
            "unsupported-media-profile",
            "Private SIP preparation requires an audio-only Session",
        ));
    }
    let mut audience = vec![];
    let mut members = Vec::with_capacity(private_participants.len());
    let admission =
        crate::runtime_membership::topology::attempts::control::admission(c, origin.record_id())?;
    for pid in private_participants {
        let (identity,epoch) = match admission.as_ref() {
            Some(parent) => parent.members.get(pid).cloned().ok_or_else(Error::forbidden)?,
            None => c.query_row("SELECT identity_id,membership_epoch FROM handoff_members WHERE operation_record_id=?1 AND participant_id=?2",params![origin.record,pid],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?,
        };
        let current = crate::audience::member(c, &identity, &origin.request.conversation_id, true)?;
        let present = crate::runtime_membership::adapters::present(
            c,
            &origin.request.session_id,
            pid,
            epoch,
        )?
        .is_some_and(|m| m.identity == identity);
        if current.participant_id != *pid
            || current.membership_epoch != epoch
            || !present
            || !ep.permits_recipient(&identity)
            || !route.permits_recipient(&identity)
        {
            return Err(Error::forbidden());
        }
        members.push(current);
        audience.push((identity, pid.clone(), epoch));
    }
    audience.sort();
    if !audience.iter().any(|(id, pid, epoch)| {
        id == &ep.identity_id && pid == &target.participant_id && *epoch == target.membership_epoch
    }) {
        return Err(Error::forbidden());
    }
    scopes.extend([
        AuthorityScope::identity(&ep.identity_id, AuthorityMode::Read)?,
        AuthorityScope::identity(&route.identity_id, AuthorityMode::Read)?,
    ]);
    Ok((
        Binding {
            participant_id: target.participant_id.clone(),
            membership_epoch: target.membership_epoch,
            endpoint_revision: revision,
            device_id: device.clone(),
            audience,
            policy: policy.clone(),
        },
        AuthorityScope::merged(&scopes)?,
        tenant,
        InitialProjection {
            controller,
            endpoint: ep,
            route,
            target,
            audience: members,
            kind,
            platform,
            address,
            destination,
            owner,
            revision,
            device,
        },
    ))
}
impl Store {
    /// Reserve one new, private canonical SIP candidate. The object owns no
    /// authority reader and cannot allocate a call or make a ready assertion.
    pub fn reserve_sip_consultation_leg(
        &self,
        origin: &NativeConsultationOrigin,
        policy: InitialTelephonePolicy,
    ) -> Result<SipConsultationReservation> {
        self.make_room_for_call(&origin.request.session_id)?;
        let _held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let (_, mut scopes, _) = facts(self, &c, origin, &policy)?;
                scopes.push(AuthorityScope::conversation(
                    &origin.request.conversation_id,
                    AuthorityMode::Write,
                )?);
                AuthorityScope::merged(&scopes)
            },
        )?;
        let mut c = self.connection_with_authority(&_held)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let (binding, _, tenant) = facts(self, &tx, origin, &policy)?;
        let slot = issued::slot(&tx, origin.record_id())?;
        let old = match &slot {
            Slot::Vacant => None,
            Slot::Native => return Err(conflict()),
            Slot::Issued(value) => Some(value.leg.connection.clone()),
            Slot::Imported => tx.query_row("SELECT connection_id FROM issued_sip_consultation_reservations WHERE operation_record_id=?1",[origin.record_id()],|r|r.get(0)).optional().map_err(|_|Error::storage())?,
        };
        if let Some(connection) = old {
            let reservation = SipConsultationReservation {
                origin: origin.clone(),
                connection,
                binding,
            };
            if let Slot::Issued(value) = slot {
                reservation.match_issued(&value)?;
            } else {
                reservation.matched(&tx)?;
            }
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(reservation);
        }
        let mounted = matches!(slot, Slot::Vacant);
        let unclaimed = if mounted {
            issued::unclaimed(&tx, origin.record_id())?
        } else {
            tx.query_row("SELECT state='accepted' AND lease_owner IS NULL AND cancel_requested=0 AND NOT EXISTS(SELECT 1 FROM issued_consultation_effects WHERE operation_record_id=?1) AND NOT EXISTS(SELECT 1 FROM consultation_candidate_bindings WHERE operation_record_id=?1) FROM private_execution_operations WHERE record_id=?1",[origin.record_id()],|r|r.get(0)).map_err(|_|Error::storage())?
        };
        let primary = origin
            .request
            .connection_id
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        if !unclaimed || super::private_consultation::private_partner(&tx, primary)?.is_some() {
            return Err(conflict());
        }
        if super::occupied_connections(&tx)? >= self.limits().connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Private SIP candidate capacity exhausted",
            ));
        }
        if crate::transitions::private_execution::sip::session_unknown(
            &tx,
            &origin.request.session_id,
        )? {
            return Err(Error::new(
                "reconciliation-required",
                "Session has unresolved physical Connection custody",
            ));
        }
        let connection = format!("conn_{}", uuid::Uuid::new_v4());
        let identity = binding
            .audience
            .iter()
            .find(|(_, pid, _)| pid == &binding.participant_id)
            .ok_or_else(Error::storage)?
            .0
            .clone();
        self.require_unclaimed_name(&tx, &connection)?;
        if mounted {
            if super::ledger_name_taken(&tx, &connection)? {
                return Err(conflict());
            }
            use crate::transitions::private_execution::links::{self, Candidate, Link};
            let leg = Candidate {
                connection: connection.clone(),
                tenant: Some(tenant.clone()),
                credential: origin.credential.clone(),
                primary: primary.to_owned(),
                endpoint: policy.endpoint_id.clone(),
                revision: binding.endpoint_revision,
                device: binding.device_id.clone(),
                participant: binding.participant_id.clone(),
                epoch: binding.membership_epoch,
                audience: serde_json::to_string(&binding.audience).map_err(|_| Error::storage())?,
                offer: None,
                sip_policy: Some(serde_json::to_string(&policy).map_err(|_| Error::storage())?),
            };
            let pending = links::stage(self, &tx, origin.record_id(), Link::Candidate(leg))?;
            links::commit(tx, Some(pending))?;
            return Ok(SipConsultationReservation {
                origin: origin.clone(),
                connection,
                binding,
            });
        }
        tx.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state) VALUES(?1,?2,?3,?4,?5,?6,?7,1,'preparing')",params![connection,origin.request.session_id,binding.participant_id,binding.membership_epoch,identity,tenant,policy.endpoint_id]).map_err(|_|Error::storage())?;
        tx.execute("INSERT INTO sip_consultation_reservations VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![connection,origin.record,origin.credential,origin.digest,origin.runtime,primary,policy.endpoint_id,binding.endpoint_revision,binding.device_id,binding.participant_id,binding.membership_epoch,serde_json::to_string(&binding.audience).map_err(|_|Error::storage())?,serde_json::to_string(&policy).map_err(|_|Error::storage())?]).map_err(|_|Error::storage())?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(SipConsultationReservation {
            origin: origin.clone(),
            connection,
            binding,
        })
    }
    /// Current metadata validation only. No physical or signaling grant escapes.
    pub fn validate_sip_consultation_reservation(
        &self,
        reservation: &SipConsultationReservation,
    ) -> Result<()> {
        reservation.owner(self)?;
        let _held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                Ok(facts(self, &c, &reservation.origin, &reservation.binding.policy)?.1)
            },
        )?;
        let c = self.connection()?;
        reservation.current_parts(self, &c).map(|_| ())
    }
    /// Cleanup of this exact unused metadata reservation does not renew an ended
    /// execution credential. Any initialized call needs its own observed cleanup.
    pub fn retire_unused_sip_consultation_reservation(
        &self,
        reservation: &SipConsultationReservation,
    ) -> Result<()> {
        reservation.owner(self)?;
        let writer = self.acquire_authority(
            &[AuthorityScope::conversation(
                &reservation.origin.request.conversation_id,
                AuthorityMode::Write,
            )?],
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let mut c = self.connection_with_authority(&writer)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        if let Some(slot) = reservation.matched(&tx)? {
            // Any initialized child, even an ended call, must use that
            // child's own cleanup. A discarded, unused slot is idempotent.
            if slot.linked {
                return Err(Error::forbidden());
            }
            if slot.discarded {
                return Ok(());
            }
            use crate::transitions::private_execution::sip::{self, Action};
            return sip::commit(self, tx, reservation.origin.record_id(), Action::Discard);
        }
        let linked:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations i JOIN private_execution_operations o ON o.record_id=i.operation_record_id WHERE o.connection_id=?1)",[reservation.connection_id()],|r|r.get(0)).map_err(|_|Error::storage())?;
        if linked {
            return Err(Error::forbidden());
        }
        let state:String=tx.query_row("SELECT state FROM current_native_connections WHERE id=?1 AND generation=1 AND observed_runtime_id IS NULL AND readiness_json IS NULL",[reservation.connection_id()],|r|r.get(0)).map_err(|_|Error::forbidden())?;
        if !matches!(state.as_str(), "preparing" | "retired") {
            return Err(Error::forbidden());
        }
        tx.execute("UPDATE connections SET state='retired',revision=revision+1 WHERE id=?1 AND state='preparing'",[reservation.connection_id()]).map_err(|_|Error::storage())?;
        tx.commit().map_err(|_| Error::storage())
    }
}

#[cfg(test)]
impl SipConsultationReservation {
    pub(in crate::connection_control) fn altered_for_test(&self, field: &str, value: &str) -> Self {
        let mut other = self.clone();
        match field {
            "revision" => other.binding.endpoint_revision += 1,
            "epoch" => other.binding.membership_epoch += 1,
            "connection" => other.connection = value.into(),
            "runtime" => other.origin.runtime = value.into(),
            "session" => other.origin.request.session_id = value.into(),
            "endpoint" => other.binding.policy.endpoint_id = value.into(),
            "secret" => other.binding.policy.route_reference = value.into(),
            "route" => other.binding.policy.route_credential_id = value.into(),
            _ => panic!("unrecognized binding field"),
        }
        other
    }
}
