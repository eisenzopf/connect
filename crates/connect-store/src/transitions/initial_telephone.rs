//! Initial calls retain their caller invitation; no native/replacement proof is borrowed.
use super::*;
use crate::{
    AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, InstallationOwnership,
};
use connect_protocol::{membership::MemberView, session_control, Operation};
use serde::{Deserialize, Serialize};
use std::sync::Weak;
mod lifecycle;
mod media;
mod private;
pub use lifecycle::InitialTelephoneSignaling;
pub(super) use lifecycle::{cancel, recover_one};
pub use media::{
    InitialTelephoneAnswerCapture, InitialTelephoneAnswerRecorded, InitialTelephoneMediaOrigin,
    InitialTelephoneMediaRead, InitialTelephoneNativeRead, InitialTelephoneNativeSignalRead,
    InitialTelephoneReadyObservation, InitialTelephoneRuntimeObservation,
    InitialTelephoneSignalDirection, InitialTelephoneSignalRead, PrivateInitialTelephonePhase,
    PrivateInitialTelephoneRuntimeObservation,
};
#[cfg(test)]
mod tests;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitialTelephonePolicy {
    pub endpoint_id: String,
    pub endpoint_credential_id: String,
    pub route_credential_id: String,
    pub route_reference: String,
    pub sip_authority: String,
    pub timeout_seconds: u32,
    /// After a crash the server itself frees the space of a dial that nobody
    /// answered. Only for a trunk on which the operator ran the check in
    /// docs/developer/telephone-unanswered-release.md. Each dial keeps the
    /// value it was made with.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub release_unanswered: bool,
}
impl InitialTelephonePolicy {
    pub fn validate(&self) -> Result<()> {
        for value in [
            &self.endpoint_id,
            &self.endpoint_credential_id,
            &self.route_credential_id,
            &self.route_reference,
        ] {
            id(value)?;
        }
        if !(1..=30).contains(&self.timeout_seconds) {
            return Err(invalid());
        }
        let a = &self.sip_authority;
        let valid = if a.starts_with('[') {
            a.parse::<std::net::SocketAddr>()
                .is_ok_and(|a| a.port() != 0)
        } else {
            let (host, port) = a.split_once(':').map_or((a.as_str(), true), |(h, p)| {
                (h, p.parse::<u16>().is_ok_and(|p| p != 0))
            });
            port && host.len() <= 253
                && !host.is_empty()
                && host.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|v| v.is_ascii_lowercase() || v.is_ascii_digit() || v == b'-')
                })
        };
        if !valid {
            return Err(invalid());
        }
        Ok(())
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum InitialTelephoneParent {
    Invitation {
        record_id: String,
        request: session_control::Request,
    },
    Consultation {
        record_id: String,
        connection_id: String,
    },
}
impl InitialTelephoneParent {
    pub fn record_id(&self) -> &str {
        match self {
            Self::Invitation { record_id, .. } | Self::Consultation { record_id, .. } => record_id,
        }
    }
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitialTelephoneSource {
    pub parent: InitialTelephoneParent,
    pub conversation_id: String,
    pub session_id: String,
    pub caller: MemberView,
    pub target: MemberView,
    pub audience: Vec<MemberView>,
    pub endpoint_id: String,
    pub endpoint_revision: u64,
    pub device_id: String,
    pub device_kind: String,
    pub device_platform: String,
    pub address: String,
    pub destination: String,
    pub route_owner_id: String,
}
impl InitialTelephoneSource {
    pub fn is_private_candidate(&self) -> bool {
        matches!(self.parent, InitialTelephoneParent::Consultation { .. })
    }
    /// Whether the invitation that called this phone named this very member.
    pub(crate) fn invited(&self, member: &MemberView) -> bool {
        use crate::peer_authority::appearance;
        appearance(&self.caller, member)
            || self.audience.iter().any(|peer| appearance(peer, member))
    }
}
#[derive(Clone)]
pub struct InitialTelephoneOrigin {
    owner: Weak<InstallationOwnership>,
    runtime: String,
    credential: String,
    record: String,
    operation: String,
    connection: String,
    source: InitialTelephoneSource,
    policy: InitialTelephonePolicy,
    expires_at: i64,
    ring_limit: u32,
}
/// Once-only allocation custody, not a signaling or media grant.
pub struct InitialTelephoneAttempt {
    origin: InitialTelephoneOrigin,
    attempt: String,
}
/// One bounded current packet/allocation interval. Drop before a metadata writer.
pub struct InitialTelephoneRead {
    _guard: Arc<AuthorityGuardSet>,
    origin: InitialTelephoneOrigin,
    endpoint_actor: Actor,
    route_actor: Actor,
    expires_at: i64,
    binding: Option<(String, String)>,
    conversation_revision: u64,
}
macro_rules! redacted {($($t:ty),*)=>{$(impl std::fmt::Debug for $t {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{ f.write_str(concat!(stringify!($t),"(redacted)")) }})*};}
redacted!(
    InitialTelephonePolicy,
    InitialTelephoneParent,
    InitialTelephoneSource,
    InitialTelephoneOrigin,
    InitialTelephoneAttempt,
    InitialTelephoneRead
);
struct CurrentCall {
    actors: (Actor, Actor, i64),
    required: Vec<AuthorityScope>,
    allocation: lifecycle::Allocation,
}

impl InitialTelephoneOrigin {
    pub fn record_id(&self) -> &str {
        &self.record
    }
    pub fn operation_id(&self) -> &str {
        &self.operation
    }
    pub fn connection_id(&self) -> &str {
        &self.connection
    }
    pub fn source(&self) -> &InitialTelephoneSource {
        &self.source
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    /// The seconds that this call's first INVITE states in `Expires`. The number
    /// is fixed here, before anything is allocated or sent.
    pub fn ring_limit(&self) -> u32 {
        self.ring_limit
    }
    fn lifetime(&self, store: &Store) -> Result<()> {
        let owner = store.require_runtime_owner()?;
        if self.runtime != store.runtime_epoch()
            || !owner.current()
            || !self
                .owner
                .upgrade()
                .is_some_and(|old| Arc::ptr_eq(&old, &owner))
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn current(&self, store: &Store, c: &Connection) -> Result<(Actor, Actor, i64)> {
        self.current_with_scopes(store, c).map(|(actors, _)| actors)
    }
    fn current_with_scopes(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<((Actor, Actor, i64), Vec<AuthorityScope>)> {
        self.inspect(store, c, None).map(|v| (v.actors, v.required))
    }
    fn inspect(&self, store: &Store, c: &Connection, attempt: Option<&str>) -> Result<CurrentCall> {
        self.lifetime(store)?;
        let ((source, ep, route, expires), required) = match &self.source.parent {
            InitialTelephoneParent::Invitation { request, .. } => (
                source(
                    store,
                    c,
                    &actor_from_connection(c, &self.credential)?,
                    request,
                    &self.source.target.participant_id,
                    &self.policy,
                )?,
                Vec::new(),
            ),
            InitialTelephoneParent::Consultation { connection_id, .. } => {
                private::source(store, c, &self.credential, connection_id, &self.policy)?
            }
        };
        if source != self.source || crate::now() >= self.expires_at {
            return Err(Error::forbidden());
        }
        Ok(CurrentCall {
            actors: (ep, route, expires.min(self.expires_at)),
            required,
            allocation: lifecycle::allocation(c, store, self, attempt)?,
        })
    }
}
impl InitialTelephoneAttempt {
    pub fn origin(&self) -> &InitialTelephoneOrigin {
        &self.origin
    }
}
impl InitialTelephoneRead {
    pub fn conversation_revision(&self) -> u64 {
        self.conversation_revision
    }
    pub fn current(&self) -> bool {
        crate::now() < self.expires_at && self.origin.owner.upgrade().is_some_and(|o| o.current())
    }
    pub fn source(&self) -> &InitialTelephoneSource {
        &self.origin.source
    }
    pub fn endpoint_actor(&self) -> &Actor {
        &self.endpoint_actor
    }
    pub fn route_actor(&self) -> &Actor {
        &self.route_actor
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
    pub fn runtime_connection_id(&self) -> Option<&str> {
        self.binding.as_ref().map(|b| b.0.as_str())
    }
    pub fn sip_call_id(&self) -> Option<&str> {
        self.binding.as_ref().map(|b| b.1.as_str())
    }
}
fn source(
    store: &Store,
    c: &Connection,
    caller: &Actor,
    request: &session_control::Request,
    target: &str,
    policy: &InitialTelephonePolicy,
) -> Result<(InitialTelephoneSource, Actor, Actor, i64)> {
    policy.validate()?;
    let mut normalized = request.clone();
    normalized.normalize()?;
    if &normalized != request {
        return Err(invalid());
    }
    let session_control::Action::Invite { medium, .. } = &request.action else {
        return Err(Error::forbidden());
    };
    if !session_control::media(medium)?.iter().any(|v| v == "audio") {
        return Err(Error::forbidden());
    }
    let saved = crate::runtime_membership::invitation(c, caller, request, Some(target))?;
    let parent = saved.record_id.clone();
    let own = crate::audience::member(c, &caller.identity_id, &request.conversation_id, true)?;
    let target = crate::membership::journal::participant(c, &request.conversation_id, target)?;
    let identity = &target.identity_id;
    if target.identity_id == caller.identity_id || !saved.resources.contains(identity) {
        return Err(Error::forbidden());
    }
    crate::session_gateways::runtime::original(
        c,
        store,
        request,
        &target,
        policy,
        saved.gateway_digest.as_deref(),
    )?;
    let live = crate::runtime_membership::adapters::live(c, &request.session_id)?;
    if live.session.conversation_id != request.conversation_id
        || !matches!(
            live.session.state.as_str(),
            "invited" | "accepted" | "ready" | "active"
        )
        || !saved
            .targets
            .iter()
            .any(|(pid, epoch)| pid == &target.participant_id && *epoch == target.membership_epoch)
    {
        return Err(Error::forbidden());
    }
    let ep = actor_from_connection(c, &policy.endpoint_credential_id)?;
    let route = actor_from_connection(c, &policy.route_credential_id)?;
    ep.require("connection.offer")?;
    route.require("sip_dial")?;
    if authority::tenant(c, &ep)? != authority::tenant(c, caller)?
        || authority::tenant(c, &route)? != authority::tenant(c, caller)?
    {
        return Err(Error::forbidden());
    }
    if &ep.identity_id != identity {
        return Err(Error::forbidden());
    }
    let mut audience = vec![];
    for identity in &saved.resources {
        if !ep.permits_recipient(&identity) || !route.permits_recipient(&identity) {
            return Err(Error::forbidden());
        }
        audience.push(crate::audience::member(
            c,
            &identity,
            &request.conversation_id,
            true,
        )?);
    }
    audience.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
    crate::audience::require_original(
        c,
        &ep,
        &request.conversation_id,
        connect_protocol::membership::ContentKind::Session,
        &request.session_id,
    )?;
    let (revision, device, kind, platform, address, owner, secret, caps, transport): (
        u64,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        String,
    ) = if let Some(e) = crate::connection_control::preparation::endpoint(c, &policy.endpoint_id)? {
        if !e.verified()
            || &e.device.identity != identity
            || !matches!(e.transport.as_str(), "telephone" | "sip")
        {
            return Err(Error::forbidden());
        }
        (
            e.revision,
            e.device.spec.id,
            e.device.spec.kind,
            e.device.spec.platform,
            e.address,
            e.route_owner,
            e.secret_ref,
            serde_json::to_string(&e.capabilities).map_err(|_| Error::storage())?,
            e.transport.as_str().to_owned(),
        )
    } else {
        c.query_row("SELECT e.revision,e.device_id,d.kind,d.platform,e.address,e.route_owner_id,e.secret_ref,e.capabilities_json,e.transport FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.verification_state='verified' AND e.transport IN ('telephone','sip')",params![policy.endpoint_id,identity],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).map_err(|_|Error::forbidden())?
    };
    let capabilities: Vec<String> = serde_json::from_str(&caps).map_err(|_| Error::storage())?;
    if owner != route.identity_id
        || secret.as_deref() != Some(&policy.route_reference)
        || !capabilities.iter().any(|v| v == "audio")
    {
        return Err(Error::forbidden());
    }
    let expires = caller.expires_at.min(ep.expires_at).min(route.expires_at);
    Ok((
        InitialTelephoneSource {
            parent: InitialTelephoneParent::Invitation {
                record_id: parent,
                request: request.clone(),
            },
            conversation_id: request.conversation_id.clone(),
            session_id: request.session_id.clone(),
            caller: own,
            target,
            audience,
            endpoint_id: policy.endpoint_id.clone(),
            endpoint_revision: revision,
            device_id: device,
            device_kind: kind,
            device_platform: platform,
            destination: crate::session_gateways::destination(&transport, &address, policy)?,
            address,
            route_owner_id: owner,
        },
        ep,
        route,
        expires,
    ))
}
fn scopes(source: &InitialTelephoneSource, write: bool) -> Result<Vec<AuthorityScope>> {
    let mode = if write {
        AuthorityMode::Write
    } else {
        AuthorityMode::Read
    };
    let mut result = vec![
        AuthorityScope::identity(&source.caller.identity_id, mode)?,
        AuthorityScope::conversation(&source.conversation_id, mode)?,
        AuthorityScope::identity(&source.route_owner_id, AuthorityMode::Read)?,
    ];
    for m in &source.audience {
        result.push(AuthorityScope::identity(
            &m.identity_id,
            AuthorityMode::Read,
        )?);
    }
    Ok(result)
}
pub(super) fn read(c: &Connection, actor: &Actor, row: &rows::Saved) -> Result<()> {
    if let Some(call) = super::private_execution::sip::call(c, &row.record.record_id)? {
        let source = &call.start.source;
        return match &source.parent {
            InitialTelephoneParent::Consultation { record_id, .. } => {
                authority::read(c, actor, &rows::by_record(c, record_id)?)
            }
            InitialTelephoneParent::Invitation { record_id, request } => {
                require_invitation(c, actor, request, &source.target.participant_id, record_id)
            }
        };
    }
    let (parent, kind):(String,String)=c.query_row("SELECT parent_record_id,parent_kind FROM issued_initial_telephone_operations WHERE operation_record_id=?1",[&row.record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|Error::storage())?;
    if kind == "consultation" {
        return authority::read(c, actor, &rows::by_record(c, &parent)?);
    }
    let raw: String = crate::authority_facts::one(
        c,
        "SELECT source_json FROM issued_initial_telephone_operations WHERE operation_record_id=?1",
        params![row.record.record_id],
        |r| r.get(0),
    )?;
    let source: InitialTelephoneSource =
        serde_json::from_str(&raw).map_err(|_| Error::storage())?;
    let InitialTelephoneParent::Invitation { request, .. } = &source.parent else {
        return Err(Error::forbidden());
    };
    require_invitation(c, actor, request, &source.target.participant_id, &parent)
}

fn require_invitation(
    c: &Connection,
    actor: &Actor,
    request: &session_control::Request,
    target: &str,
    parent: &str,
) -> Result<()> {
    let saved = crate::runtime_membership::invitation(c, actor, request, Some(target))?;
    if saved.record_id != parent {
        return Err(Error::forbidden());
    }
    Ok(())
}
impl Store {
    /// Derive a private child operation from the exact successful caller invite.
    /// Reserves Store capacity only; no endpoint acceptance or IO is inferred.
    pub fn prepare_initial_telephone(
        &self,
        credential: &str,
        mut request: session_control::Request,
        target: &str,
        policy: InitialTelephonePolicy,
    ) -> Result<InitialTelephoneOrigin> {
        request.normalize()?;
        let required = {
            let c = self.connection()?;
            let actor = actor_from_connection(&c, credential)?;
            scopes(
                &source(self, &c, &actor, &request, target, &policy)?.0,
                true,
            )?
        };
        self.make_room_for_call(&request.session_id)?;
        let guard = self.acquire_authority(
            &required,
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        let (source, _, _, expiry) = source(self, &tx, &actor, &request, target, &policy)?;
        if !self.authority_covers(&guard, &scopes(&source, true)?) {
            return Err(Error::forbidden());
        }
        let (hash, json) =
            digest(&serde_json::json!({"parent":source.parent,"target":target,"policy":policy}))?;
        let operation = format!(
            "tinit_{}",
            hex::encode(Sha256::digest(format!(
                "{}\0{}",
                source.parent.record_id(),
                target
            )))
        );
        let tenant = authority::tenant(&tx, &actor)?;
        // The exact parent invitation and current grants have already been
        // checked under this guard. A replay reuses the original binding and
        // deadline even if the transport attempt has since ended.
        use super::private_execution::sip;
        if let Some(record) = sip::find(&tx, &tenant, &actor.identity_id, &operation)? {
            let saved = sip::call(&tx, &record)?.ok_or_else(Error::storage)?;
            if saved.start.digest != hash || saved.start.operation != operation {
                return Err(conflict());
            }
            if saved.start.credential != credential
                || saved.start.source.parent != source.parent
                || saved.start.source.target.participant_id != target
                || saved.start.policy != policy
                || saved.root != record
            {
                return Err(Error::forbidden());
            }
            let owner = self.require_runtime_owner()?;
            tx.commit().map_err(|_| Error::storage())?;
            return Ok(InitialTelephoneOrigin {
                owner: Arc::downgrade(&owner),
                runtime: self.runtime_epoch().into(),
                credential: credential.into(),
                record,
                operation,
                connection: saved.connection,
                source: saved.start.source.clone(),
                policy,
                expires_at: saved.start.expires,
                ring_limit: crate::ringing::ring_limit_until(saved.start.expires),
            });
        }
        let record = if let Some(row) = rows::find(&tx, &tenant, &actor.identity_id, &operation)? {
            if !row.initial_telephone || row.digest != hash {
                return Err(conflict());
            }
            read(&tx, &actor, &row)?;
            row.record.record_id
        } else {
            if super::provider_sessions::journal::reserved(&tx, source.parent.record_id(), target)?
            {
                return Err(conflict());
            }
            capacity(&tx, self, 2)?;
            let used = super::native_command::initial_telephone_slots(&tx)?;
            if used >= self.limits.connections {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Initial telephone Connection capacity exhausted",
                ));
            }
            if super::private_execution::sip::session_unknown(&tx, &request.session_id)? {
                return Err(Error::new(
                    "reconciliation-required",
                    "Session has unresolved physical Connection custody",
                ));
            }
            let record = format!("opr_{}", uuid::Uuid::new_v4());
            let connection = format!("conn_{}", uuid::Uuid::new_v4());
            let expires = (crate::now() + i64::from(policy.timeout_seconds)).min(expiry);
            let ring_limit = crate::ringing::ring_limit_until(expires);
            self.require_unclaimed_name(&tx, &connection)?;
            if crate::runtime_membership::topology::attempts::installed(&tx) {
                use crate::transitions::private_execution::sip::{Action, Start};
                let start = Start::new(
                    &tx,
                    source.clone(),
                    policy.clone(),
                    credential.to_owned(),
                    operation.clone(),
                    record.clone(),
                    hash,
                    json,
                    expires,
                    self.transition_runtime.as_str().to_owned(),
                )?
                .dialled_by(self, ring_limit)
                .on_invitation(
                    &tx,
                    connection.clone(),
                    tenant,
                    self.runtime_epoch().to_owned(),
                )?;
                sip::commit(self, tx, &record, Action::Prepare(Box::new(start)))?;
                return Ok(InitialTelephoneOrigin {
                    owner: Arc::downgrade(&self.require_runtime_owner()?),
                    runtime: self.runtime_epoch().into(),
                    credential: credential.to_owned(),
                    record,
                    operation,
                    connection,
                    source,
                    policy,
                    expires_at: expires,
                    ring_limit,
                });
            }
            tx.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state) VALUES(?1,?2,?3,?4,?5,?6,?7,1,'preparing')",params![connection,request.session_id,target,source.target.membership_epoch,source.target.identity_id,tenant,policy.endpoint_id]).map_err(|_|Error::storage())?;
            crate::operations::namespace::insert!(
                tx,
                "digest,command_type,conversation_id,session_id,connection_id,intent_json,state,created_at,updated_at,expires_at,ledger_version",
                "?5,'connection.offer',?6,?7,?8,?9,'accepted',?10,?10,?11,1",
                params![record,tenant,actor.identity_id,operation,hash,request.conversation_id,request.session_id,connection,json,crate::now(),expires],
            )?;
            let source_json = serde_json::to_string(&source).map_err(|_| Error::storage())?;
            let policy_json = serde_json::to_string(&policy).map_err(|_| Error::storage())?;
            tx.execute("INSERT INTO initial_telephone_operations(operation_record_id,parent_record_id,parent_kind,caller_credential_id,target_participant_id,endpoint_id,source_json,policy_json) VALUES(?1,?2,'invitation',?3,?4,?5,?6,?7)",params![record,source.parent.record_id(),credential,target,policy.endpoint_id,source_json,policy_json]).map_err(|_|Error::storage())?;
            for m in &source.audience {
                tx.execute(
                    "INSERT INTO operation_members VALUES(?1,?2,?3,?4)",
                    params![record, m.participant_id, m.identity_id, m.membership_epoch],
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
        let (original_credential,original_source,original_policy):(String,String,String)=tx.query_row("SELECT caller_credential_id,source_json,policy_json FROM issued_initial_telephone_operations WHERE operation_record_id=?1",[&record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(|_|Error::storage())?;
        if original_credential != credential {
            return Err(Error::forbidden());
        }
        let row = rows::by_record(&tx, &record)?;
        let owner = self.require_runtime_owner()?;
        let expires_at = row.record.expires_at.ok_or_else(Error::storage)?;
        let origin = InitialTelephoneOrigin {
            owner: Arc::downgrade(&owner),
            runtime: self.runtime_epoch().into(),
            credential: credential.into(),
            record,
            operation,
            connection: row.record.connection_id.ok_or_else(Error::storage)?,
            source: serde_json::from_str(&original_source).map_err(|_| Error::storage())?,
            policy: serde_json::from_str(&original_policy).map_err(|_| Error::storage())?,
            expires_at,
            ring_limit: crate::ringing::ring_limit_until(expires_at),
        };
        actor_from_connection(&tx, credential)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(origin)
    }
}
