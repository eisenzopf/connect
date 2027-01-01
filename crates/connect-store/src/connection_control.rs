//! Durable local preparation. Native transport/negotiation commits follow this
//! immutable intent; a preparing row never proves media readiness.
use crate::cached_sql::CachedSql as _;
use crate::{Actor, Store};
use connect_protocol::{connection_control::*, membership::ContentKind, Error, Outcome, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
pub(crate) mod handoff_preparation;
pub(crate) mod preparation;
pub(crate) mod private_consultation;
pub(crate) mod sip_consultation;

fn conflict() -> Error {
    Error::new("conflict", "Connection intent or revision conflicts")
}
fn own(
    c: &Connection,
    actor: &Actor,
    r: &PrepareRequest,
) -> Result<connect_protocol::membership::MemberView> {
    let member = crate::audience::member(c, &actor.identity_id, &r.intent.conversation_id, true)?;
    if r.intent
        .by_participant
        .as_ref()
        .is_some_and(|p| p != &member.participant_id)
    {
        return Err(Error::forbidden());
    }
    Ok(member)
}
pub(crate) fn intent_resources(
    c: &Connection,
    actor: &Actor,
    intent: &OfferIntent,
) -> Result<Vec<String>> {
    let request = PrepareRequest::new(intent.clone(), "scope-only".into());
    resources(c, actor, &request)
}
pub(crate) fn resources(c: &Connection, actor: &Actor, r: &PrepareRequest) -> Result<Vec<String>> {
    let mut normalized = r.clone();
    normalized.normalize()?;
    actor.require("connection.offer")?;
    own(c, actor, r)?;
    let handoff_preparation = handoff_preparation::current(c, actor, &r.intent)?;
    if let Some(saved) =
        crate::operations::receipts::receipt(c, &actor.identity_id, &r.preparation_id)?
    {
        crate::operations::receipts::check_receipt_authority(c, actor, &saved, None)?;
        if saved.conversation_id.as_deref() != Some(r.intent.conversation_id.as_str()) {
            return Err(Error::forbidden());
        }
        return Ok(saved.resources);
    }
    let conversation =
        crate::conversations::authorized_conversation(c, actor, &r.intent.conversation_id)?;
    if conversation.closed {
        return Err(Error::forbidden());
    }
    crate::audience::require_original(
        c,
        actor,
        &r.intent.conversation_id,
        ContentKind::Session,
        &r.intent.session_id,
    )?;
    if handoff_preparation {
        return Ok(vec![actor.identity_id.clone()]);
    }
    if let Some(context) = private_consultation::context(
        c,
        &r.intent,
        (r.endpoint_id != "scope-only").then_some(r.endpoint_id.as_str()),
    )? {
        if !context
            .audience
            .iter()
            .any(|(id, _, _)| id == &actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        return Ok(context.audience.into_iter().map(|(id, _, _)| id).collect());
    }
    // A history share never authorizes a new Connection. Preserve the
    // original active audience, including its stable identity ordering.
    let ids = crate::audience::session_runtime(c)?
        .memberships
        .original_identities(&r.intent.conversation_id, &r.intent.session_id)?
        .ok_or_else(Error::forbidden)?;
    if ids.is_empty() || ids.len() > 256 {
        return Err(Error::new(
            "capacity-exceeded",
            "Session audience exceeds Connection bound",
        ));
    }
    Ok(ids.into_iter().collect())
}
/// What the Session itself does not carry is unsupported whoever asks. What
/// only this caller lacks, by a verified endpoint capability or by what the
/// Participant accepted, is a matter of rights and answered "forbidden".
pub(crate) fn check_profile(
    intent: &OfferIntent,
    session: &connect_protocol::session_control::SessionView,
    endpoint_caps: &[String],
    accepted: &Value,
) -> Result<()> {
    for stream in intent.offer["streams_offered"]
        .as_array()
        .ok_or_else(Error::storage)?
    {
        let kind = stream["kind"].as_str().ok_or_else(Error::storage)?;
        if !session.media.iter().any(|m| m == kind) {
            return Err(Error::new(
                "unsupported-media-profile",
                "Connection media is outside the accepted profile",
            ));
        }
        if !endpoint_caps.iter().any(|m| m == kind) {
            return Err(Error::forbidden());
        }
        let allowed = accepted
            .get(kind)
            .and_then(Value::as_array)
            .ok_or_else(Error::forbidden)?;
        let offered = session
            .capabilities_offer
            .as_ref()
            .and_then(|c| c.get(kind))
            .and_then(Value::as_array)
            .ok_or_else(Error::forbidden)?;
        let codecs = stream["codec_preferences"]
            .as_array()
            .ok_or_else(Error::storage)?;
        let carried = |by: &[Value], codec: &Value| {
            if kind == "data" {
                codec
                    .as_str()
                    .is_some_and(|name| matches!(name, "text" | "json" | "binary"))
                    && by.iter().any(|v| v == "reliable-ordered")
            } else {
                by.contains(codec)
            }
        };
        if !codecs.iter().any(|codec| carried(offered, codec)) {
            return Err(Error::new(
                "unsupported-media-profile",
                "Session offers none of these codecs",
            ));
        }
        if !codecs
            .iter()
            .any(|codec| carried(offered, codec) && carried(allowed, codec))
        {
            return Err(Error::forbidden());
        }
    }
    Ok(())
}

/// Transitional public namespace shared with unswitched preparations.
/// The caller holds the exact Connection scope through acceptance.
pub(crate) fn ledger_name_taken(c: &Connection, id: &str) -> Result<bool> {
    if preparation::get(c, id)?.is_some() {
        return Ok(true);
    }
    if let Some(names) = crate::operations::application::history::installed(c)? {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        return Ok(names.prior_connection(id)
            || crate::transitions::private_execution::sip::reservation::name_taken(&owner, id)?);
    }
    c.query_row_cached("SELECT EXISTS(SELECT 1 FROM connections WHERE id=?1 UNION ALL SELECT 1 FROM native_replacements WHERE candidate_connection_id=?1)", [id], |row| row.get(0))
        .map_err(|_| Error::storage())
}

impl Store {
    /// A transitional adapter must check this while holding its original
    /// write transaction. A subscriber or End does not reserve another name.
    pub(crate) fn require_unclaimed_name(&self, _c: &Connection, id: &str) -> Result<()> {
        if let Some(owner) = self.runtime_ownership.permit(&self.path)? {
            if let Some(installed) = owner.session_writer.get() {
                let durable = installed.durable.upgrade().ok_or_else(Error::storage)?;
                if durable
                    .device_name_taken(id)
                    .map_err(|_| Error::storage())?
                    || durable
                        .store_offer_name_taken(id)
                        .map_err(|_| Error::storage())?
                {
                    return Err(conflict());
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn apply(
    c: &Connection,
    actor: &Actor,
    r: &PrepareRequest,
    store: &Store,
) -> Result<Outcome> {
    let (member, tenant, recipients, revision) = validate(c, actor, r, store)?;
    persist_legacy(c, actor, r, member, tenant, recipients, revision)
}

/// Count native, imported physical and initial telephone slots once each.
pub(crate) fn occupied_connections(c: &Connection) -> Result<usize> {
    let names = crate::operations::application::history::installed(c)?;
    let session = if names.is_some() {
        crate::authority_facts::active_owner(c)
            .ok_or_else(Error::forbidden)?
            .session_offers
            .occupied()
    } else {
        0
    };
    let prepared = if names.is_some() {
        let native = crate::transitions::native_command::occupied_preparations(c)?;
        let sip = crate::transitions::private_execution::sip::reservation::occupied(c)?;
        native.checked_add(sip).ok_or_else(Error::storage)?
    } else {
        c.query_row_cached("SELECT COUNT(*) FROM current_native_connections WHERE state NOT IN ('retired','failed','interrupted')", [], |row| row.get(0))
            .map_err(|_| Error::storage())?
    };
    session.checked_add(prepared).ok_or_else(Error::storage)
}

fn validate(
    c: &Connection,
    actor: &Actor,
    r: &PrepareRequest,
    store: &Store,
) -> Result<(
    connect_protocol::membership::MemberView,
    String,
    Vec<String>,
    u64,
)> {
    let member = own(c, actor, r)?;
    handoff_preparation::current(c, actor, &r.intent)?;
    private_consultation::current(store, c, &r.intent, Some(&r.endpoint_id))?;
    store.require_unclaimed_name(c, &r.intent.connection_id)?;
    let exists = ledger_name_taken(c, &r.intent.connection_id)?;
    if exists
        || r.intent
            .expected_revision
            .is_some_and(|revision| revision != 0)
    {
        return Err(conflict());
    }
    let session = crate::session_control::view(c, &r.intent.conversation_id, &r.intent.session_id)?;
    if !matches!(session.state.as_str(), "accepted" | "ready" | "active") {
        return Err(Error::new(
            "not-ready",
            "Session has not accepted its media intent",
        ));
    }
    let appearance = crate::runtime_membership::adapters::require(
        c,
        &r.intent.session_id,
        &member.participant_id,
        member.membership_epoch,
    )?;
    let accepted = appearance.accepted.ok_or_else(Error::forbidden)?;
    let transport = r.intent.endpoint_transport()?;
    let (tenant, endpoint_caps) = if let Some(endpoint) = preparation::endpoint(c, &r.endpoint_id)?
    {
        if endpoint.device.identity != actor.identity_id
            || endpoint.transport.as_str() != transport.as_str()
        {
            return Err(Error::forbidden());
        }
        (endpoint.device.tenant, endpoint.capabilities)
    } else {
        let endpoint:Option<(String,String)>=c.query_row_cached("SELECT e.tenant_id,e.capabilities_json FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.transport=?3 AND e.verification_state='verified'", params![r.endpoint_id,actor.identity_id,transport.as_str()],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(|_|Error::storage())?;
        let (tenant, endpoint_caps) = endpoint.ok_or_else(Error::forbidden)?;
        let endpoint_caps: Vec<String> =
            serde_json::from_str(&endpoint_caps).map_err(|_| Error::storage())?;

        (tenant, endpoint_caps)
    };
    check_profile(&r.intent, &session, &endpoint_caps, &accepted)?;
    if occupied_connections(c)? >= store.limits.connections {
        return Err(Error::new(
            "capacity-exceeded",
            "Connection capacity exhausted",
        ));
    }
    let recipients = resources(c, actor, r)?;
    if recipients.iter().any(|id| !actor.permits_recipient(id)) {
        return Err(Error::forbidden());
    }
    if !crate::tasks::budget::journal(c, store.limits.journal_events, recipients.len() as u64)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Connection journal capacity exhausted",
        ));
    }
    crate::runtime_membership::adapters::permit_offer(
        c,
        &r.intent.conversation_id,
        &r.intent.session_id,
    )?;
    Ok((member, tenant, recipients, session.revision))
}

fn persist_legacy(
    c: &Connection,
    actor: &Actor,
    r: &PrepareRequest,
    member: connect_protocol::membership::MemberView,
    tenant: String,
    recipients: Vec<String>,
    revision: u64,
) -> Result<Outcome> {
    c.execute_cached("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state) VALUES(?1,?2,?3,?4,?5,?6,?7,1,'preparing')", params![r.intent.connection_id,r.intent.session_id,member.participant_id,member.membership_epoch,actor.identity_id,tenant,r.endpoint_id]).map_err(|_|Error::storage())?;
    c.execute_cached(
        "INSERT INTO connection_offers VALUES(?1,?2,?3,?4,?5,?6)",
        params![
            r.intent.connection_id,
            format!("conn_{}", uuid::Uuid::new_v4().simple()),
            r.intent.operation_id,
            actor.credential_id,
            crate::provisioning::canonical_json(&crate::protected_sdp::stored_offer(
                c,
                &actor.identity_id,
                &r.intent,
            )?)?,
            crate::now()
        ],
    )
    .map_err(|_| Error::storage())?;
    let value = PreparedConnection {
        connection_id: r.intent.connection_id.clone(),
        conversation_id: r.intent.conversation_id.clone(),
        session_id: r.intent.session_id.clone(),
        participant_id: member.participant_id,
        membership_epoch: member.membership_epoch,
        endpoint_id: r.endpoint_id.clone(),
        generation: 1,
        revision: 0,
        state: "preparing".into(),
    };
    crate::events::session_journal::SessionJournal {
        conversation: &r.intent.conversation_id,
        kind: "connection_preparing",
        revision,
        data: json!({"source_kind":"session","source_id":r.intent.session_id,"session_id":r.intent.session_id,"connection_id":r.intent.connection_id,"participant_id":value.participant_id,"connection":value}),
        source: json!({"kind":"connect-connection-preparation","correlation_id":r.intent.connection_id}),
        record: None,
    }
    .append(
        c,
        recipients.iter().map(|id| (id.as_str(), None)),
        Some((&actor.identity_id, &r.preparation_id)),
    )?;
    Ok(Outcome::ConnectionPrepared(value))
}

impl Store {
    /// Exact signed preparation under the already-held native Device/key fence.
    /// Native endpoint selection is a trusted backend assertion, not a grant.
    pub fn prepare_connection_with_peer(
        &self,
        credential: &str,
        intent: OfferIntent,
        endpoint_id: String,
        proof: &crate::PeerAuthorityGuard,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        self.execute_runtime_composed(
            credential,
            &connect_protocol::Operation::ConnectionPrepare {
                request: PrepareRequest::new(intent.clone(), endpoint_id.clone()),
            },
            &crate::DiscoveryRuntime::default(),
            Some(Self::peer_scopes(proof)),
            Some(proof),
        )?;
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let id = PrepareRequest::new(intent, endpoint_id).preparation_id;
        let record = crate::transitions::current_control_record(&c, &actor, &id)?;
        self.require_peer_source(&c, proof, credential)?;
        Ok(record)
    }
}
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::TaskSessionHost;
