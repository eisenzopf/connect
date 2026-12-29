//! Source planning only: no selector resolution, route mutation or media grant.
use super::*;
use connect_protocol::{connection_control::OfferIntent, native_streams::Intent};
mod ice;
pub use ice::NativeIceOrigin;

/// Backend facts under this exact command's retained original source readers.
/// An existing native route and its real physical owner must still be checked
/// by the installed service/engine before any control effect is attempted.
pub struct NativeStreamProjection {
    pub parent_record_id: String,
    pub parent_operation_id: String,
    pub stream_revision: u64,
    pub connection: PeerConnectionProjection,
}
pub(super) fn projection(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    device: &str,
    key: &str,
    intent: &Intent,
) -> Result<(NativeStreamProjection, Vec<String>)> {
    intent.validate()?;
    project_validated(store, c, actor, device, key, intent)
}

pub(super) fn project_validated(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    device: &str,
    key: &str,
    intent: &Intent,
) -> Result<(NativeStreamProjection, Vec<String>)> {
    actor.require(intent.command.required_scope())?;
    let signal = intent.command == connect_protocol::native_streams::Command::Dtmf;
    if !signal {
        actor.require("connection.offer")?;
    }
    let member = crate::audience::member(c, &actor.identity_id, &intent.conversation_id, true)?;
    if intent
        .by_participant
        .as_ref()
        .is_some_and(|pid| pid != &member.participant_id)
    {
        return Err(Error::forbidden());
    }
    if intent.is_ice_restart()
        || (intent.command == connect_protocol::native_streams::Command::Data
            && crate::operations::application::installed(c).is_some())
    {
        if let Some(origin) = store
            .session_origins(&intent.conversation_id, &intent.session_id)?
            .into_iter()
            .find(|o| o.connection_id() == intent.connection_id)
        {
            if origin.participant_id() != member.participant_id
                || origin.membership_epoch() != member.membership_epoch
            {
                return Err(Error::forbidden());
            }
            let source = origin.session_signal_projection(store, actor, device, key)?;
            let (resources, _) = source
                .connection
                .session_lifetime
                .ice_parent()?
                .ok_or_else(Error::forbidden)?;
            if resources.iter().any(|id| !actor.permits_recipient(id)) {
                return Err(Error::forbidden());
            }
            return Ok((source, resources));
        }
    }
    if signal {
        let origin = store
            .session_signal_origins(&intent.conversation_id, &intent.session_id)?
            .into_iter()
            .find(|origin| origin.connection_id() == intent.connection_id)
            .ok_or_else(Error::forbidden)?;
        if origin.participant_id() != member.participant_id
            || origin.membership_epoch() != member.membership_epoch
        {
            return Err(Error::forbidden());
        }
        return Ok((
            origin.session_dtmf_projection(store, actor, device, key)?,
            vec![],
        ));
    }
    struct Parent {
        record: String,
        operation: String,
        offer: String,
        expected: Option<u64>,
        endpoint: String,
        resources: String,
        revision: u64,
    }
    let row = if let Some(parent) = crate::transitions::native_command::parent::stream(
        c, store, actor, &member, device, key, intent,
    )? {
        Parent {
            record: parent.record,
            operation: parent.operation,
            offer: parent.offer,
            expected: parent.expected,
            endpoint: parent.endpoint,
            resources: serde_json::to_string(&parent.resources).map_err(|_| Error::storage())?,
            revision: parent.revision,
        }
    } else {
        let row:Option<Parent>=c.query_row("SELECT o.record_id,o.operation_id,m.offer_json,o.expected_revision,n.endpoint_id,n.resources_json,connect_observed_stream_v1(v.id,v.generation,v.observed_runtime_id,json_extract(v.readiness_json,'$.stream_revision')) FROM current_native_sources n JOIN current_native_sources o ON o.record_id=n.operation_record_id JOIN current_native_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id JOIN current_native_connections v ON v.id=o.connection_id JOIN current_native_offers m ON m.connection_id=v.id AND m.operation_id=o.operation_id JOIN current_native_lifetimes life ON life.operation_record_id=o.record_id AND life.connection_id=v.id WHERE o.owner_id=?1 AND o.conversation_id=?2 AND o.session_id=?3 AND o.connection_id=?4 AND o.state='completed' AND n.effect_started=1 AND e.state='confirmed' AND n.credential_id=?5 AND n.key_id=?6 AND n.device_id=?7 AND n.participant_id=?8 AND n.membership_epoch=?9 AND n.attempt_runtime=?10 AND n.source_expires_at>?11 AND v.generation=n.generation AND v.state IN ('ready','active') AND v.observed_runtime_id=?10 AND life.runtime_epoch=?10 AND life.generation=v.generation AND life.retired=0",params![actor.identity_id,intent.conversation_id,intent.session_id,intent.connection_id,actor.credential_id,key,device,member.participant_id,member.membership_epoch,store.runtime_epoch(),crate::now()],|r|Ok(Parent{record:r.get(0)?,operation:r.get(1)?,offer:r.get(2)?,expected:r.get(3)?,endpoint:r.get(4)?,resources:r.get(5)?,revision:r.get(6)?})).optional().map_err(|_|Error::storage())?;
        row.ok_or_else(Error::forbidden)?
    };
    let payload: serde_json::Value =
        serde_json::from_str(&row.offer).map_err(|_| Error::storage())?;
    let mut offer = OfferIntent {
        operation_id: row.operation.clone(),
        conversation_id: intent.conversation_id.clone(),
        session_id: intent.session_id.clone(),
        connection_id: intent.connection_id.clone(),
        expected_revision: row.expected,
        by_participant: payload["by_participant"].as_str().map(str::to_owned),
        offer: payload,
    };
    crate::protected_sdp::restore_offer(c, &actor.identity_id, &mut offer)?;
    offer.normalize()?;
    let resources: Vec<String> =
        serde_json::from_str(&row.resources).map_err(|_| Error::storage())?;
    if row.revision == 0
        || row.revision > 9_007_199_254_740_991
        || (!signal && resources.iter().any(|id| !actor.permits_recipient(id)))
    {
        return Err(Error::forbidden());
    }
    let connection = super::connection_projection::current_projection(
        c,
        actor,
        &offer,
        &row.endpoint,
        device,
        store.runtime_epoch(),
        false,
    )?;
    if connection.connection.connection_id != intent.connection_id
        || connection.connection.session_id != intent.session_id
        || connection.connection.conversation_id != intent.conversation_id
    {
        return Err(Error::forbidden());
    }
    Ok((
        NativeStreamProjection {
            parent_record_id: row.record,
            parent_operation_id: row.operation,
            stream_revision: row.revision,
            connection,
        },
        resources,
    ))
}
pub(super) fn scopes(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    device: &str,
    key: &str,
    intent: &Intent,
) -> Result<Vec<AuthorityScope>> {
    scopes_for_admission(store, c, actor, device, key, intent, false)
}
pub(super) fn scopes_for_admission(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    device: &str,
    key: &str,
    intent: &Intent,
    recover_due: bool,
) -> Result<Vec<AuthorityScope>> {
    let mut scopes = command_scopes(store, c, actor, device, key, intent, recover_due)?;
    if intent.is_ice_restart()
        || intent.command == connect_protocol::native_streams::Command::Data
    {
        // The restart, and the sending of a message, read the media of their
        // connection under this admission. A connection that arrived by a
        // device move also depends on what the move was admitted with (its
        // record and the connections it was moved beside), which the command
        // itself does not name. Without them the message was accepted and its
        // sending then refused.
        let origins = store.session_origins(&intent.conversation_id, &intent.session_id)?;
        if let Some(admitted) = origins
            .iter()
            .find(|origin| origin.connection_id() == intent.connection_id)
            .and_then(|origin| origin.session_scopes())
        {
            scopes.extend(admitted.iter().cloned());
            return AuthorityScope::merged(&scopes);
        }
    }
    Ok(scopes)
}
fn command_scopes(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    device: &str,
    key: &str,
    intent: &Intent,
    recover_due: bool,
) -> Result<Vec<AuthorityScope>> {
    if intent.command == connect_protocol::native_streams::Command::Reconcile {
        return Err(Error::forbidden());
    }
    if let Some(retained) = retained_scopes_for_admission(store, c, actor, intent, recover_due)? {
        return Ok(retained);
    }
    let (source, resources) = projection(store, c, actor, device, key, intent)?;
    let data_recipients = if intent.command == connect_protocol::native_streams::Command::Data {
        super::native_data::recipients(c, actor, intent, &source)?
            .into_iter()
            .map(|p| p.identity_id)
            .collect()
    } else {
        Vec::new()
    };
    projected_scopes(store, c, actor, intent, resources, data_recipients)
}

pub(super) fn retained_scopes(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
) -> Result<Option<Vec<AuthorityScope>>> {
    retained_scopes_for_admission(store, c, actor, intent, false)
}
fn retained_scopes_for_admission(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
    recover_due: bool,
) -> Result<Option<Vec<AuthorityScope>>> {
    if store.ice_candidate(&intent.operation_id)? {
        if let Some(r) = store
            .ice_vault()?
            .ice
            .find(&actor.identity_id, &intent.operation_id)?
        {
            let b = &r.source.binding;
            intent.validate()?;
            if !intent.is_ice_restart()
                || b.connection != intent.connection_id
                || b.session != intent.session_id
                || b.conversation != intent.conversation_id
                || intent
                    .by_participant
                    .as_ref()
                    .is_some_and(|p| p != &r.source.participant)
            {
                return Err(Error::new(
                    "conflict",
                    "Operation belongs to another ICE request",
                ));
            }
            return r.authorize(c, actor).map(|(scopes, _)| Some(scopes));
        }
    }
    if intent.command == connect_protocol::native_streams::Command::Dtmf {
        intent.validate()?;
        let tenant = crate::transitions::authority::tenant(c, actor)?;
        let index = store.signals()?;
        let Some(receipt) = index.find(&tenant, &actor.identity_id, &intent.operation_id)? else {
            return Ok(None);
        };
        let scopes = receipt.authorize(c, actor)?;
        let writer = crate::transitions::native_streams::witness::writer(store)?;
        receipt.require_digest(&crate::transitions::native_streams::witness::signed(
            writer.ids(),
            &tenant,
            &actor.identity_id,
            intent,
        )?)?;
        return Ok(Some(scopes));
    }
    if let Some(mut retained) = crate::transitions::retained_native_stream_scopes(
        recover_due.then_some(store),
        c,
        actor,
        intent,
    )? {
        retained.extend(connection_dependencies(
            c,
            intent,
            store.limits.connections,
        )?);
        if intent.command == connect_protocol::native_streams::Command::Dtmf {
            retained.extend(dtmf_scene_scopes(store, c, intent)?);
        }
        if intent.quality_interval_ms().is_none()
            && matches!(
                intent.command,
                connect_protocol::native_streams::Command::Subscribe
                    | connect_protocol::native_streams::Command::Unsubscribe
                    | connect_protocol::native_streams::Command::Update
            )
        {
            retained.extend(store.telephone_scene_scopes(
                c,
                &intent.conversation_id,
                &intent.session_id,
            )?);
        }
        return AuthorityScope::merged(&retained).map(Some);
    }
    Ok(None)
}

pub(super) fn projected_scopes(
    store: &Store,
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
    resources: Vec<String>,
    data_recipients: Vec<String>,
) -> Result<Vec<AuthorityScope>> {
    let mut scopes = crate::authority_admission::conversation_scopes(
        c,
        &intent.conversation_id,
        AuthorityMode::Read,
    )?;
    if intent.is_ice_restart() {
        scopes.push(AuthorityScope::connection(
            &intent.connection_id,
            AuthorityMode::Read,
        )?);
    } else if intent.command == connect_protocol::native_streams::Command::Dtmf {
        let origins = store.session_signal_origins(&intent.conversation_id, &intent.session_id)?;
        if origins.len() > store.limits.connections {
            return Err(Error::forbidden());
        }
        for origin in origins {
            scopes.extend(store.native_signal_facts_at(c, &origin)?.1);
        }
        scopes.extend(dtmf_scene_scopes(store, c, intent)?);
    } else {
        scopes.extend(connection_dependencies(
            c,
            intent,
            store.limits.connections,
        )?);
    }
    scopes.push(AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Read,
    )?);
    for recipient in resources.into_iter().chain(data_recipients) {
        scopes.push(AuthorityScope::identity(&recipient, AuthorityMode::Read)?);
    }
    if !intent.is_ice_restart()
        && intent.quality_interval_ms().is_none()
        && matches!(
            intent.command,
            connect_protocol::native_streams::Command::Subscribe
                | connect_protocol::native_streams::Command::Unsubscribe
                | connect_protocol::native_streams::Command::Update
        )
    {
        scopes.extend(store.telephone_scene_scopes(
            c,
            &intent.conversation_id,
            &intent.session_id,
        )?);
    }
    AuthorityScope::merged(&scopes)
}
// Complete read coverage for later public/current pair capture under this
// exact command interval. This grants neither a source selector nor media IO.
fn connection_dependencies(
    c: &Connection,
    intent: &Intent,
    limit: usize,
) -> Result<Vec<AuthorityScope>> {
    crate::runtime_membership::adapters::ready(c, &intent.conversation_id, &intent.session_id)?;
    let mut statement = c.prepare(
        "SELECT c.id FROM current_native_connections c WHERE c.session_id=?1 AND c.state NOT IN ('retired','failed','interrupted') ORDER BY c.id LIMIT ?2"
    ).map_err(|_|Error::storage())?;
    let ids = statement
        .query_map(params![intent.session_id, limit.saturating_add(1)], |row| {
            row.get::<_, String>(0)
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    if ids.len() > limit {
        return Err(Error::new(
            "capacity-exceeded",
            "Native metadata scene exceeds Connection limit",
        ));
    }
    let mut scopes = ids
        .iter()
        .map(|id| AuthorityScope::connection(id, AuthorityMode::Read))
        .collect::<Result<Vec<_>>>()?;
    scopes.push(AuthorityScope::connection(
        &intent.connection_id,
        AuthorityMode::Read,
    )?);
    AuthorityScope::merged(&scopes)
}
fn dtmf_scene_scopes(
    store: &Store,
    c: &Connection,
    intent: &Intent,
) -> Result<Vec<AuthorityScope>> {
    crate::runtime_membership::adapters::ready(c, &intent.conversation_id, &intent.session_id)?;
    let ids = crate::runtime_membership::adapters::roster(c, &intent.session_id)?
        .into_iter()
        .map(|m| m.identity)
        .collect::<Vec<_>>();
    if ids.len() > 256 {
        return Err(Error::new(
            "capacity-exceeded",
            "DTMF scene exceeds its bounded profile",
        ));
    }
    let mut scopes = ids
        .iter()
        .map(|id| AuthorityScope::identity(id, AuthorityMode::Read))
        .collect::<Result<Vec<_>>>()?;
    scopes.extend(store.telephone_scene_scopes(c, &intent.conversation_id, &intent.session_id)?);
    // A member may have moved to a telephone inside the running Session. The
    // account behind it is named by that member's verified endpoint.
    if let Some(owner) = crate::operations::application::installed(c) {
        let limit = store.limits().connections;
        let mut accounts = std::collections::BTreeSet::new();
        for id in &ids {
            for endpoint in owner.resources.participant_endpoints(id, limit)? {
                if endpoint.verified() && endpoint.transport.as_str() == "telephone" {
                    accounts.insert(endpoint.route_owner);
                }
            }
        }
        if accounts.len() > limit {
            return Err(Error::new(
                "capacity-exceeded",
                "DTMF scene exceeds its bounded profile",
            ));
        }
        for id in &accounts {
            scopes.push(AuthorityScope::identity(id, AuthorityMode::Read)?);
        }
    }
    AuthorityScope::merged(&scopes)
}
impl Store {
    /// Early subscription diagnostics under the original command's complete
    /// readers. Receiver kinds are engine planning metadata, never an IO grant.
    /// Current protected media policy still resolves every actual source.
    pub fn validate_native_subscription_sources_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        receiver_kinds: &[String],
    ) -> Result<()> {
        let PeerCommand::NativeStream(wire) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if wire.command != connect_protocol::native_streams::Command::Subscribe {
            return Err(Error::forbidden());
        }
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let target = self.native_stream_projection_at(&c, &actor, proof)?;
        // Private compositions keep their established protected source policy.
        // This is an early ordinary-Session diagnostic, not a replacement grant.
        if target.connection.private_consultation.is_some() || target.connection.handoff_preparation
        {
            return Ok(());
        }
        let live = crate::runtime_membership::adapters::ready(
            &c,
            &wire.conversation_id,
            &wire.session_id,
        )?;
        let roster = crate::runtime_membership::adapters::roster(&c, &wire.session_id)?;
        for selector in wire.payload["subscriptions"]
            .as_array()
            .ok_or_else(Error::forbidden)?
        {
            let Some(participant) = selector["from_participant"].as_str() else {
                continue;
            };
            let source = roster
                .iter()
                .find(|m| m.participant == participant && live.session.state != "ready")
                .ok_or_else(|| Error::new("not-found", "Subscription source is unavailable"))?;
            let identity = source.identity.as_str();
            if !actor.permits_recipient(&identity)
                || !self.authority_covers(
                    &proof._scopes,
                    &[AuthorityScope::identity(&identity, AuthorityMode::Read)?],
                )
            {
                return Err(Error::forbidden());
            }
            let (Some(answer), Some(offer)) = (
                source.accepted.as_deref(),
                live.session.capabilities_offer.as_ref(),
            ) else {
                continue;
            };
            let allows = |kind: &String| {
                live.session.media.contains(kind)
                    && crate::session_control::supports(offer, answer, std::slice::from_ref(kind))
            };
            let compatible = match selector["kinds"].as_array() {
                Some(kinds) => kinds
                    .iter()
                    .all(|k| k.as_str().is_some_and(|k| allows(&k.to_owned()))),
                None => receiver_kinds.iter().any(allows),
            };
            if !compatible {
                return Err(Error::new(
                    "incompatible-capabilities",
                    "Subscription capabilities have no usable intersection",
                ));
            }
        }
        self.require_peer_source(&c, proof, credential)?;
        Ok(())
    }
    pub fn project_native_stream_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeStreamProjection> {
        let PeerCommand::NativeStream(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if intent.command == connect_protocol::native_streams::Command::Dtmf {
            self.require_peer_origin(proof, credential)?;
            let origin = proof
                ._owner
                .session_offers
                .lookup(&intent.session_id, &intent.connection_id)?
                .ok_or_else(Error::forbidden)?;
            return origin.held_signal_projection(self, proof, intent);
        }
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let (view, _) = projection(
            self,
            &c,
            &actor,
            &proof.request.device.id,
            &proof.request.key_id,
            intent,
        )?;
        let sources = scopes(
            self,
            &c,
            &actor,
            &proof.request.device.id,
            &proof.request.key_id,
            intent,
        )?;
        if !self.authority_covers(&proof._scopes, &sources) {
            return Err(Error::forbidden());
        }
        self.require_peer_source(&c, proof, credential)?;
        Ok(view)
    }
}

impl Store {
    pub(crate) fn native_stream_projection_at(
        &self,
        c: &Connection,
        actor: &crate::Actor,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeStreamProjection> {
        let PeerCommand::NativeStream(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        let (view, _) = projection(
            self,
            c,
            actor,
            &proof.request.device.id,
            &proof.request.key_id,
            intent,
        )?;
        let scopes = scopes(
            self,
            c,
            actor,
            &proof.request.device.id,
            &proof.request.key_id,
            intent,
        )?;
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        Ok(view)
    }
}

/// Current non-grant facts for a captured Data-only control. This repeats the
/// ordinary source/credential/member/recipient checks under the exact SQL Unit.
impl Store {
    pub(crate) fn native_stream_data_control_readers(
        &self,
        c: &Connection,
        credential: &str,
        key_id: &str,
        device_id: &str,
        intent: &Intent,
    ) -> Result<(NativeStreamProjection, Vec<AuthorityScope>, i64)> {
        let meta = crate::peer_credentials::credential_metadata(c, credential)?;
        // A key enrolled by the installed owner has no row in main.
        let algorithm = if let Some(owner) = crate::operations::application::installed(c) {
            owner
                .resources
                .signing(key_id)?
                .map(|key| key.algorithm.as_str().to_owned())
        } else {
            c.query_row(
                "SELECT algorithm FROM peer_signing_keys WHERE key_id=?1",
                [key_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| Error::storage())?
        }
        .ok_or_else(Error::forbidden)?;
        let key = crate::peer_credentials::peer_signing_key(
            c,
            credential,
            &meta.tenant_id,
            key_id,
            &algorithm,
        )?;
        if key.identity_id != meta.actor.identity_id || key.device_id != device_id {
            return Err(Error::forbidden());
        }
        let (source, _) = projection(self, c, &meta.actor, device_id, key_id, intent)?;
        let required = scopes(self, c, &meta.actor, device_id, key_id, intent)?;
        Ok((
            source,
            required,
            // credential_metadata already revalidates delegated consent:
            // its original request expiry equals this actor's expiry, bounded
            // by the current issuer. UserAuthorization is descriptive only.
            meta.actor.expires_at.min(key.expires_at),
        ))
    }
}

impl Store {
    pub(crate) fn signal_issuer(
        &self,
        c: &Connection,
        proof: &PeerAuthorityGuard,
        credential: &str,
    ) -> Result<CredentialMetadata> {
        let current = self.require_peer_binding(c, proof, credential)?;
        if current.actor.credential_id != proof.metadata.actor.credential_id
            || current.actor.identity_id != proof.metadata.actor.identity_id
            || current.tenant_id != proof.metadata.tenant_id
            || current.durable_keys != proof.metadata.durable_keys
        {
            return Err(Error::forbidden());
        }
        current.actor.require("dtmf.send")?;
        Ok(current)
    }
}
