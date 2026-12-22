//! Current physical metadata for the original private SIP call. This deliberately
//! does not inspect controller execution authority or issue a media/signal read:
//! pending selection and established private lifetimes validate their own rights.
use super::*;

impl Store {
    pub(crate) fn private_initial_sip_installed_facts(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
        peer: &crate::peer_authority::EstablishedSipPeer,
    ) -> Result<crate::sip_established::PhoneFacts> {
        use crate::sip_established::PhoneFacts;

        let (scopes, binding, _) = facts(self, c, origin)?;
        let expiry = binding["physical_expires_at"]
            .as_i64()
            .ok_or_else(Error::storage)?;
        let p = projection(c, origin, expiry)?;
        let s = origin.source();
        let native_identity = &peer.view.session.actor.identity_id;
        if peer.view.session.session.id != s.session_id
            || peer.view.session.session.conversation_id != s.conversation_id
            || !peer.actor.permits_recipient(&s.target.identity_id)
            || !p.endpoint_actor.permits_recipient(native_identity)
            || !p.route_actor.permits_recipient(native_identity)
            || !p.session.media.iter().any(|medium| medium == "audio")
        {
            return Err(Error::forbidden());
        }
        Ok(PhoneFacts {
            role: p.role,
            grant: p.grant,
            member: p.member,
            may_receive: p.endpoint_actor.permits("stream.subscribe"),
            expires_at: expiry,
            keys: PhoneFacts::capture_keys(
                c,
                origin.record_id(),
                origin.connection_id(),
                &s.conversation_id,
                &s.session_id,
                &s.target.participant_id,
                &s.target.identity_id,
                &s.endpoint_id,
                &s.device_id,
                origin.codec(),
                &[&p.endpoint_actor, &p.route_actor],
            )?,
            scopes,
        })
    }

    pub(crate) fn initial_telephone_private_current_facts(
        &self,
        c: &Connection,
        origin: &InitialTelephoneMediaOrigin,
    ) -> Result<(Vec<AuthorityScope>, Value, i64)> {
        use crate::connection_control::private_consultation::{registered_current, Purpose};
        let (mut scopes, binding, expires) = facts_for(self, c, origin, Purpose::CurrentMedia)?;
        let context = registered_current(
            self,
            c,
            origin.source().parent.record_id(),
            Purpose::CurrentMedia,
        )?;
        scopes.extend(context.scopes);
        Ok((
            AuthorityScope::merged(&scopes)?,
            binding,
            expires.min(context.expires_at),
        ))
    }
    /// Current packets require captured audience application or a sealed
    /// private lifetime. Quarantined admission and planning grant no packets.
    pub fn try_private_initial_telephone_media_read(
        &self,
        origin: Arc<InitialTelephoneMediaOrigin>,
    ) -> Result<InitialTelephoneMediaRead> {
        let required = {
            let c = self.try_connection()?;
            current_authority(self, &c, &origin)?.0
        };
        let interval = self.try_acquire_authority(&required)?;
        let c = self.try_connection()?;
        self.private_initial_telephone_media_in(&c, origin, interval, crate::now() + 5)
    }

    pub(crate) fn private_initial_telephone_media_in(
        &self,
        c: &Connection,
        origin: Arc<InitialTelephoneMediaOrigin>,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InitialTelephoneMediaRead> {
        self.initial_telephone_read_with_purpose(
            c,
            origin,
            interval,
            until,
            ProjectionPurpose::PrivateCurrent,
        )
    }

    /// Only a fresh return over this exact captured private candidate can grant
    /// its closure control view. It grants no public/private media receive edge.
    pub(crate) fn initial_telephone_return_in(
        &self,
        c: &Connection,
        origin: Arc<InitialTelephoneMediaOrigin>,
        returning: &crate::NativeConsultationReturnOrigin,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InitialTelephoneMediaRead> {
        let actor = returning.require(self, c)?;
        let (mut required, binding, expiry) = facts_for(
            self,
            c,
            &origin,
            crate::connection_control::private_consultation::Purpose::Presence,
        )?;
        let context: Value = match crate::transitions::private_execution::issued_return(c, returning.record_id())? {
            Some(issued) => {
                if issued.target.source != returning.consultation_record_id()
                    || issued.candidate != origin.connection_id()
                    || issued.runtime != self.runtime_epoch()
                    || binding["source_kind"] != "private-initial-sip"
                {
                    return Err(Error::forbidden());
                }
                serde_json::from_str(&issued.target.context)
            }
            None => {
                let context: String = c.query_row(
                    "SELECT r.context_selection_json FROM issued_native_returns r
                     JOIN consultation_candidate_bindings b ON b.operation_record_id=r.consultation_record_id
                     WHERE r.operation_record_id=?1 AND b.candidate_kind='sip' AND b.connection_id=?2",
                    params![returning.record_id(),origin.connection_id()], |r|r.get(0),
                ).optional().map_err(|_| Error::storage())?.ok_or_else(Error::forbidden)?;
                serde_json::from_str(&context)
            }
        }.map_err(|_| Error::storage())?;
        if origin.source().parent.record_id() != returning.consultation_record_id()
            || origin.source().conversation_id != returning.request().conversation_id
            || origin.source().session_id != returning.request().session_id
            || !context["private"]
                .as_array()
                .is_some_and(|p| p.contains(&binding))
        {
            return Err(Error::forbidden());
        }
        required.push(AuthorityScope::identity(
            &actor.identity_id,
            AuthorityMode::Read,
        )?);
        if !self.authority_covers(&interval, &required) {
            return Err(Error::forbidden());
        }
        self.initial_telephone_read_with_purpose(
            c,
            origin,
            interval,
            until
                .min(expiry)
                .min(actor.expires_at)
                .min(returning.request().expires_at),
            ProjectionPurpose::PrivateReturn,
        )
    }
    /// Only the complete consultation planner can supply this owned interval.
    /// The root is revalidated here; physical metadata alone cannot issue it.
    pub(crate) fn initial_telephone_consultation_in(
        &self,
        c: &Connection,
        origin: Arc<InitialTelephoneMediaOrigin>,
        root: &crate::NativeConsultationOrigin,
        interval: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<InitialTelephoneMediaRead> {
        if !origin.source().is_private_candidate()
            || origin.source().parent.record_id() != root.record_id()
            || origin.source().conversation_id != root.request().conversation_id
            || origin.source().session_id != root.request().session_id
        {
            return Err(Error::forbidden());
        }
        let (actor, mut required) = root.require(self, c)?;
        required.extend(facts(self, c, &origin)?.0);
        if !self.authority_covers(&interval, &required) {
            return Err(Error::forbidden());
        }
        self.initial_telephone_read_with_purpose(
            c,
            origin,
            interval,
            until.min(actor.expires_at).min(root.request().expires_at),
            ProjectionPurpose::PrivateSelection,
        )
    }
}

pub(super) fn selection_projection(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    until: i64,
) -> Result<InitialTelephoneProjection> {
    let (_, _, physical_expiry) = facts(store, c, origin)?;
    projection(c, origin, until.min(physical_expiry))
}

pub(super) fn return_projection(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    until: i64,
) -> Result<InitialTelephoneProjection> {
    let (_, _, expires) = facts_for(
        store,
        c,
        origin,
        crate::connection_control::private_consultation::Purpose::Presence,
    )?;
    projection(c, origin, until.min(expires))
}

pub(super) fn current_authority(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
) -> Result<(Vec<AuthorityScope>, i64)> {
    let (scopes, _, expires) = store.initial_telephone_private_current_facts(c, origin)?;
    Ok((scopes, expires))
}

pub(super) fn current_projection(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    until: i64,
) -> Result<InitialTelephoneProjection> {
    let (_, expires) = current_authority(store, c, origin)?;
    projection(c, origin, until.min(expires))
}

/// Signal context is distinct from admission and media selection. It requires
/// captured application or a sealed lifetime, never mere private readiness.
pub(super) fn signal_authority(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
) -> Result<(Vec<AuthorityScope>, i64)> {
    use crate::connection_control::private_consultation::{registered_current, Purpose};
    let (mut scopes, _, expires) = facts_for(store, c, origin, Purpose::Signal)?;
    let context = registered_current(
        store,
        c,
        origin.source().parent.record_id(),
        Purpose::Signal,
    )?;
    scopes.extend(context.scopes);
    Ok((
        AuthorityScope::merged(&scopes)?,
        expires.min(context.expires_at),
    ))
}

pub(super) fn signal_projection(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    until: i64,
) -> Result<InitialTelephoneProjection> {
    let (_, expires) = signal_authority(store, c, origin)?;
    projection(c, origin, until.min(expires))
}

fn projection(
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    expires: i64,
) -> Result<InitialTelephoneProjection> {
    let original = origin.signal.origin();
    let s = origin.source();
    let (appearance, grant) = crate::runtime_membership::adapters::granted(
        c,
        &s.session_id,
        &s.target.participant_id,
        s.target.membership_epoch,
    )?;
    if appearance.identity != s.target.identity_id {
        return Err(Error::forbidden());
    }
    let role = appearance.role;
    let revision =
        crate::runtime_membership::adapters::ready(c, &s.conversation_id, &s.session_id)?
            .conversation_revision;
    if expires <= crate::now() {
        return Err(Error::forbidden());
    }
    Ok(InitialTelephoneProjection {
        endpoint_actor: actor_from_connection(c, &original.policy.endpoint_credential_id)?,
        route_actor: actor_from_connection(c, &original.policy.route_credential_id)?,
        member: s.target.clone(),
        session: crate::session_control::view(c, &s.conversation_id, &s.session_id)?,
        role,
        grant,
        accepted: json!({"audio":[origin.codec]}),
        conversation_revision: revision,
        expires,
        connected: true,
    })
}

pub(super) fn facts(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
) -> Result<(Vec<AuthorityScope>, Value, i64)> {
    facts_for(
        store,
        c,
        origin,
        crate::connection_control::private_consultation::Purpose::Media,
    )
}
pub(super) fn facts_for(
    store: &Store,
    c: &Connection,
    origin: &InitialTelephoneMediaOrigin,
    purpose: crate::connection_control::private_consultation::Purpose,
) -> Result<(Vec<AuthorityScope>, Value, i64)> {
    let original = origin.signal.origin();
    original.lifetime(store)?;
    let s = origin.source();
    let InitialTelephoneParent::Consultation {
        record_id,
        connection_id,
    } = &s.parent
    else {
        return Err(Error::forbidden());
    };
    if connection_id != origin.connection_id() {
        return Err(Error::forbidden());
    }
    let mounted = crate::transitions::private_execution::sip::private_call(
        c,
        origin,
        &original.policy,
        &origin.observation,
        store.runtime_epoch(),
    )?;
    if !mounted {
        historical_lifetime(store, c, &origin.signal)?;
    }
    let endpoint = actor_from_connection(c, &original.policy.endpoint_credential_id)?;
    let route = actor_from_connection(c, &original.policy.route_credential_id)?;
    if purpose.media() {
        endpoint.require("connection.offer")?;
    }
    route.require("sip_dial")?;
    if endpoint.identity_id != s.target.identity_id || route.identity_id != s.route_owner_id {
        return Err(Error::forbidden());
    }
    let issued = crate::operations::application::installed(c)
        .map(|o| o.resources.endpoint(&s.endpoint_id))
        .transpose()?
        .flatten();
    if issued.as_ref().is_some_and(|e| {
        !e.verified()
            || e.revision != s.endpoint_revision
            || e.device.identity != s.target.identity_id
            || e.device.spec.id != s.device_id
            || e.secret_ref.as_deref() != Some(original.policy.route_reference.as_str())
            || e.route_owner != s.route_owner_id
            || !matches!(e.transport.as_str(), "sip" | "telephone")
    }) {
        return Err(Error::forbidden());
    }
    let valid = if mounted {
        issued.is_some() && endpoint.credential_id == original.policy.endpoint_credential_id
    } else {
        c.query_row(
        "SELECT EXISTS(SELECT 1 FROM issued_initial_telephone_operations n
         JOIN private_execution_operations child ON child.record_id=n.operation_record_id AND child.state='completed' AND child.cancel_requested=0
         JOIN private_execution_operations root ON root.record_id=n.parent_record_id AND root.command_type='session.consult'
         JOIN issued_sip_consultation_reservations reserved ON reserved.operation_record_id=root.record_id AND reserved.connection_id=child.connection_id
         JOIN issued_initial_telephone_answers a ON a.operation_record_id=n.operation_record_id
         JOIN issued_initial_telephone_private_acceptances own ON own.operation_record_id=n.operation_record_id
         JOIN issued_private_external_effects effect ON effect.id=n.effect_id AND effect.operation_record_id=child.record_id AND effect.state='confirmed'
         JOIN current_native_connections v ON v.id=child.connection_id AND v.session_id=child.session_id AND v.participant_id=own.participant_id AND v.membership_epoch=own.membership_epoch

         WHERE n.operation_record_id=?1 AND n.parent_kind='consultation' AND n.parent_record_id=?2
         AND child.connection_id=?3 AND child.conversation_id=?4 AND child.session_id=?5
         AND root.conversation_id=child.conversation_id AND root.session_id=child.session_id
         AND reserved.runtime_epoch=?6 AND reserved.original_digest=root.digest AND reserved.primary_connection_id=root.connection_id
         AND reserved.endpoint_id=?9 AND reserved.endpoint_revision=own.endpoint_revision AND own.endpoint_revision=?10 AND reserved.device_id=?11
         AND reserved.participant_id=own.participant_id AND reserved.membership_epoch=own.membership_epoch
         AND n.attempt_runtime=?6 AND n.runtime_connection_id=?7 AND n.sip_call_id=?8 AND n.signaling_started=1
         AND v.generation=1 AND v.observed_runtime_id=?6 AND v.state IN ('ready','active') AND v.readiness_json IS NOT NULL
         AND v.endpoint_id=?9 AND v.identity_id=?21 AND (?20 OR EXISTS(SELECT 1 FROM endpoints e JOIN devices d ON d.id=e.device_id
           AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.identity_id=v.identity_id AND e.id=?9 AND e.revision=?10 AND e.device_id=?11 AND e.verification_state='verified'
           AND e.secret_ref=?12 AND e.route_owner_id=?13 AND e.transport IN ('sip','telephone')))
         AND own.consultation_record_id=?2 AND own.endpoint_credential_id=?14
         AND own.participant_id=?15 AND own.membership_epoch=?16 AND own.codec=?17 AND own.audience_json=?18
         AND a.observation_json=?19 AND a.codec=own.codec AND a.accepted=1
         AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=n.operation_record_id
         AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
         AND json_extract(a.connected_json,'$.private_audio')=1
         AND json_extract(a.connected_json,'$.private_consultation_record_id')=?2
         AND json_extract(a.connected_json,'$.connection_id')=?3
         AND json_extract(a.connected_json,'$.runtime_connection_id')=?7
         AND json_extract(a.connected_json,'$.call_id')=?8
         AND json_extract(v.readiness_json,'$.private_audio')=1
         AND json_extract(v.readiness_json,'$.private_consultation_record_id')=?2
         AND json_extract(v.readiness_json,'$.connection_id')=?3
         AND json_extract(v.readiness_json,'$.runtime_connection_id')=?7
         AND json_extract(v.readiness_json,'$.call_id')=?8
         AND json_extract(v.readiness_json,'$.generation')=1
         AND json_extract(v.readiness_json,'$.participant_id')=?15
         AND json_extract(v.readiness_json,'$.membership_epoch')=?16)",
        params![origin.record_id(), record_id, connection_id, s.conversation_id, s.session_id,
            store.runtime_epoch(), origin.runtime_connection_id(), origin.sip_call_id(), s.endpoint_id,
            s.endpoint_revision, s.device_id, original.policy.route_reference, s.route_owner_id,
            endpoint.credential_id, s.target.participant_id, s.target.membership_epoch, origin.codec,
            serde_json::to_string(&s.audience).map_err(|_| Error::storage())?, origin.observation,issued.is_some(),s.target.identity_id],
        |r| r.get(0),
    ).map_err(|_| Error::storage())?
    };
    if !valid {
        return Err(Error::forbidden());
    }
    let member = crate::audience::member(c, &endpoint.identity_id, &s.conversation_id, true)?;
    if member.participant_id != s.target.participant_id
        || member.membership_epoch != s.target.membership_epoch
    {
        return Err(Error::forbidden());
    }
    crate::audience::require_original(
        c,
        &endpoint,
        &s.conversation_id,
        connect_protocol::membership::ContentKind::Session,
        &s.session_id,
    )?;
    crate::runtime_membership::adapters::ready(c, &s.conversation_id, &s.session_id)?;
    let appearance = crate::runtime_membership::adapters::require(
        c,
        &s.session_id,
        &s.target.participant_id,
        s.target.membership_epoch,
    )?;
    if appearance.identity != s.target.identity_id {
        return Err(Error::forbidden());
    }
    let physical_expires = endpoint.expires_at.min(route.expires_at);
    let binding = json!({
        "source_kind":"private-initial-sip", "consultation_record_id":record_id,
        "record_id":origin.record_id(), "connection_id":connection_id,
        "runtime_connection_id":origin.runtime_connection_id(), "sip_call_id":origin.sip_call_id(),
        "generation":1, "participant_id":member.participant_id, "membership_epoch":member.membership_epoch,
        "identity_id":member.identity_id, "endpoint_id":s.endpoint_id, "endpoint_revision":s.endpoint_revision,
        "device_id":s.device_id, "endpoint_credential_id":endpoint.credential_id,
        "route_credential_id":route.credential_id, "route_owner_id":s.route_owner_id,
        "physical_expires_at":physical_expires,
    });
    Ok((
        current_scopes(c, original, false)?,
        binding,
        physical_expires.min(crate::now() + 5),
    ))
}

pub(super) fn remember(
    store: &Store,
    c: &Connection,
    origin: Arc<InitialTelephoneMediaOrigin>,
) -> Result<()> {
    facts(store, c, &origin)?;
    crate::authority_facts::used_process_state();
    let mut origins = store
        .private_initial_telephone_origins
        .lock()
        .map_err(|_| Error::storage())?;
    if !origins.contains_key(origin.connection_id()) && origins.len() >= store.limits.connections {
        if !sip::retain_ready_origins(c, &mut origins)? {
            // An unmounted installation has only its original physical rows.
            let mut q = c.prepare("SELECT id FROM current_native_connections WHERE observed_runtime_id=?1 AND generation=1 AND state IN ('ready','active')").map_err(|_| Error::storage())?;
            let live = q
                .query_map([store.runtime_epoch()], |r| r.get::<_, String>(0))
                .map_err(|_| Error::storage())?
                .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()
                .map_err(|_| Error::storage())?;
            origins.retain(|id, _| live.contains(id));
        }
        if origins.len() >= store.limits.connections {
            return Err(Error::new(
                "capacity-exceeded",
                "Private SIP metadata origin capacity exhausted",
            ));
        }
    }
    origins.insert(origin.connection_id().into(), origin);
    Ok(())
}
