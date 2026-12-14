//! Authorize an exact SIP destination and a bounded participant control.
use super::*;

/// Ruling 1: the route authorizes a transfer only while its credential holds
/// `sip_dial`, has not expired, and the target's secret reference names this
/// route (the snapshot's route and context must agree on that reference).
pub fn authorizes(route: &LiveRoute, context: &ReplaceContext, now: i64) -> bool {
    route.authorizes_transfer_at(now) && context.target_secret_ref == route.target_secret_ref
}

/// The source's verified membership (was rvoip `Membership`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub identity_id: String,
    pub participant_id: String,
    pub epoch: u64,
}

/// What the adapter may bind the SIP endpoint to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub route_owner_id: String,
    pub route_credential_id: String,
    pub retained_identity_id: String,
    pub member: Member,
    pub endpoint_id: String,
    pub device_id: String,
    pub destination: String,
}

/// The authority.rs checks on one preparation, as plain values.
fn resolve(
    preparation: &Preparation,
    current: bool,
    route: &LiveRoute,
    original: &Member,
    destination: &str,
    now: i64,
) -> Result<Target, Refusal> {
    let context = &preparation.context;
    let retained = &preparation.retained.target.session.actor.identity_id;
    if !authorizes(route, context, now)
        || !current
        || preparation.expires_at <= now
        || !preparation.source_session.present
        || !preparation.source_session.actor.active
        || preparation.source_session.actor.identity_id != original.identity_id
        || preparation.source_session.actor.participant_id != original.participant_id
        || preparation.source_session.actor.membership_epoch != original.epoch
        || preparation.source_session.session.id != context.session_id
        || preparation.source_session.session.conversation_id != context.conversation_id
        || !preparation.retained.target.session.present
        || !preparation.retained.target.session.actor.active
        || preparation.retained.target.session.session.id != context.session_id
        || preparation.retained.target.session.session.conversation_id != context.conversation_id
        || context.target_transport != EndpointTransport::Telephone
        || route.identity_id != context.target_route_owner_id
        || !route.permits_recipient(&context.identity_id)
        || !route.permits_recipient(retained)
        || original.identity_id != context.identity_id
        || original.participant_id != context.participant_id
        || original.epoch != context.membership_epoch
        || destination != route.destination(&context.target_address)
    {
        return Err(Refusal::Forbidden);
    }
    Ok(Target {
        route_owner_id: route.identity_id.clone(),
        route_credential_id: route.credential_id.clone(),
        retained_identity_id: retained.clone(),
        member: original.clone(),
        endpoint_id: context.target_endpoint_id.clone(),
        device_id: context.target_device_id.clone(),
        destination: destination.to_owned(),
    })
}

/// Resolve the SIP target from the snapshot's preparation, while the
/// preparation lease is current. The selected credential must cover both the
/// logical endpoint owner and the retained recipient; no native or operator
/// credential is lent to SIP. Same checks as the Store path.
pub fn target(
    live: &ReplaceLive,
    preparation: &Lease,
    original: &Member,
    destination: &str,
    now: i64,
) -> Result<Target, Refusal> {
    let prepared = ReplaceLive::need(&live.preparation, "preparation")?;
    let route = ReplaceLive::need(&live.route, "route")?;
    if live.context.as_ref() != Some(&prepared.context) {
        return Err(Refusal::Forbidden);
    }
    resolve(
        prepared,
        preparation.kind == crate::replace::lease::LeaseKind::Preparation
            && live.current(preparation),
        route,
        original,
        destination,
        now,
    )
}

/// After allocation: the target, resolved from the replacement's own source
/// preparation and recorded destination, must still match the recorded
/// route actor and target member.
pub fn allocated_target(
    live: &ReplaceLive,
    preparation: &Lease,
    original: &Member,
    now: i64,
) -> Result<Target, Refusal> {
    let replacement = ReplaceLive::need(&live.telephone_replacement, "telephone_replacement")?;
    let route = ReplaceLive::need(&live.route, "route")?;
    let destination = ReplaceLive::need(
        &replacement.destination,
        "telephone_replacement.destination",
    )?;
    if live.context.as_ref() != Some(&replacement.source.context) {
        return Err(Refusal::Forbidden);
    }
    let t = resolve(
        &replacement.source,
        preparation.kind == crate::replace::lease::LeaseKind::Preparation
            && live.current(preparation),
        route,
        original,
        destination,
        now,
    )?;
    if t.route_owner_id != replacement.route_actor.identity_id
        || t.route_credential_id != replacement.route_actor.credential_id
        || !replacement
            .route_actor
            .scopes
            .iter()
            .any(|s| s == "sip_dial")
        || replacement.route_actor.expires_at <= now
        || replacement.expires_at <= now
        || !replacement.target_member.active
        || replacement.target_member.conversation_id != replacement.source.context.conversation_id
        || t.member.participant_id != replacement.target_member.participant_id
        || t.member.identity_id != replacement.target_member.identity_id
        || t.member.epoch != replacement.target_member.membership_epoch
    {
        return Err(Refusal::Forbidden);
    }
    Ok(t)
}

/// The participant-control scope Core presents for this replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlScope {
    pub now: i64,
    pub stopping: bool,
    pub cancelled: bool,
    pub committed: bool,
    pub expired: bool,
    pub has_plan: bool,
    pub intent_matches: bool,
    pub conversation_id: String,
    pub session_id: String,
    pub same_operator_credential: bool,
}

/// The facts the control authority compares against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlFacts {
    pub conversation_id: String,
    pub session_id: String,
    pub target_principal_id: String,
    pub target_principal_expired: bool,
    pub source: Member,
    pub role: String,
    /// The source receives audio (the target may send it).
    pub source_receives_audio: bool,
    /// The source sends audio (the target may receive it).
    pub source_sends_audio: bool,
}

/// Audio rights the control lease grants the SIP target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlGrant {
    pub may_send_audio: bool,
    pub may_receive_audio: bool,
}

/// The participant-control authority check (control.rs on the Store path),
/// without any read: Core asks it under its own registry, so it must only
/// compare values the owner handed in.
pub fn control_authority(
    route: &LiveRoute,
    scope: &ControlScope,
    facts: &ControlFacts,
    context: &ReplaceContext,
    target: &Target,
) -> Result<ControlGrant, Refusal> {
    if scope.stopping
        || scope.cancelled
        || scope.committed
        || scope.expired
        || scope.has_plan
        || !scope.intent_matches
        || scope.conversation_id != facts.conversation_id
        || scope.session_id != facts.session_id
        || !scope.same_operator_credential
    {
        return Err(Refusal::Forbidden);
    }
    if !authorizes(route, context, scope.now)
        || context.target_transport != EndpointTransport::Telephone
        || context.conversation_id != facts.conversation_id
        || context.session_id != facts.session_id
        || route.identity_id != target.route_owner_id
        || route.credential_id != target.route_credential_id
        || !route.permits_recipient(&target.member.identity_id)
        || !route.permits_recipient(&target.retained_identity_id)
        || target.route_owner_id != context.target_route_owner_id
        || facts.target_principal_id != target.route_owner_id
        || facts.target_principal_expired
        || target.member.identity_id != context.identity_id
        || target.member != facts.source
        || target.member.participant_id != context.participant_id
        || target.member.epoch != context.membership_epoch
        || target.endpoint_id != context.target_endpoint_id
        || target.device_id != context.target_device_id
        || target.destination != route.destination(&context.target_address)
        || context.target_secret_ref.as_deref() != Some(route.route_ref.as_str())
    {
        return Err(Refusal::Forbidden);
    }
    Ok(ControlGrant {
        may_send_audio: context.role != "observer"
            && facts.role != "observer"
            && facts.source_receives_audio,
        may_receive_audio: facts.source_sends_audio,
    })
}
