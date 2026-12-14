//! General Session commands run in the ordinary mutation/receipt transaction.
use crate::{Actor, Store};
use connect_protocol::{membership::ContentKind, session_control::*, Error, Outcome, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::BTreeSet;

fn conflict() -> Error {
    Error::new("conflict", "Session intent or topology revision conflicts")
}
fn unsupported() -> Error {
    Error::new(
        "unsupported-feature",
        "Session media profile is unavailable",
    )
}
fn member(
    c: &Connection,
    cid: &str,
    pid: &str,
) -> Result<connect_protocol::membership::MemberView> {
    let identity: Option<String> = crate::authority_facts::participant_identity(c, cid, pid)?;
    crate::audience::member(c, &identity.ok_or_else(Error::forbidden)?, cid, true)
}
pub(crate) mod ending;
mod invite;
pub(crate) mod reply;
pub(crate) use invite::Invitation;
fn owner(c: &Connection, cid: &str, sid: &str) -> Result<String> {
    crate::audience::source_owner(c, cid, ContentKind::Session, sid)?.ok_or_else(Error::forbidden)
}
pub(crate) fn manager(c: &Connection, actor: &Actor, r: &Request) -> Result<()> {
    require_manager(actor, &owner(c, &r.conversation_id, &r.session_id)?)
}
fn require_manager(actor: &Actor, owner: &str) -> Result<()> {
    if owner == actor.identity_id || actor.permits("session.manage") || actor.permits("admin") {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}
fn own(
    c: &Connection,
    actor: &Actor,
    r: &Request,
) -> Result<connect_protocol::membership::MemberView> {
    let own = crate::audience::member(c, &actor.identity_id, &r.conversation_id, true)?;
    check_issuer(r, &own)?;
    Ok(own)
}
fn check_issuer(r: &Request, own: &connect_protocol::membership::MemberView) -> Result<()> {
    if r.by_participant
        .as_ref()
        .is_some_and(|by| by != &own.participant_id)
    {
        return Err(Error::forbidden());
    }
    Ok(())
}
fn appearance(c: &Connection, r: &Request, pid: &str, epoch: u64) -> Result<Option<String>> {
    c.query_row("SELECT state FROM session_participants WHERE session_id=?1 AND conversation_id=?2 AND participant_id=?3 AND membership_epoch=?4",params![r.session_id,r.conversation_id,pid,epoch],|row|row.get(0)).optional().map_err(|_|Error::storage())
}
fn provider_role_supported(c: &Connection, r: &Request) -> Result<()> {
    if let Action::Role { participant_id, .. } = &r.action {
        let controlled:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM provider_session_voice WHERE closed_at IS NULL AND json_extract(source_json,'$.request.conversation_id')=?1 AND json_extract(source_json,'$.request.session_id')=?2 AND (target_participant_id=?3 OR json_extract(source_json,'$.caller.participant_id')=?3))",params![r.conversation_id,r.session_id,participant_id],|row|row.get(0)).map_err(|_|Error::storage())?;
        if controlled {
            return Err(Error::new("unsupported-feature","Provider telephone control has no live media role projection; end the external call first"));
        }
    }
    Ok(())
}
pub(crate) fn resources(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    r: &Request,
) -> Result<Vec<String>> {
    admit(c, store, actor, r).map(|(resources, _)| resources)
}

pub(crate) fn admit(
    c: &Connection,
    store: &Store,
    actor: &Actor,
    r: &Request,
) -> Result<(Vec<String>, Option<Invitation>)> {
    let mut normalized = r.clone();
    normalized.normalize()?;
    actor.require(r.action.required_scope())?;
    let saved = crate::operations::receipts::receipt(c, &actor.identity_id, &r.operation_id)?;
    if saved.is_none() {
        if let Some(scope) = store.live_session_end(actor, r)? {
            return Ok((scope.targets, None));
        }
        if let Some(scope) = store.live_invitation_reply(actor, r)? {
            return Ok((scope.targets, None));
        }
    }
    // Recover the original local receipt before revalidating a new topology.
    // The common engine subsequently checks the normalized intent digest.
    if let Some(saved) = saved {
        own(c, actor, r)?;
        crate::operations::receipts::check_receipt_authority(c, actor, &saved, None)?;
        if saved.conversation_id.as_deref() != Some(r.conversation_id.as_str()) {
            return Err(Error::forbidden());
        }
        return Ok((saved.resources, None));
    }
    let (own, original_owner) =
        crate::audience::session_issuer(c, actor, &r.conversation_id, &r.session_id)?;
    check_issuer(r, &own)?;
    provider_role_supported(c, r)?;
    let mut identities = BTreeSet::from([actor.identity_id.clone()]);
    let mut issue = None;
    let exists = original_owner.is_some();
    if let Some(owner) = &original_owner {
        identities.insert(owner.clone());
    } else if !matches!(r.action, Action::Invite { .. }) {
        return Err(Error::forbidden());
    }
    let check_manager = || {
        require_manager(
            actor,
            original_owner.as_deref().ok_or_else(Error::forbidden)?,
        )
    };
    match &r.action {
        Action::Invite { participants, .. } => {
            if exists {
                check_manager()?;
                if participants.is_empty() {
                    return Err(Error::new(
                        "invalid-request",
                        "An existing Session invitation requires a target",
                    ));
                }
            }
            let (targets, ordinary) = invite::targets(c, store, &r.conversation_id, participants)?;
            for target in &targets {
                if target.participant_id == own.participant_id {
                    return Err(Error::forbidden());
                }
                identities.insert(target.identity_id.clone());
            }
            if ordinary {
                issue = Some(Invitation {
                    request: r.clone(),
                    issuer: own,
                    targets,
                    new: !exists,
                });
            }
        }
        Action::Accept { .. } | Action::Reject { .. } => {
            if let Some(original) = reply::original(c, actor, r, &own)? {
                identities.insert(original.issuer);
            }
        }
        // A current Session Participant with the named session.end permission
        // can clear the whole Session. Presence supplies no management rights.
        Action::End { .. } => {
            if appearance(c, r, &own.participant_id, own.membership_epoch)?.as_deref()
                != Some("present")
            {
                check_manager()?;
            }
        }
        Action::Cancel { .. } | Action::Role { .. } | Action::Renegotiate { .. } => {
            check_manager()?
        }
        Action::Leave { participant_id } if participant_id != &own.participant_id => {
            check_manager()?
        }
        _ => (),
    }
    if let Action::Leave { participant_id } | Action::Role { participant_id, .. } = &r.action {
        identities.insert(member(c, &r.conversation_id, participant_id)?.identity_id);
    }
    if matches!(
        r.action,
        Action::End { .. } | Action::Cancel { .. } | Action::Renegotiate { .. }
    ) {
        let mut query=c.prepare("SELECT DISTINCT p.identity_id FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE sp.session_id=?1 AND sp.state NOT IN ('left','removed')").map_err(|_|Error::storage())?;
        for id in query
            .query_map([&r.session_id], |row| row.get::<_, String>(0))
            .map_err(|_| Error::storage())?
        {
            identities.insert(id.map_err(|_| Error::storage())?);
        }
    }
    if identities.iter().any(|id| !actor.permits_recipient(id)) {
        return Err(Error::forbidden());
    }
    Ok((identities.into_iter().collect(), issue))
}
fn offered(session: &SessionView) -> Result<&Value> {
    session.capabilities_offer.as_ref().ok_or_else(unsupported)
}
fn codecs<'a>(value: &'a Value, kind: &str) -> Vec<&'a str> {
    value
        .get(kind)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}
fn supported_codec(kind: &str, codec: &str) -> bool {
    match kind {
        "audio" => matches!(codec, "opus" | "g.711-mu" | "g.711-a"),
        "video" | "screen" => codec == "vp8",
        "data" => codec == "reliable-ordered",
        _ => false,
    }
}
pub(crate) fn supports(offer: &Value, answer: &Value, kinds: &[String]) -> bool {
    kinds.iter().any(|kind| {
        codecs(answer, kind)
            .iter()
            .any(|codec| supported_codec(kind, codec) && codecs(offer, kind).contains(codec))
    })
}
pub(crate) fn view(c: &Connection, cid: &str, sid: &str) -> Result<SessionView> {
    Ok(projection(c, cid, sid)?.session)
}

pub(crate) mod projected;
pub(crate) use projected::{projection, SessionProjection};

fn set_caps(c: &Connection, sid: &str, pid: &str, epoch: u64, value: &Value) -> Result<()> {
    c.execute("INSERT INTO session_presence_capabilities VALUES(?1,?2,?3,?4) ON CONFLICT(session_id,participant_id,membership_epoch) DO UPDATE SET capabilities_json=excluded.capabilities_json",params![sid,pid,epoch,crate::provisioning::canonical_json(value)?]).map_err(|_|Error::storage())?;
    Ok(())
}
fn retire_presence(c: &Connection, r: &Request, pid: &str, epoch: u64) -> Result<()> {
    c.execute("UPDATE session_participants SET state='left' WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND state!='removed'",params![r.session_id,pid,epoch]).map_err(|_|Error::storage())?;
    retire_connections(c, &r.session_id, pid, epoch)
}
fn retire_connections(c: &Connection, sid: &str, pid: &str, epoch: u64) -> Result<()> {
    // Generation fencing is immediate; physical retirement is a coordinator duty.
    c.execute("UPDATE connections SET state='retiring',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND state NOT IN ('retired','failed','retiring')",params![sid,pid,epoch]).map_err(|_|Error::storage())?;
    Ok(())
}
pub(crate) fn terminal(c: &Connection, r: &Request, state: &str, reason: &str) -> Result<()> {
    let code = match &r.action {
        Action::End { reason_code, .. }
        | Action::Cancel { reason_code, .. }
        | Action::Reject { reason_code, .. } => Some(*reason_code),
        _ => None,
    };
    write_terminal(c, &r.session_id, state, reason, code)
}

fn write_terminal(
    c: &Connection,
    sid: &str,
    state: &str,
    reason: &str,
    code: Option<u64>,
) -> Result<()> {
    c.execute(
        "UPDATE sessions SET state=?2,ended_reason=?3,terminal_reason_code=?4 WHERE id=?1",
        params![sid, state, reason, code],
    )
    .map_err(|_| Error::storage())?;
    c.execute("UPDATE session_participants SET state='left' WHERE session_id=?1 AND state NOT IN ('left','removed')",[sid]).map_err(|_|Error::storage())?;
    c.execute("UPDATE connections SET state='retiring',generation=generation+1,revision=revision+1,observed_runtime_id=NULL,observed_at=NULL,readiness_json=NULL WHERE session_id=?1 AND state NOT IN ('retired','failed','retiring')",[sid]).map_err(|_|Error::storage())?;
    c.execute("UPDATE session_bindings SET state='ended',updated_at=?2 WHERE session_id=?1 AND state='ready'",params![sid,crate::now()]).map_err(|_|Error::storage())?;
    Ok(())
}
pub(crate) fn apply(
    c: &Connection,
    actor: &Actor,
    r: &Request,
    store: &Store,
    publication: &mut Option<Box<crate::session_invitations::publication::Publication>>,
) -> Result<Outcome> {
    // The operation writer has resolved replay and holds the conversation
    // and recipient fences. Use the final roster for both the issuer and
    // expected revision, without querying a second view of the Session.
    if let Some(scope) = store.live_session_end(actor, r)? {
        let old = &scope.view.session;
        if r.expected_revision != Some(old.topology_revision)
            || old.topology_revision >= 9_007_199_254_740_991
        {
            return Err(conflict());
        }
        if !scope.generation.current() || scope.issuer.identity_id != actor.identity_id {
            return Err(Error::forbidden());
        }
        terminal(c, r, "ended", r.action.reason().1)?;
        return complete(c, actor, r, store, false);
    }
    if let Some(scope) = store.live_invitation_reply(actor, r)? {
        check_revision(r, &scope.view.session)?;
        reply::Response::command(r)?.apply(
            c,
            actor,
            &scope.view.session,
            &scope.participant,
            scope.epoch,
            scope.generation.current() && !scope.invitation.is_empty(),
            Some(&scope.invitation),
        )?;
        return complete(c, actor, r, store, false);
    }
    resources(c, store, actor, r)?;
    let own = own(c, actor, r)?;
    apply_checked(c, actor, r, store, own, None, publication)
}

fn check_revision(r: &Request, old: &SessionView) -> Result<()> {
    if matches!(
        old.state.as_str(),
        "ended" | "rejected" | "cancelled" | "failed"
    ) {
        return Err(conflict());
    }
    let optional =
        matches!(r.action, Action::Reject { .. } | Action::Cancel { .. }) && old.state == "invited";
    if (!optional && r.expected_revision.is_none())
        || r.expected_revision
            .is_some_and(|v| v != old.topology_revision)
        || old.topology_revision >= 9_007_199_254_740_991
    {
        return Err(conflict());
    }
    Ok(())
}

fn apply_checked(
    c: &Connection,
    actor: &Actor,
    r: &Request,
    store: &Store,
    own: connect_protocol::membership::MemberView,
    invitation: Option<(Vec<connect_protocol::membership::MemberView>, bool)>,
    publication: &mut Option<Box<crate::session_invitations::publication::Publication>>,
) -> Result<Outcome> {
    // A fresh member invitation is consumed in its admitting transaction.
    // Its exact global Session absence was checked with its issuer above.
    let old = match &invitation {
        Some((_, true)) if !c.is_autocommit() => None,
        Some((_, false)) => Some(view(c, &r.conversation_id, &r.session_id)?),
        _ => match view(c, &r.conversation_id, &r.session_id) {
            Err(error)
                if error.code == "forbidden" && matches!(r.action, Action::Invite { .. }) =>
            {
                None
            }
            other => Some(other?),
        },
    };
    let new = old.is_none();
    let targets = invitation.map(|(targets, _)| targets);
    if let Some(old) = &old {
        check_revision(r, old)?;
    } else if r.expected_revision.is_some() {
        return Err(conflict());
    }
    match &r.action {
        Action::Invite { .. } => {
            *publication = invite::apply(c, actor, r, store, &own, old.as_ref(), targets)?;
        }
        Action::Accept { .. } | Action::Reject { .. } => {
            let issue = reply::original(c, actor, r, &own)?;
            let invited = issue.is_some()
                || appearance(c, r, &own.participant_id, own.membership_epoch)?.as_deref()
                    == Some("invited");
            reply::Response::command(r)?.apply(
                c,
                actor,
                old.as_ref().ok_or_else(unsupported)?,
                &own.participant_id,
                own.membership_epoch,
                invited,
                issue.as_ref().map(|original| original.source.as_str()),
            )?;
        }
        Action::Cancel { reason, .. } => {
            // Cancellation belongs to the unaccepted invitation. Once any
            // invitee accepts, clearing the Session requires session.end;
            // pending invitees do not reopen the cancellation boundary.
            if old.as_ref().is_none_or(|s| s.state != "invited") {
                return Err(conflict());
            }
            *publication = crate::session_invitations::cancellations::freeze(
                c,
                r,
                &own,
                store.limits.participants,
            )?;
            let changed=c.execute("UPDATE session_participants SET state='left' WHERE session_id=?1 AND state='invited'",[&r.session_id]).map_err(|_|Error::storage())?;
            if changed == 0 {
                return Err(conflict());
            }
            if old.as_ref().is_some_and(|s| s.state == "invited") {
                terminal(c, r, "cancelled", reason)?;
            }
        }
        Action::Leave { participant_id } => {
            let target = member(c, &r.conversation_id, participant_id)?;
            if appearance(c, r, participant_id, target.membership_epoch)?.as_deref()
                != Some("present")
            {
                return Err(conflict());
            }
            retire_presence(c, r, participant_id, target.membership_epoch)?;
            let remains:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 WHERE sp.session_id=?1 AND sp.state IN ('invited','joining','present'))",[&r.session_id],|row|row.get(0)).map_err(|_|Error::storage())?;
            if !remains {
                terminal(c, r, "ended", "last-participant-left")?;
            }
        }
        Action::Role {
            participant_id,
            role,
        } => {
            let target = member(c, &r.conversation_id, participant_id)?;
            if !matches!(
                appearance(c, r, participant_id, target.membership_epoch)?.as_deref(),
                Some("present" | "invited")
            ) {
                return Err(conflict());
            }
            c.execute("UPDATE session_participants SET role=?4 WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3",params![r.session_id,participant_id,target.membership_epoch,role]).map_err(|_|Error::storage())?;
        }
        Action::Upgrade { media } => {
            if appearance(c, r, &own.participant_id, own.membership_epoch)?.as_deref()
                != Some("present")
            {
                return Err(Error::forbidden());
            }
            let answer:String=c.query_row("SELECT capabilities_json FROM session_presence_capabilities WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3",params![r.session_id,own.participant_id,own.membership_epoch],|row|row.get(0)).optional().map_err(|_|Error::storage())?.ok_or_else(unsupported)?;
            let answer: Value = serde_json::from_str(&answer).map_err(|_| Error::storage())?;
            let offer = offered(old.as_ref().ok_or_else(unsupported)?)?;
            if media
                .iter()
                .any(|kind| !supports(offer, &answer, std::slice::from_ref(kind)))
            {
                return Err(unsupported());
            }
            require_additive_native_media(c, r, store)?;
            let mut kinds: BTreeSet<_> = old
                .as_ref()
                .ok_or_else(unsupported)?
                .media
                .iter()
                .cloned()
                .collect();
            kinds.extend(media.iter().cloned());
            c.execute(
                "UPDATE sessions SET media=?2 WHERE id=?1",
                params![
                    r.session_id,
                    serde_json::to_string(&kinds).map_err(|_| Error::storage())?
                ],
            )
            .map_err(|_| Error::storage())?;
        }
        Action::Renegotiate { codec_preferences } => {
            let offer = offered(old.as_ref().ok_or_else(unsupported)?)?;
            if codec_preferences.iter().any(|codec| {
                !["audio", "video", "screen", "data"].iter().any(|kind| {
                    supported_codec(kind, codec) && codecs(offer, kind).contains(&codec.as_str())
                })
            }) {
                return Err(unsupported());
            }
            if store
                .session_codec_coordinator
                .load(std::sync::atomic::Ordering::Acquire)
            {
                require_additive_native_media(c, r, store)?;
            } else {
                require_idle_media(c, r)?;
            }
            c.execute(
                "UPDATE session_control SET codec_preferences_json=?2 WHERE session_id=?1",
                params![
                    r.session_id,
                    serde_json::to_string(codec_preferences).map_err(|_| Error::storage())?
                ],
            )
            .map_err(|_| Error::storage())?;
        }
        Action::End { reason, .. } => terminal(c, r, "ended", reason)?,
    }
    complete(c, actor, r, store, new)
}

fn complete(
    c: &Connection,
    actor: &Actor,
    r: &Request,
    store: &Store,
    new: bool,
) -> Result<Outcome> {
    if !new {
        c.execute(
            "UPDATE sessions SET topology_revision=topology_revision+1,updated_at=?2 WHERE id=?1",
            params![r.session_id, crate::now()],
        )
        .map_err(|_| Error::storage())?;
    }
    let departure = match &r.action {
        Action::Leave { participant_id } => Some((participant_id.as_str(), "explicit-leave")),
        _ => None,
    };
    let session = if matches!(r.action, Action::End { .. }) {
        crate::session_participant_lifecycle::ended(c, store, &r.conversation_id, &r.session_id)?
    } else {
        crate::session_participant_lifecycle::reconcile(
            c,
            store,
            &r.conversation_id,
            &r.session_id,
            departure,
        )?;
        view(c, &r.conversation_id, &r.session_id)?
    };
    emit(c, actor, r, &session, store)?;
    if matches!(r.action, Action::Reject { .. } | Action::Cancel { .. }) {
        let (reason_code, reason) = r.action.reason();
        Ok(Outcome::SessionDecision(
            connect_protocol::session_decisions::DecisionOutcome {
                operation_id: r.operation_id.clone(),
                conversation_id: r.conversation_id.clone(),
                session_id: r.session_id.clone(),
                state: if matches!(r.action, Action::Reject { .. }) {
                    "rejected"
                } else {
                    "cancelled"
                }
                .into(),
                revision: session.topology_revision,
                reason_code,
                reason: reason.into(),
            },
        ))
    } else {
        let codec_reconciliation =
            crate::transitions::session_codecs::enqueue(c, actor, r, &session, store)?;
        Ok(Outcome::SessionControl(ControlOutcome {
            codec_reconciliation,
            operation_id: r.operation_id.clone(),
            action: r.action.name().into(),
            session,
        }))
    }
}
/// An additive accepted Session intent does not renegotiate existing ports.
/// New media still needs its own current signed Connection offer. Until the
/// corresponding coordinators are installed, refuse legacy or unsettled slots.
fn require_additive_native_media(c: &Connection, r: &Request, store: &Store) -> Result<()> {
    let unsupported: bool=c.query_row("SELECT EXISTS(SELECT 1 FROM session_bindings WHERE session_id=?1 AND state='ready') OR EXISTS(SELECT 1 FROM connections slot WHERE slot.session_id=?1 AND slot.state NOT IN ('retired','failed','interrupted') AND NOT EXISTS(SELECT 1 FROM native_connection_lifetimes life JOIN native_admission_sources n ON n.operation_record_id=life.operation_record_id JOIN operations o ON o.record_id=n.operation_record_id JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id WHERE life.connection_id=slot.id AND life.retired=0 AND life.generation=slot.generation AND life.runtime_epoch=?2 AND n.attempt_runtime=?2 AND n.generation=slot.generation AND n.source_expires_at>?3 AND o.state='completed' AND e.state='confirmed' AND slot.state IN ('ready','active') AND slot.observed_runtime_id=?2 AND slot.readiness_json IS NOT NULL))",params![r.session_id,store.runtime_epoch(),crate::now()],|row|row.get(0)).map_err(|_|Error::storage())?;
    if unsupported {
        return Err(Error::new(
            "unsupported-feature",
            "Session upgrade requires settled current native Connections",
        ));
    }
    Ok(())
}
fn require_idle_media(c: &Connection, r: &Request) -> Result<()> {
    let live:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM connections WHERE session_id=?1 AND state NOT IN ('retired','failed','interrupted')) OR EXISTS(SELECT 1 FROM session_bindings WHERE session_id=?1 AND state='ready')",[&r.session_id],|row|row.get(0)).map_err(|_|Error::storage())?;
    if live {
        return Err(Error::new(
            "unsupported-feature",
            "Live capability changes require the media coordinator",
        ));
    }
    Ok(())
}
fn emit(
    c: &Connection,
    actor: &Actor,
    r: &Request,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    emit_transition(
        c,
        &actor.identity_id,
        &r.operation_id,
        &r.conversation_id,
        &r.session_id,
        r.action.name(),
        session,
        store,
    )
}

/// Publish the shared Session revision after a coordinator's atomic local
/// graph decision. Private Connection/content details stay in their own floors.
pub(crate) fn emit_transition(
    c: &Connection,
    owner: &str,
    operation: &str,
    conversation: &str,
    session_id: &str,
    action: &str,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    emit_transition_inner(
        c,
        owner,
        Some(operation),
        conversation,
        session_id,
        action,
        session,
        store,
    )
}
/// A server-owned invitation observation has an existing source identity, not
/// a caller command/operation ID. Its journal fact omits ordinary correlation.
pub(crate) fn emit_invitation_decision(
    c: &Connection,
    conversation: &str,
    session_id: &str,
    action: &str,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    emit_transition_inner(
        c,
        "",
        None,
        conversation,
        session_id,
        action,
        session,
        store,
    )
}
#[allow(clippy::too_many_arguments)]
fn emit_transition_inner(
    c: &Connection,
    owner: &str,
    operation: Option<&str>,
    conversation: &str,
    session_id: &str,
    action: &str,
    session: &SessionView,
    store: &Store,
) -> Result<()> {
    let recipients =
        crate::audience::source_members(c, conversation, ContentKind::Session, session_id)?;
    if !crate::conversations::capacity(c, recipients.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Session journal capacity exceeded",
        ));
    }
    let data =
        json!({"source_kind":"session","source_id":session_id,"session":session,"action":action});
    // Evaluate the owner's original epoch in this transaction before recording
    // the immutable facts. Only the owner's own row can disclose its operation.
    let mut owner_operation = None;
    if let Some(operation) = operation.filter(|_| recipients.iter().any(|id| id == owner)) {
        let original: bool = c.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM operations WHERE owner_id=?1 AND operation_id=?2 AND ledger_version=1)
             OR EXISTS(SELECT 1 FROM operations o
                JOIN operation_members m ON m.operation_record_id=o.record_id AND m.identity_id=o.owner_id
                JOIN participants p ON p.participant_id=m.participant_id AND p.membership_epoch=m.membership_epoch
                    AND p.identity_id=m.identity_id AND p.active=1
                WHERE o.owner_id=?1 AND o.operation_id=?2)",
            params![owner,operation], |row| row.get(0),
        ).map_err(|_| Error::storage())?;
        if original {
            owner_operation = Some((owner, operation));
        }
    }
    crate::events::session_journal::SessionJournal {
        conversation,
        kind: "session_control",
        revision: session.revision,
        data,
        source: json!({"kind":"connect-session-control","correlation_id":session_id}),
        record: None,
    }
    .append(
        c,
        recipients.iter().map(|id| (id.as_str(), None)),
        owner_operation,
    )
}
impl Store {
    pub fn session_view(&self, credential: &str, cid: &str, sid: &str) -> Result<SessionView> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let actor = crate::identity::actor_from_connection(tx, credential)?;
            actor.require("session_get")?;
            crate::audience::require(tx, &actor, cid, ContentKind::Session, sid)?;
            view(tx, cid, sid)
        })
    }
    pub fn execute_session_control_with_peer(
        &self,
        credential: &str,
        request: Request,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        self.execute_runtime_composed(
            credential,
            &connect_protocol::Operation::SessionControl {
                request: request.clone(),
            },
            &crate::DiscoveryRuntime::default(),
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )?;
        let c = self.connection()?;
        self.require_peer_source(&c, peer, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        let record = crate::transitions::current_control_record(&c, &actor, &request.operation_id)?;
        self.require_peer_source(&c, peer, credential)?;
        Ok(record)
    }
}

#[cfg(test)]
#[path = "session_control_tests.rs"]
mod tests;
