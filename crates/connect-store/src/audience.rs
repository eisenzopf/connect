//! One current-membership and source-audience decision for every projection.
use crate::{Actor, Store};
use connect_protocol::{
    membership::{ContentKind, ContentRef, MemberView},
    Error, Result,
};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) fn read_scope(kind: ContentKind) -> &'static str {
    match kind {
        ContentKind::Message => "history",
        ContentKind::Artifact => "artifact_get",
        ContentKind::Session => "session_get",
        ContentKind::Call => "call_status",
        ContentKind::SipLeg => "sip_status",
        ContentKind::ContextDelivery => "context_view",
        _ => "record_get",
    }
}

/// Apply the current recipient ceiling to every source of a compound event,
/// before pagination or omitted counts. The caller uses an unaliased view.
pub(crate) fn journal_scope(recipients_parameter: u32) -> String {
    format!("NOT EXISTS(SELECT 1 FROM journal_sources restricted WHERE restricted.sequence=visible_journal.sequence AND restricted.owner_id!=?1 AND NOT EXISTS(SELECT 1 FROM json_each(?{recipients_parameter}) allowed WHERE allowed.value IN(restricted.owner_id,'*'))) AND (json_extract(data_json,'$.receipt.participant_id') IS NULL OR EXISTS(SELECT 1 FROM participants subject WHERE subject.participant_id=json_extract(data_json,'$.receipt.participant_id') AND (subject.identity_id=?1 OR EXISTS(SELECT 1 FROM json_each(?{recipients_parameter}) allowed WHERE allowed.value IN(subject.identity_id,'*')))))")
}

pub(crate) fn member(
    c: &Connection,
    identity: &str,
    conversation: &str,
    active: bool,
) -> Result<MemberView> {
    if let Some(member) =
        crate::membership::journal::changed_member(c, conversation, identity, active)?
    {
        return Ok(member);
    }
    let row: Option<(String, String, String, u64, bool, Option<String>)> =
        c.prepare_cached("SELECT p.participant_id,p.kind,p.role,p.membership_epoch,p.active,p.removal_reason FROM participants p JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id WHERE p.identity_id=?1 AND p.conversation_id=?2 AND i.revoked=0 AND (?3=0 OR p.active=1)").and_then(|mut statement| statement.query_row(params![identity,conversation,active], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))).optional().map_err(|_|Error::storage())?;
    let (id, kind, role, epoch, active, removal_reason) = row.ok_or_else(Error::forbidden)?;
    Ok(MemberView {
        participant_id: id,
        conversation_id: conversation.into(),
        identity_id: identity.into(),
        kind: serde_json::from_value(serde_json::Value::String(kind))
            .map_err(|_| Error::storage())?,
        role,
        membership_epoch: epoch,
        active,
        removal_reason,
    })
}
/// Session metadata and original epochs come only from the installed
/// generation. A history share grants a read of that source, never a write.
pub(crate) fn session_runtime(
    c: &Connection,
) -> Result<std::sync::Arc<crate::InstallationOwnership>> {
    crate::authority_facts::active_owner(c)
        .filter(|owner| owner.memberships.installed())
        .ok_or_else(|| Error::new("authority-busy", "Session runtime has not loaded"))
}

/// A confirmed membership change withdraws the Session roster until its owner
/// publishes the next one. Only a reader that roster can still admit is told
/// to retry. A removed member, or one with no grant, is refused as before.
fn session_source(
    c: &Connection,
    cid: &str,
    sid: &str,
    reader: Option<(&str, bool)>,
) -> Result<Option<(String, bool)>> {
    let owner = session_runtime(c)?;
    let rosters = &owner.memberships;
    let refusal = match rosters.session_access(cid, sid, reader.map(|(identity, _)| identity)) {
        Err(e) if e.code == "forbidden" => e,
        answer => return answer,
    };
    let pending = match reader {
        None => rosters.named(cid, sid, None)?,
        Some((identity, history)) => {
            let current = member(c, identity, cid, true)?;
            rosters.named(cid, sid, Some(&current))?
                || (history
                    && session_history(c, identity, cid, sid)?
                    && rosters.named(cid, sid, None)?)
        }
    };
    Err(if pending {
        Error::new("authority-busy", "Session membership is changing")
    } else {
        refusal
    })
}

/// The Session's tenant, for a caller whose role was already admitted.
pub(crate) fn session_tenant(c: &Connection, cid: &str, sid: &str) -> Result<Option<String>> {
    let owner = session_runtime(c)?;
    let rosters = &owner.memberships;
    match rosters.session_tenant(cid, sid) {
        Err(e) if e.code == "forbidden" && rosters.named(cid, sid, None)? => Err(Error::new(
            "authority-busy",
            "Session membership is changing",
        )),
        answer => answer,
    }
}

pub(crate) fn session_history(
    c: &Connection,
    identity: &str,
    cid: &str,
    sid: &str,
) -> Result<bool> {
    if crate::membership::journal::index(c).is_some() {
        return match member(c, identity, cid, true) {
            Ok(current) => {
                crate::membership::journal::shared(c, &current, ContentKind::Session, sid)
            }
            Err(e) if e.code == "forbidden" => Ok(false),
            Err(e) => Err(e),
        };
    }
    c.prepare_cached(
        "SELECT EXISTS(
            SELECT 1 FROM participants p
            JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
            JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
            JOIN history_share_items x ON x.conversation_id=p.conversation_id
                AND x.participant_id=p.participant_id AND x.membership_epoch=p.membership_epoch
            JOIN history_shares s ON s.id=x.sharing_id AND s.active=1
            WHERE p.conversation_id=?1 AND p.identity_id=?2 AND p.active=1
                AND x.kind='session' AND x.source_id=?3)",
    )
    .and_then(|mut statement| statement.query_row(params![cid, identity, sid], |r| r.get(0)))
    .map_err(|_| Error::storage())
}

/// A current history share of this source. A share of a Session also covers
/// that Session's record, whenever it is finished, until the share is revoked
/// or this appearance of the reader ends.
fn history_shared(c: &Connection, m: &MemberView, kind: ContentKind, id: &str) -> Result<bool> {
    use crate::membership::journal::shared;
    if shared(c, m, kind, id)? {
        return Ok(true);
    }
    if kind != ContentKind::Record {
        return Ok(false);
    }
    match crate::records::objects::current(c, id)? {
        Some(d) if d.epochs.is_some() && d.scope.conversation_id == m.conversation_id => {
            shared(c, m, ContentKind::Session, &d.scope.session_id)
        }
        _ => Ok(false),
    }
}

fn indexed_source(
    c: &Connection,
    cid: &str,
    kind: ContentKind,
    id: &str,
    member: Option<&MemberView>,
) -> Result<Option<(String, bool)>> {
    match kind {
        ContentKind::Message | ContentKind::Observation | ContentKind::Transcript => {
            crate::messages::journal::message_source(c, cid, id, kind, member)
        }
        ContentKind::ContextDelivery => match id.strip_prefix("provider-job:") {
            Some(job) => crate::messages::journal::providers::context_source(c, cid, job, member),
            None => crate::assistant_lifecycle::session_context::source(c, cid, id, member),
        },
        ContentKind::Record => Ok(crate::records::objects::current(c, id)?
            .filter(|d| d.epochs.is_some() && d.scope.conversation_id == cid)
            .map(|d| {
                let original = member.is_some_and(|m| {
                    d.groups(&m.participant_id, m.membership_epoch)
                        .contains("session")
                });
                (d.owner, original)
            })),
        _ => Err(Error::storage()),
    }
}
fn uses_index(kind: ContentKind) -> bool {
    matches!(
        kind,
        ContentKind::Message
            | ContentKind::Transcript
            | ContentKind::Observation
            | ContentKind::ContextDelivery
            | ContentKind::Record
    )
}

pub(crate) fn source_owner(
    c: &Connection,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<Option<String>> {
    if uses_index(kind) && crate::membership::journal::index(c).is_some() {
        return Ok(indexed_source(c, conversation, kind, id, None)?.map(|(owner, _)| owner));
    }
    if kind == ContentKind::SipLeg {
        return crate::sip_legs::owner(c, conversation, id);
    }
    if kind == ContentKind::Call {
        return crate::voice::journal::owner(c, conversation, id);
    }
    if kind == ContentKind::Record {
        if let Some(d) = crate::records::objects::current(c, id)? {
            return Ok(
                (d.epochs.is_some() && d.scope.conversation_id == conversation).then_some(d.owner),
            );
        }
    }
    if kind == ContentKind::Message {
        if let Some((_, m)) = crate::messages::journal::lookup(c, conversation, id)? {
            return Ok(Some(m.sender));
        }
    }
    if kind == ContentKind::Artifact {
        return match crate::artifacts::metadata(c, conversation, id) {
            Ok(a) => Ok(Some(a.owner_id)),
            Err(e) if e.code == "forbidden" => Ok(None),
            Err(e) => Err(e),
        };
    }
    if kind == ContentKind::Session {
        return Ok(session_source(c, conversation, id, None)?.map(|(owner, _)| owner));
    }
    c.query_row(
        "SELECT owner_id FROM audience_resources WHERE id=?1 AND conversation_id=?2 AND kind=?3",
        params![id, conversation, kind.as_str()],
        |r| r.get(0),
    )
    .optional()
    .map_err(|_| Error::storage())
}

pub(crate) fn visible_to_identity(
    c: &Connection,
    identity: &str,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<bool> {
    identity_audience(c, identity, conversation, kind, id, true)
}
// Boolean membership distributes over the audience UNIONs. Probe the exact
// current member's indexed rows instead of building deduplicated temporary
// tables. The answer is a committed fact, not an authority grant.
fn identity_audience(
    c: &Connection,
    identity: &str,
    conversation: &str,
    kind: ContentKind,
    id: &str,
    history: bool,
) -> Result<bool> {
    let installed = crate::membership::journal::index(c).is_some();
    if installed {
        let current = match member(c, identity, conversation, true) {
            Ok(m) => m,
            Err(e) if e.code == "forbidden" => return Ok(false),
            Err(e) => return Err(e),
        };
        if history && history_shared(c, &current, kind, id)? {
            return Ok(true);
        }
        if uses_index(kind) {
            return Ok(indexed_source(c, conversation, kind, id, Some(&current))?
                .is_some_and(|(_, original)| original));
        }
    }
    if kind == ContentKind::SipLeg {
        return crate::sip_legs::original(c, conversation, id, identity);
    }
    if kind == ContentKind::Call {
        return crate::voice::journal::original(c, conversation, id, identity);
    }
    if kind == ContentKind::Record {
        if let Some(d) = crate::records::objects::current(c, id)? {
            if d.scope.conversation_id != conversation {
                return Ok(false);
            }
            let m = match member(c, identity, conversation, true) {
                Ok(m) => m,
                Err(e) if e.code == "forbidden" => return Ok(false),
                Err(e) => return Err(e),
            };
            if d.groups(&m.participant_id, m.membership_epoch)
                .contains("session")
            {
                return Ok(true);
            }
            if !history {
                return Ok(false);
            }
        }
    }
    if kind == ContentKind::Message {
        if let Some((_, m)) = crate::messages::journal::lookup(c, conversation, id)? {
            let current = match member(c, identity, conversation, true) {
                Ok(m) => m,
                Err(e) if e.code == "forbidden" => return Ok(false),
                Err(e) => return Err(e),
            };
            if m.audience.iter().any(|r| {
                r.participant_id == current.participant_id
                    && r.membership_epoch == current.membership_epoch
            }) {
                return Ok(true);
            }
            if !history {
                return Ok(false);
            }
        }
    }
    if kind == ContentKind::Artifact {
        let m = match member(c, identity, conversation, true) {
            Ok(m) => m,
            Err(e) if e.code == "forbidden" => return Ok(false),
            Err(e) => return Err(e),
        };
        let original = crate::artifacts::registry(c)?
            .audience(conversation, id)?
            .into_iter()
            .any(|(who, pid, epoch)| {
                who == identity && pid == m.participant_id && epoch == m.membership_epoch
            });
        if original || !history || installed {
            return Ok(original);
        }
        return c.query_row("SELECT EXISTS(SELECT 1 FROM history_share_items x JOIN history_shares s ON s.id=x.sharing_id AND s.active=1
            WHERE x.kind='artifact' AND x.conversation_id=?1 AND x.source_id=?2 AND x.participant_id=?3 AND x.membership_epoch=?4)",
            params![conversation,id,m.participant_id,m.membership_epoch],|r|r.get(0)).map_err(|_|Error::storage());
    }
    if kind == ContentKind::Session {
        let Some((_, original)) = session_source(c, conversation, id, Some((identity, history)))?
        else {
            return Ok(false);
        };
        return Ok(original || (history && session_history(c, identity, conversation, id)?));
    }
    c.prepare_cached(
        "SELECT EXISTS(
         SELECT 1 FROM participants p
         JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
         JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
         WHERE p.conversation_id=?3 AND p.identity_id=?4 AND p.active=1 AND (
          EXISTS(SELECT 1 FROM resource_audiences a WHERE a.kind=?1 AND a.id=?2 AND a.conversation_id=?3 AND a.participant_id=p.participant_id AND a.membership_epoch=p.membership_epoch)
          OR (?1='message' AND EXISTS(SELECT 1 FROM message_audiences a WHERE a.message_id=?2 AND a.conversation_id=?3 AND a.participant_id=p.participant_id AND a.membership_epoch=p.membership_epoch))
          OR (?1='artifact' AND EXISTS(SELECT 1 FROM artifact_audiences a WHERE a.artifact_id=?2 AND a.conversation_id=?3 AND a.participant_id=p.participant_id AND a.membership_epoch=p.membership_epoch))
          OR (?5 AND EXISTS(SELECT 1 FROM history_share_items x JOIN history_shares s ON s.id=x.sharing_id AND s.active=1 WHERE x.kind=?1 AND x.source_id=?2 AND x.conversation_id=?3 AND x.participant_id=p.participant_id AND x.membership_epoch=p.membership_epoch))
         ))",
    )
    .and_then(|mut query| {
        query.query_row(params![kind.as_str(), id, conversation, identity, history], |r| r.get(0))
    })
    .map_err(|_| Error::storage())
}

pub(crate) fn visible(
    c: &Connection,
    actor: &Actor,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<bool> {
    if crate::membership::journal::index(c).is_some() && uses_index(kind) {
        let m = match member(c, &actor.identity_id, conversation, true) {
            Ok(m) => m,
            Err(e) if e.code == "forbidden" => return Ok(false),
            Err(e) => return Err(e),
        };
        let Some((owner, original)) = indexed_source(c, conversation, kind, id, Some(&m))? else {
            return Ok(false);
        };
        return Ok(
            actor.permits_recipient(&owner) && (original || history_shared(c, &m, kind, id)?)
        );
    }
    if kind == ContentKind::Session {
        let reader = Some((actor.identity_id.as_str(), true));
        let access = match session_source(c, conversation, id, reader) {
            // The next roster is still being published. A committed removal
            // is already final and does not wait for it.
            Err(busy) if busy.code == "authority-busy" => {
                return match member(c, &actor.identity_id, conversation, true) {
                    Err(e) if e.code == "forbidden" => Ok(false),
                    Err(e) => Err(e),
                    Ok(_) => Err(busy),
                };
            }
            access => access?,
        };
        let Some((owner, original)) = access else {
            return Ok(false);
        };
        return Ok(actor.permits_recipient(&owner)
            && (original || session_history(c, &actor.identity_id, conversation, id)?));
    }
    let Some(owner) = source_owner(c, conversation, kind, id)? else {
        return Ok(false);
    };
    if !actor.permits_recipient(&owner) {
        return Ok(false);
    }
    if crate::membership::journal::index(c).is_some()
        || matches!(kind, ContentKind::Call | ContentKind::SipLeg)
    {
        return visible_to_identity(c, &actor.identity_id, conversation, kind, id);
    }
    let same_tenant: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM identities i JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND v.id=?2)",params![owner,conversation],|r|r.get(0)).map_err(|_|Error::storage())?;
    if !same_tenant {
        return Ok(false);
    }

    visible_to_identity(c, &actor.identity_id, conversation, kind, id)
}
pub(crate) fn require(
    c: &Connection,
    actor: &Actor,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<()> {
    if visible(c, actor, conversation, kind, id)? {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}

/// A history grant permits reading, never continuation of an old mutation or
/// live presence. New effects require an original current resource epoch.
pub(crate) fn require_original(
    c: &Connection,
    actor: &Actor,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<()> {
    require(c, actor, conversation, kind, id)?;
    let original = original_to_identity(c, &actor.identity_id, conversation, kind, id)?;
    if original {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}

/// Session mutations bind the current issuer to the original epoch. A
/// history share or an id in another conversation never authorizes a write.
pub(crate) fn session_issuer(
    c: &Connection,
    actor: &Actor,
    conversation: &str,
    session: &str,
) -> Result<(MemberView, Option<String>)> {
    let issuer = member(c, &actor.identity_id, conversation, true)?;
    let open = !crate::session_media::fenced(c, conversation)?
        && !crate::membership::journal::room(c, conversation)?.closed;
    if !open {
        return Err(Error::forbidden());
    }
    let owner = session_runtime(c)?
        .memberships
        .session_issuer(actor, &issuer, session)?;
    Ok((issuer, owner))
}

pub(crate) fn original_to_identity(
    c: &Connection,
    identity: &str,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<bool> {
    if kind == ContentKind::Session {
        return identity_audience(c, identity, conversation, kind, id, false);
    }
    member(c, identity, conversation, true)?;
    identity_audience(c, identity, conversation, kind, id, false)
}
pub(crate) fn source_members(
    c: &Connection,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> Result<Vec<String>> {
    if kind == ContentKind::SipLeg {
        return crate::sip_legs::members(c, conversation, id);
    }
    if kind == ContentKind::Call {
        return crate::voice::journal::members(c, conversation, id);
    }
    if uses_index(kind) && kind != ContentKind::Message {
        if let Some(current) = crate::membership::journal::active(c, conversation)? {
            let mut members = Vec::new();
            for (m, _) in current {
                if indexed_source(c, conversation, kind, id, Some(&m))?
                    .is_some_and(|(_, original)| original)
                    || history_shared(c, &m, kind, id)?
                {
                    members.push(m.identity_id);
                }
            }
            members.sort();
            return Ok(members);
        }
    }
    if matches!(kind, ContentKind::Message | ContentKind::Artifact) {
        let original = if kind == ContentKind::Artifact {
            Some(
                crate::artifacts::registry(c)?
                    .audience(conversation, id)?
                    .into_iter()
                    .map(|(_, participant, epoch)| (participant, epoch))
                    .collect::<std::collections::BTreeSet<_>>(),
            )
        } else {
            crate::messages::journal::reader_epochs(c, conversation, id)?
        };
        if let (Some(ceiling), Some(current)) = (
            original,
            crate::membership::journal::active(c, conversation)?,
        ) {
            let mut allowed = std::collections::BTreeSet::new();
            for (m, _) in current {
                if ceiling.contains(&(m.participant_id.clone(), m.membership_epoch))
                    || crate::membership::journal::shared(c, &m, kind, id)?
                {
                    allowed.insert(m.identity_id);
                }
            }
            return Ok(allowed.into_iter().collect());
        }
    }
    if kind == ContentKind::Artifact {
        let mut identities = std::collections::BTreeSet::new();
        for (who, pid, epoch) in crate::artifacts::registry(c)?.audience(conversation, id)? {
            match member(c, &who, conversation, true) {
                Ok(m) if m.participant_id == pid && m.membership_epoch == epoch => {
                    identities.insert(who);
                }
                Err(e) if e.code != "forbidden" => return Err(e),
                _ => (),
            }
        }
        identities.extend(crate::authority_facts::all(c,"SELECT p.identity_id FROM history_share_items x
            JOIN history_shares s ON s.id=x.sharing_id AND s.active=1
            JOIN participants p ON p.conversation_id=x.conversation_id AND p.participant_id=x.participant_id
                AND p.membership_epoch=x.membership_epoch AND p.active=1
            JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
            WHERE x.kind='artifact' AND x.conversation_id=?1 AND x.source_id=?2",
            params![conversation,id],|r|r.get::<_,String>(0))?);
        return Ok(identities.into_iter().collect());
    }
    if kind == ContentKind::Session {
        let Some(mut identities) = session_runtime(c)?
            .memberships
            .original_identities(conversation, id)?
        else {
            return Ok(Vec::new());
        };
        if let Some(current) = crate::membership::journal::active(c, conversation)? {
            for (m, _) in current {
                if crate::membership::journal::shared(c, &m, kind, id)? {
                    identities.insert(m.identity_id);
                }
            }
            return Ok(identities.into_iter().collect());
        }
        let readers = crate::authority_facts::all(c,
            "SELECT p.identity_id FROM history_share_items x
             JOIN history_shares s ON s.id=x.sharing_id AND s.active=1
             JOIN participants p ON p.conversation_id=x.conversation_id AND p.participant_id=x.participant_id
                AND p.membership_epoch=x.membership_epoch AND p.active=1
             JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
             JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id
             WHERE x.kind='session' AND x.conversation_id=?1 AND x.source_id=?2",
             params![conversation,id], |r|r.get::<_,String>(0))?;
        identities.extend(readers);
        return Ok(identities.into_iter().collect());
    }
    let mut st=c.prepare("SELECT DISTINCT p.identity_id FROM content_audiences a JOIN participants p ON p.participant_id=a.participant_id AND p.conversation_id=a.conversation_id AND p.membership_epoch=a.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0 WHERE a.kind=?1 AND a.id=?2 AND a.conversation_id=?3 ORDER BY p.identity_id").map_err(|_|Error::storage())?;
    let rows = st
        .query_map(params![kind.as_str(), id, conversation], |r| r.get(0))
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    Ok(rows)
}
pub(crate) fn event_visible(
    c: &Connection,
    actor: &Actor,
    conversation: &str,
    message: Option<&str>,
    session: Option<&str>,
    artifact: Option<&str>,
    call: Option<&str>,
) -> Result<bool> {
    for (kind, id) in [
        (ContentKind::Message, message),
        (ContentKind::Session, session),
        (ContentKind::Artifact, artifact),
        (ContentKind::Call, call),
    ] {
        if let Some(id) = id {
            if !visible(c, actor, conversation, kind, id)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
pub(crate) fn context_kind(kind: &str) -> ContentKind {
    if matches!(kind, "record_ready" | "record_history_shared") {
        ContentKind::Record
    } else if kind.starts_with("artifact_") {
        ContentKind::Artifact
    } else if kind.starts_with("session_") {
        ContentKind::Session
    } else {
        ContentKind::Message
    }
}
pub(crate) fn outcome(
    c: &Connection,
    actor: &Actor,
    value: &connect_protocol::Outcome,
) -> Result<()> {
    use connect_protocol::Outcome;
    match value {
        Outcome::ReceiptAcknowledged(v) => {
            require_original(
                c,
                actor,
                &v.conversation_id,
                ContentKind::Message,
                &v.message_id,
            )?;
            let m = member(c, &actor.identity_id, &v.conversation_id, true)?;
            if m.participant_id != v.participant_id || m.membership_epoch != v.membership_epoch {
                return Err(Error::forbidden());
            };
            Ok(())
        }
        Outcome::ReceiptPreferences(v) => {
            let m = member(c, &actor.identity_id, &v.conversation_id, true)?;
            if m.participant_id != v.participant_id || m.membership_epoch != v.membership_epoch {
                return Err(Error::forbidden());
            };
            Ok(())
        }
        Outcome::Accepted {
            conversation_id,
            message_id,
            ..
        } => require(c, actor, conversation_id, ContentKind::Message, message_id),
        Outcome::ArtifactLink(link) => {
            require(
                c,
                actor,
                &link.conversation_id,
                ContentKind::Artifact,
                &link.artifact_id,
            )?;
            if link.expires_at <= crate::now() {
                return Err(Error::forbidden());
            }
            if let Some(id) = &link.message_id {
                require(c, actor, &link.conversation_id, ContentKind::Message, id)?;
            }
            Ok(())
        }
        Outcome::Artifact(a) => require(c, actor, &a.conversation_id, ContentKind::Artifact, &a.id),
        Outcome::ArtifactChunk(a) => require(
            c,
            actor,
            &a.artifact.conversation_id,
            ContentKind::Artifact,
            &a.artifact.id,
        ),
        Outcome::ConnectionPrepared(v) => require_original(
            c,
            actor,
            &v.conversation_id,
            ContentKind::Session,
            &v.session_id,
        ),
        Outcome::SessionControl(s) => require_original(
            c,
            actor,
            &s.session.conversation_id,
            ContentKind::Session,
            &s.session.id,
        ),
        Outcome::SessionDecision(s) => require_original(
            c,
            actor,
            &s.conversation_id,
            ContentKind::Session,
            &s.session_id,
        ),
        Outcome::Session(s) => require(c, actor, &s.conversation_id, ContentKind::Session, &s.id),
        Outcome::Call(v) => require(c, actor, &v.conversation_id, ContentKind::Call, &v.id),
        Outcome::SipLeg(v) => require(c, actor, &v.conversation_id, ContentKind::SipLeg, &v.id),
        Outcome::Conversation(v) => {
            member(c, &actor.identity_id, &v.id, true)?;
            Ok(())
        }
        Outcome::RequestStatus {
            outcome: Some(v), ..
        } => outcome(c, actor, v),
        _ => Ok(()),
    }
}

impl Store {
    /// Read-admission hook for service and record projections. This returns no
    /// resource metadata; forbidden and unknown resources are indistinguishable.
    pub fn authorize_content(
        &self,
        credential: &str,
        conversation: &str,
        source: &ContentRef,
    ) -> Result<()> {
        let c = self.connection()?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        actor.require(read_scope(source.kind))?;
        require(&c, &actor, conversation, source.kind, &source.id)
    }
}

/// Resolve an explicit audience once. Membership labels never grant access.
pub(crate) fn select_members(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    to: &connect_protocol::messages::MessageAudience,
) -> Result<Vec<MemberView>> {
    let mut to = to.clone();
    to.normalize()?;
    if let Some(rows) = crate::membership::journal::active(c, cid)? {
        let mut all = rows.into_iter().map(|(m, _)| m).collect::<Vec<_>>();
        if !all.iter().any(|m| m.identity_id == actor.identity_id) {
            return Err(Error::forbidden());
        }
        if let connect_protocol::messages::MessageAudience::Participants(ids) = &to {
            if ids
                .iter()
                .any(|id| !all.iter().any(|m| m.participant_id == *id))
            {
                return Err(Error::forbidden());
            }
            all.retain(|m| m.identity_id == actor.identity_id || ids.contains(&m.participant_id));
        }
        if all.iter().any(|m| !actor.permits_recipient(&m.identity_id)) {
            return Err(Error::forbidden());
        }
        all.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
        return Ok(all);
    }
    let conversation = crate::conversations::authorized_conversation(c, actor, cid)?;
    let mut members=match &to {
        connect_protocol::messages::MessageAudience::All(_)=>conversation.participants.iter().map(|id|member(c,id,cid,true)).collect::<Result<Vec<_>>>()?,
        connect_protocol::messages::MessageAudience::Participants(ids)=>ids.iter().map(|id|{
            let identity:Option<String>=c.query_row("SELECT identity_id FROM participants WHERE participant_id=?1 AND conversation_id=?2",params![id,cid],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
            member(c,&identity.ok_or_else(Error::forbidden)?,cid,true)
        }).collect::<Result<Vec<_>>>()?,
    };
    members.push(member(c, &actor.identity_id, cid, true)?);
    members.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
    members.dedup_by(|a, b| a.participant_id == b.participant_id);
    if members
        .iter()
        .any(|p| !actor.permits_recipient(&p.identity_id))
    {
        return Err(Error::forbidden());
    }
    Ok(members)
}

#[cfg(test)]
mod tests;
