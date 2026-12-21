use super::*;
use connect_durable::session_journal::SUBJECT_HISTORY_SOURCE;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};
use connect_protocol::messages::MessageRecipient;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    cid: String,
    sharing: String,
    source: ContentRef,
    version: u64,
    original: [u8; 32],
}

/// gate6-event-writers.json, history-share. A link-only reference
/// retains the grant revision when there is no resource payload.
pub(super) fn source_revision(
    c: &Connection,
    cid: &str,
    source: &ContentRef,
    grant: u64,
) -> Result<u64> {
    let id = &source.id;
    let version = match source.kind {
        ContentKind::Message => 1,
        ContentKind::Artifact => crate::artifacts::registry(c)?.metadata(cid, id)?.1,
        ContentKind::Session => {
            crate::session_control::projection(c, cid, id)?
                .session
                .revision
        }
        ContentKind::Call => {
            u64::try_from(crate::voice::journal::source_revision(c, cid, id)?).map_err(storage)?
        }
        ContentKind::SipLeg => {
            u64::try_from(crate::sip_legs::source_revision(c, cid, id)?).map_err(storage)?
        }
        ContentKind::ContextDelivery => u64::try_from(match id.strip_prefix("provider-job:") {
            Some(job) => crate::messages::journal::providers::context_revision(c, cid, job)?,
            None => crate::assistant_lifecycle::session_context::source_revision(c, cid, id)?,
        })
        .map_err(storage)?,
        ContentKind::Record | ContentKind::Transcript | ContentKind::Observation => grant,
    };
    if version == 0 && source.kind != ContentKind::Session {
        return Err(Error::storage());
    }
    Ok(version)
}

/// Decode once for both the membership guard and history notices. Neither
/// the provisional decision nor the group is published before commit.
pub(crate) fn prepared(original: Fact) -> Result<(Vec<Fact>, Option<member_rule::Proposal>)> {
    let mut group = vec![original];
    if group[0].subject_kind != SUBJECT_MEMBERSHIP
        || group[0].is_idle_close()
        || opening::is_opening(&group[0].body)
    {
        return Ok((group, None));
    }
    let env: Envelope = serde_json::from_slice(&group[0].body).map_err(storage)?;
    extend_history(&mut group, &env.decision)?;
    let proposal = member_rule::prepare(&group[0], env.decision)?;
    Ok((group, proposal))
}

pub(super) fn extend_history(group: &mut Vec<Fact>, decision: &Decision) -> Result<()> {
    let Some(share) = decision
        .delta
        .share
        .as_ref()
        .filter(|v| v.revoked.is_none())
    else {
        return Ok(());
    };
    let mut deliveries: Vec<_> = share.targets.iter().map(Address::delivery).collect();
    deliveries.sort_by_key(|d| d.recipient_k);
    // One immutable notice per source, addressed to all of this grant's
    // targets. No message body, attachment bytes or Session snapshot is copied.
    if share.sources.len() >= connect_durable::session_journal::MAX_FACTS
        || group[0].deliveries.len() + share.sources.len() * deliveries.len()
            > connect_durable::session_journal::MAX_DELIVERIES
    {
        return Err(Error::new(
            "capacity-exceeded",
            "History grant exceeds one bounded journal group",
        ));
    }
    let hash = Sha256::digest(&group[0].body).into();
    if !valid_versions(share) {
        return Err(Error::storage());
    }
    for (source, &version) in share.sources.iter().zip(&share.versions) {
        let notice = Source {
            cid: decision.request.conversation_id.clone(),
            sharing: share.id.clone(),
            source: source.clone(),
            version,
            original: hash,
        };
        let body = serde_json::to_vec(&notice).map_err(storage)?;
        let digest = Sha256::digest(&body);
        let mut row = group[0].clone();
        row.subject_kind = SUBJECT_HISTORY_SOURCE;
        // Keep the grant revision on every envelope in this atomic group.
        // Each notice carries its independently frozen source version.
        row.phase = Phase::Immediate {
            mutation_id: format!("share_source_{}", hex::encode(digest)),
            digest: digest.into(),
        };
        row.body = body;
        row.deliveries.clone_from(&deliveries);
        group.push(row);
    }
    Ok(())
}
impl Store {
    pub fn check_history_source_entry(entry: &Entry) -> Result<()> {
        let notice: Source = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
        if entry.fact.subject_kind != SUBJECT_HISTORY_SOURCE
            || entry.fact.deliveries.is_empty()
            || (notice.version == 0 && notice.source.kind != ContentKind::Session)
            || !entry.fact.revision.is_some_and(|v| v > 0)
        {
            return Err(Error::storage());
        }
        Ok(())
    }
}
fn membership(m: &MemberView) -> JournalData {
    JournalData::Membership {
        participant_id: Some(m.participant_id.clone()),
        identity_id: Some(m.identity_id.clone()),
        role: Some(m.role.clone()),
        active: Some(m.active),
        membership_epoch: Some(m.membership_epoch),
        removal_reason: m.removal_reason.clone(),
    }
}
pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    subject: i64,
    body: &[u8],
    mut revision: u64,
    at: i64,
) -> Result<Option<JournalEvent>> {
    let cid = &member.conversation_id;
    if !member.active || member.identity_id != actor.identity_id {
        return Ok(None);
    }
    let mut operation_id = None;
    let mut participant_id = None;
    let mut history = None;
    let (kind, data) = match subject {
        SUBJECT_HISTORY_SOURCE => {
            let s: Source = serde_json::from_slice(body).map_err(storage)?;
            if s.cid != *cid || !actor.permits(audience::read_scope(s.source.kind)) {
                return Ok(None);
            }
            let index = index(c).ok_or_else(Error::storage)?;
            let active = index
                .0
                .read()
                .map_err(storage)?
                .rooms
                .get(cid)
                .and_then(|r| r.shares.get(&s.sharing))
                .is_some_and(|share| {
                    share.revoked.is_none()
                        && share.targets.iter().any(|t| t.matches(member))
                        && share
                            .sources
                            .iter()
                            .zip(&share.versions)
                            .any(|(source, version)| source == &s.source && *version == s.version)
                });
            if !active || !audience::visible(c, actor, cid, s.source.kind, &s.source.id)? {
                return Ok(None);
            }
            let id = &s.source.id;
            revision = s.version;
            history = Some(EventSource {
                kind: "history-share".into(),
                correlation_id: id.clone(),
            });
            match s.source.kind {
                ContentKind::Message => (
                    "history_shared",
                    JournalData::Message(crate::messages::project(c, actor, cid, id, None, None)?),
                ),
                ContentKind::Session => (
                    "session_history_shared",
                    JournalData::Session(crate::sessions::get(c, cid, id)?),
                ),
                ContentKind::Artifact => (
                    "artifact_history_shared",
                    JournalData::Artifact(crate::artifacts::metadata(c, cid, id)?),
                ),
                kind => (
                    if kind == ContentKind::Record {
                        "record_history_shared"
                    } else {
                        "history_shared"
                    },
                    JournalData::Changed {
                        resource_kind: Some(kind.as_str().into()),
                        resource_id: Some(id.clone()),
                    },
                ),
            }
        }
        SUBJECT_ROLE_CHANGE => {
            let signed: roles::Signed = serde_json::from_slice(body).map_err(storage)?;
            let m = &signed.notice.row.member;
            if !actor.permits("conversation.get")
                || signed.notice.cid != *cid
                || !actor.permits_recipient(&m.identity_id)
                || !signed.notice.audience.iter().any(|a| a.matches(member))
            {
                return Ok(None);
            }
            participant_id = Some(m.participant_id.clone());
            ("conversation_participant_updated", membership(m))
        }
        SUBJECT_MEMBERSHIP if idle::is_idle(body) => {
            let Some(event) = idle::project(c, actor, member, seq, body, revision)? else {
                return Ok(None);
            };
            (
                "conversation_closed",
                JournalData::ConversationClosed(event),
            )
        }
        SUBJECT_MEMBERSHIP if opening::is_opening(body) => {
            let v = serde_json::from_slice::<opening::Signed>(body)
                .map_err(storage)?
                .opening;
            if !actor.permits("conversation.get")
                || v.conversation.id != *cid
                || !v.addresses.iter().any(|a| a.matches(member))
            {
                return Ok(None);
            }
            operation_id = v.public_id(actor);
            (
                "conversation_created",
                JournalData::Changed {
                    resource_kind: None,
                    resource_id: None,
                },
            )
        }
        SUBJECT_MEMBERSHIP => {
            let env: Envelope = serde_json::from_slice(body).map_err(storage)?;
            let v = env.decision;
            if !actor.permits("conversation.get")
                || v.request.conversation_id != *cid
                || !v.addresses.iter().any(|a| a.matches(member))
            {
                return Ok(None);
            }
            if v.issuer == actor.identity_id && v.task.is_none() {
                operation_id = Some(v.request.operation_id);
            }
            match v.result.map_err(storage)? {
                MembershipOutcome::Participant { participant: m, .. } => {
                    if !actor.permits_recipient(&m.identity_id) {
                        return Ok(None);
                    }
                    participant_id = Some(m.participant_id.clone());
                    let kind = match v.request.change {
                        MembershipAction::Add { .. } | MembershipAction::Join { .. } => {
                            "conversation_participant_added"
                        }
                        MembershipAction::UpdateRole { .. } => "conversation_participant_updated",
                        _ => "conversation_participant_removed",
                    };
                    (kind, membership(&m))
                }
                MembershipOutcome::Invitation { invitation, .. } => {
                    if !actor.permits_recipient(&invitation.identity_id) {
                        return Ok(None);
                    }
                    (
                        "membership_invitation_changed",
                        JournalData::Changed {
                            resource_kind: None,
                            resource_id: None,
                        },
                    )
                }
                MembershipOutcome::Sharing { .. } => {
                    if !actor.permits_recipient(&v.issuer) {
                        return Ok(None);
                    }
                    (
                        "history_sharing_changed",
                        JournalData::Changed {
                            resource_kind: None,
                            resource_id: None,
                        },
                    )
                }
            }
        }
        _ => return Err(Error::storage()),
    };
    let key = serde_json::to_vec(&(
        "membership-event/v1",
        cid,
        seq,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(storage)?;
    let event_id = format!("evt_{}", hex::encode(Sha256::digest(key)));
    Ok(Some(JournalEvent {
        source: history.unwrap_or_else(|| EventSource {
            kind: "connect-membership".into(),
            correlation_id: event_id.clone(),
        }),
        event_id,
        cursor: String::new(),
        conversation_id: cid.clone(),
        session_id: None,
        connection_id: None,
        participant_id,
        operation_id,
        kind: kind.into(),
        revision,
        observed_at: at.div_euclid(1000),
        audience: vec![MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data,
    }))
}
