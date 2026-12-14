//! Actual public readiness enters an appearance; last terminal route or explicit
//! departure leaves it. Pending/replacement Connections preserve the appearance.
use crate::{
    Actor, AuthorityMode, AuthorityScope, NativeConnectionFlowFact, NativeMediaOrigin,
    PeerAuthorityGuard, PeerCommand, Store,
};
mod appearance;
use connect_protocol::{
    events::{
        JournalData, SessionJoinedParticipant, SessionParticipantJoined, SessionParticipantLeft,
    },
    membership::{ContentKind, MemberView},
    session_control::SessionView,
    Error, Result,
};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) fn fields(data: &JournalData) -> Result<(&str, &SessionView, &str, u64, &str)> {
    match data {
        JournalData::SessionParticipantJoined(v) => Ok((
            &v.fact_id,
            &v.session,
            &v.participant.participant_id,
            v.membership_epoch,
            "session_participant_joined",
        )),
        JournalData::SessionParticipantLeft(v) => Ok((
            &v.fact_id,
            &v.session,
            &v.participant_id,
            v.membership_epoch,
            "session_participant_left",
        )),
        _ => Err(Error::storage()),
    }
}
fn audience(c: &Connection, cid: &str, sid: &str, subject: &MemberView) -> Result<Vec<MemberView>> {
    let mut q=c.prepare("SELECT p.identity_id FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE sp.session_id=?1 AND sp.state IN ('present','left') ORDER BY p.participant_id").map_err(|_|Error::storage())?;
    let ids = q
        .query_map([sid], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::storage())?;
    let mut members = ids
        .iter()
        .map(|id| crate::audience::member(c, id, cid, true))
        .collect::<Result<Vec<_>>>()?;
    if !members.iter().any(|m| {
        m.participant_id == subject.participant_id && m.membership_epoch == subject.membership_epoch
    }) {
        members.push(subject.clone());
    }
    Ok(members)
}
fn append(
    c: &Connection,
    store: &Store,
    data: JournalData,
    subject: &MemberView,
    allowed: impl Fn(&MemberView) -> bool,
) -> Result<()> {
    let (id, session, pid, epoch, kind) = fields(&data)?;
    let mut members = audience(c, &session.conversation_id, &session.id, subject)?;
    members.retain(allowed);
    if !members.iter().any(|m| m.participant_id == pid && m.membership_epoch == epoch) {
        return Err(Error::forbidden());
    }
    if !crate::conversations::capacity(c, members.len() as u64, 0, store)? {
        return Err(Error::new(
            "capacity-exceeded",
            "Participant lifecycle journal capacity exhausted",
        ));
    }
    let count: u64 = c
        .query_row("SELECT COUNT(*) FROM session_participant_facts", [], |r| {
            r.get(0)
        })
        .map_err(|_| Error::storage())?;
    if count >= store.limits().operation_receipts {
        return Err(Error::new(
            "capacity-exceeded",
            "Participant lifecycle fact capacity exhausted",
        ));
    }
    c.execute(
        "INSERT INTO session_participant_facts VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            id,
            session.conversation_id,
            session.id,
            pid,
            epoch,
            kind,
            serde_json::to_string(&data).map_err(|_| Error::storage())?,
            serde_json::to_string(&members).map_err(|_| Error::storage())?
        ],
    )
    .map_err(|_| Error::storage())?;
    c.execute("INSERT INTO session_connected_presence VALUES(?1,?2,?3,?4,?5) ON CONFLICT(session_id,participant_id,membership_epoch) DO UPDATE SET state=excluded.state,fact_id=excluded.fact_id",params![session.id,pid,epoch,if kind=="session_participant_joined"{"joined"}else{"left"},id]).map_err(|_|Error::storage())?;
    let correlation: Option<(String, String)> = c
        .query_row(
            "SELECT actor,operation_id FROM journal_context WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    crate::events::session_journal::SessionJournal {
        conversation: &session.conversation_id,
        kind,
        revision: session.revision,
        data: serde_json::json!({"source_kind":"session","source_id":session.id,"session_id":session.id,"participant_id":pid,"participant_fact_id":id,"participant_fact":data}),
        source: serde_json::json!({"kind":"connect-session-lifecycle","correlation_id":id}),
        record: None,
    }
    .append(
        c,
        members.iter().map(|member| {
            (member.identity_id.as_str(), Some((member.participant_id.as_str(), member.membership_epoch)))
        }),
        correlation.as_ref().map(|(owner, operation)| (owner.as_str(), operation.as_str())),
    )
}
pub(crate) fn joined(
    c: &Connection,
    store: &Store,
    origin: &NativeMediaOrigin,
    flow: &NativeConnectionFlowFact,
) -> Result<()> {
    observed_join(
        c,
        store,
        origin.conversation_id(),
        origin.session_id(),
        origin.participant_id(),
        origin.membership_epoch(),
        origin.connection_id(),
        flow.observed_at_millis,
    )
}
/// Metadata only, called after current authority and actual ready proof validation.
pub(crate) fn observed_join(
    c: &Connection,
    store: &Store,
    cid: &str,
    sid: &str,
    pid: &str,
    epoch: u64,
    connection: &str,
    at: i64,
) -> Result<()> {
    let Some((subject, participant)) = appearance::join(c, cid, sid, pid, epoch, connection, at)?
    else {
        return Ok(());
    };
    commit_join(c, store, sid, connection, subject, participant, |_| true)
}

pub(crate) fn session_joined(
    c: &Connection,
    store: &Store,
    origin: &NativeMediaOrigin,
    fact: &NativeConnectionFlowFact,
    view: &crate::PeerConnectionProjection,
    audience: &crate::OfferAudience,
) -> Result<()> {
    let Some((subject, participant)) =
        appearance::session_join(c, origin, view, fact.observed_at_millis)?
    else {
        return Ok(());
    };
    commit_join(c, store, origin.session_id(), origin.connection_id(), subject, participant,
        |member| audience.addressed_to(member))
}

fn commit_join(
    c: &Connection,
    store: &Store,
    sid: &str,
    connection: &str,
    subject: MemberView,
    participant: SessionJoinedParticipant,
    allowed: impl Fn(&MemberView) -> bool,
) -> Result<()> {
    let cid = &subject.conversation_id;
    let epoch = subject.membership_epoch;
    c.execute(
        "UPDATE sessions SET state_revision=state_revision+1,updated_at=?2 WHERE id=?1",
        params![sid, crate::now()],
    )
    .map_err(|_| Error::storage())?;
    let data = JournalData::SessionParticipantJoined(SessionParticipantJoined {
        fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
        session: crate::session_control::view(c, cid, sid)?,
        membership_epoch: epoch,
        participant,
        via_connection: connection.into(),
    });
    append(c, store, data, &subject, allowed)
}
/// Runs inside the mutation/observed-retirement transaction, never from silence.
/// Sufficient same-transaction witness that reconcile cannot mutate lifecycle
/// rows. The caller holds the complete Conversation/member Reads through DML.
pub(crate) fn reconcile_is_unchanged(c: &Connection, store: &Store, sid: &str) -> Result<bool> {
    if !crate::session_reconnect::connected_now(c, store, sid)? {
        // No actual loss mutation exists before a started reconnect boundary.
        // This is a DML absence witness, never a fabricated connected lifetime.
        let loss: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_reconnect_boundaries b JOIN session_started_facts f ON f.session_id=b.session_id JOIN sessions s ON s.id=b.session_id WHERE b.session_id=?1 AND b.lost_at_millis IS NULL AND s.state='active')",
            [sid], |r|r.get(0),
        ).map_err(|_|Error::storage())?;
        if loss {
            return Ok(false);
        }
    }
    Ok(!has_departed_presence(c, store, sid)?)
}

/// Read-only withdrawal witness for the existing bounded lifecycle sweep.
/// A valid replacement preserves only a previously observed appearance; it
/// does not enter connected_now or manufacture readiness/Session activation.
pub(crate) fn has_departed_presence(c: &Connection, store: &Store, sid: &str) -> Result<bool> {
    Ok(appearance_wake(c, store, sid)?.0)
}

/// Whether an appearance needs immediate reconciliation, and the next
/// expiry (Unix milliseconds) of a claim that is protecting an appearance.
pub(crate) fn appearance_wake(
    c: &Connection,
    store: &Store,
    sid: &str,
) -> Result<(bool, Option<i64>)> {
    let mut statement=c.prepare_cached(
        "SELECT presence.participant_id,presence.membership_epoch,EXISTS(SELECT 1 FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN sessions s ON s.id=sp.session_id WHERE sp.session_id=presence.session_id AND sp.participant_id=presence.participant_id AND sp.membership_epoch=presence.membership_epoch AND sp.state='present' AND s.state IN ('accepted','ready','active')) FROM session_connected_presence presence WHERE presence.session_id=?1 AND presence.state='joined' AND NOT EXISTS(SELECT 1 FROM connections c WHERE c.session_id=presence.session_id AND c.participant_id=presence.participant_id AND c.membership_epoch=presence.membership_epoch AND c.state NOT IN ('retired','failed','interrupted'))",
    ).map_err(|_|Error::storage())?;
    let missing = statement
        .query_map([sid], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .map_err(|_| Error::storage())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| Error::storage())?;
    // Explicit departure also withdraws an appearance even if a stale route
    // still exists. Keep that original admitted-condition separately.
    let departed:bool=c.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_connected_presence presence WHERE presence.session_id=?1 AND presence.state='joined' AND NOT EXISTS(SELECT 1 FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN sessions s ON s.id=sp.session_id WHERE sp.session_id=presence.session_id AND sp.participant_id=presence.participant_id AND sp.membership_epoch=presence.membership_epoch AND sp.state='present' AND s.state IN ('accepted','ready','active')))",
        [sid],|row|row.get(0),
    ).map_err(|_|Error::storage())?;
    if departed {
        return Ok((true, None));
    }
    let mut next = None;
    for (participant, epoch, admitted) in missing {
        if !admitted {
            return Ok((true, None));
        }
        if store.require_runtime_owner()?.session_offers.attached(sid, Some((&participant, epoch)))? {
            continue;
        }
        let Some(until) =
            crate::transitions::joined_presence_until(c, store, sid, &participant, epoch)?
        else {
            return Ok((true, None));
        };
        let deadline = until.saturating_mul(1_000);
        next = Some(next.map_or(deadline, |held: i64| held.min(deadline)));
    }
    Ok((false, next))
}

/// Runs inside the mutation/observed-retirement transaction, never from silence.
pub(crate) fn reconcile(
    c: &Connection,
    store: &Store,
    cid: &str,
    sid: &str,
    reason: Option<(&str, &str)>,
) -> Result<()> {
    crate::session_reconnect::observe_loss(c, store, sid, chrono::Utc::now().timestamp_millis())?;
    let mut q=c.prepare("SELECT participant_id,membership_epoch,fact_id FROM session_connected_presence WHERE session_id=?1 AND state='joined' ORDER BY participant_id").map_err(|_|Error::storage())?;
    let rows = q
        .query_map([sid], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, u64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(|_| Error::storage())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::storage())?;
    for (pid, epoch, old) in rows {
        let admitted:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM session_participants sp JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch AND p.active=1 JOIN sessions s ON s.id=sp.session_id WHERE sp.session_id=?1 AND sp.participant_id=?2 AND sp.membership_epoch=?3 AND sp.state='present' AND s.state IN ('accepted','ready','active'))",params![sid,pid,epoch],|r|r.get(0)).map_err(|_|Error::storage())?;
        let live:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM connections WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND state NOT IN ('retired','failed','interrupted'))",params![sid,pid,epoch],|r|r.get(0)).map_err(|_|Error::storage())?;
        if admitted
            && (live
                || store.require_runtime_owner()?.session_offers.attached(sid, Some((&pid, epoch)))?
                || crate::transitions::native_replacement_preserves_joined_presence(
                    c, store, sid, &pid, epoch,
                )?)
        {
            continue;
        }
        let (original, members) = stored(c, cid, sid, &old)?;
        let subject = members
            .iter()
            .find(|m| m.participant_id == pid && m.membership_epoch == epoch)
            .ok_or_else(Error::storage)?;
        let why = reason
            .filter(|(target, _)| *target == pid || *target == "*")
            .map(|(_, r)| r)
            .unwrap_or("all-connections-ended");
        appearance::leave(original, cid, sid, &pid, epoch, &old, !admitted || !live)?;
        c.execute(
            "UPDATE sessions SET state_revision=state_revision+1,updated_at=?2 WHERE id=?1",
            params![sid, crate::now()],
        )
        .map_err(|_| Error::storage())?;
        append(
            c,
            store,
            JournalData::SessionParticipantLeft(SessionParticipantLeft {
                fact_id: format!("spf_{}", uuid::Uuid::new_v4().simple()),
                session: crate::session_control::view(c, cid, sid)?,
                participant_id: pid,
                membership_epoch: epoch,
                left_at: crate::now(),
                reason: why.into(),
            }),
            subject,
            |member| members.iter().any(|original| original.participant_id == member.participant_id
                && original.membership_epoch == member.membership_epoch
                && original.identity_id == member.identity_id),
        )?;
    }
    Ok(())
}
pub(crate) fn participant_departed(
    c: &Connection,
    store: &Store,
    member: &MemberView,
    reason: &str,
) -> Result<()> {
    let mut sessions=c.prepare("SELECT session_id FROM session_connected_presence WHERE participant_id=?1 AND membership_epoch=?2 AND state='joined'").map_err(|_|Error::storage())?;
    let ids = sessions
        .query_map(
            params![member.participant_id, member.membership_epoch],
            |r| r.get::<_, String>(0),
        )
        .map_err(|_| Error::storage())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::storage())?;
    for sid in ids {
        reconcile(
            c,
            store,
            &member.conversation_id,
            &sid,
            Some((&member.participant_id, reason)),
        )?;
    }
    Ok(())
}
fn stored(
    c: &Connection,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<(JournalData, Vec<MemberView>)> {
    let row:Option<(String,String)>=c.query_row("SELECT fact_json,audience_json FROM session_participant_facts WHERE fact_id=?1 AND conversation_id=?2 AND session_id=?3",params![id,cid,sid],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
    let (raw, audience) = row.ok_or_else(Error::forbidden)?;
    Ok((
        serde_json::from_str(&raw).map_err(|_| Error::storage())?,
        serde_json::from_str(&audience).map_err(|_| Error::storage())?,
    ))
}
pub(crate) fn read(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
    live: bool,
) -> Result<JournalData> {
    actor.require("session_get")?;
    crate::audience::require_original(c, actor, cid, ContentKind::Session, sid)?;
    let (data, members) = stored(c, cid, sid, id)?;
    let (_, _, pid, epoch, kind) = fields(&data)?;
    let own = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if !members.iter().any(|m| {
        m.participant_id == own.participant_id && m.membership_epoch == own.membership_epoch
    }) || members
        .iter()
        .any(|m| !actor.permits_recipient(&m.identity_id))
    {
        return Err(Error::forbidden());
    }
    if let JournalData::SessionParticipantJoined(v) = &data {
        if !crate::connection_control::private_consultation::visible(c, actor, &v.via_connection)? {
            return Err(Error::forbidden());
        }
    }
    if live {
        let current:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM session_connected_presence WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3 AND fact_id=?4 AND state=?5)",params![sid,pid,epoch,id,if kind=="session_participant_joined"{"joined"}else{"left"}],|r|r.get(0)).map_err(|_|Error::storage())?;
        if !current {
            return Err(Error::forbidden());
        }
        if kind == "session_participant_joined"
            && !matches!(
                crate::session_control::view(c, cid, sid)?.state.as_str(),
                "accepted" | "ready" | "active"
            )
        {
            return Err(Error::forbidden());
        }
    }
    Ok(data)
}
pub(crate) fn scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<Vec<AuthorityScope>> {
    read(c, actor, cid, sid, id, true)?;
    let (_, members) = stored(c, cid, sid, id)?;
    let mut scopes = crate::authority_admission::conversation_scopes(c, cid, AuthorityMode::Read)?;
    for member in members {
        scopes.push(AuthorityScope::identity(
            &member.identity_id,
            AuthorityMode::Read,
        )?);
    }
    AuthorityScope::merged(&scopes)
}
impl Store {
    pub fn session_participant_fact_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<JournalData> {
        let PeerCommand::SessionParticipantFactRead {
            conversation_id,
            session_id,
            fact_id,
        } = &proof.request.command
        else {
            return Err(Error::forbidden());
        };
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        if !self.authority_covers(
            Self::peer_scopes(proof),
            &scopes(&c, &actor, conversation_id, session_id, fact_id)?,
        ) {
            return Err(Error::forbidden());
        }
        read(&c, &actor, conversation_id, session_id, fact_id, true)
    }
    pub fn session_lifecycle_hint_watermark(&self) -> Result<u64> {
        self.require_runtime_owner()?;
        self.connection()?
            .query_row(
                "SELECT COALESCE(MAX(sequence),0) FROM session_lifecycle_hints",
                [],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())
    }
    /// Trusted metadata templates, not delivery grants. Bounded source order.
    pub fn session_lifecycle_hint_page(
        &self,
        after: u64,
    ) -> Result<Vec<(u64, String, JournalData, Vec<String>)>> {
        let owner = self.require_runtime_owner()?;
        // Template polling is not an authorization boundary. Use a separate
        // bounded committed read snapshot so idle background work cannot make
        // an actual media/control try_connection fail on our foreground mutex.
        let snapshot = self.session_readers.lifecycle()?;
        let _facts = crate::authority_facts::Interval::begin(&snapshot, Some(&owner));
        crate::authority_facts::steady(&snapshot, |c| {
            let mut q=c.prepare("SELECT sequence,kind,fact_id,conversation_id,session_id FROM session_lifecycle_hints WHERE sequence>?1 ORDER BY sequence LIMIT 16").map_err(|_|Error::storage())?;
            let rows = q
                .query_map([after], |r| {
                    Ok((
                        r.get::<_, u64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .map_err(|_| Error::storage())?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| Error::storage())?;
            rows.into_iter()
                .map(|(seq, kind, id, cid, sid)| {
                    if kind == "record_ready" {
                        let (fact, members) =
                            crate::records::readiness::stored(c, &cid, &sid, &id)?;
                        Ok((
                            seq,
                            cid,
                            JournalData::Record(fact),
                            members.into_iter().map(|(id, _, _)| id).collect(),
                        ))
                    } else if kind == "session_ended" {
                        let (fact, members) =
                            crate::session_terminal_lifecycle::stored(c, &cid, &sid)?;
                        Ok((
                            seq,
                            cid,
                            JournalData::SessionEnded(fact),
                            members.into_iter().map(|(id, _, _)| id).collect(),
                        ))
                    } else if kind == "session_started" {
                        let (fact, members) = crate::session_lifecycle::stored(c, &cid, &sid)?;
                        let targets = members.into_iter().map(|m| m.identity_id).collect();
                        Ok((seq, cid, JournalData::SessionStarted(fact), targets))
                    } else {
                        let (data, members) = stored(c, &cid, &sid, &id)?;
                        Ok((
                            seq,
                            cid,
                            data,
                            members.into_iter().map(|m| m.identity_id).collect(),
                        ))
                    }
                })
                .collect()
        })
    }
}
