//! One authorized audience query per change, even for a batch of departures.
//! A departed subject remains bound to its original epoch in the journal.
use super::*;

pub(super) fn current(c: &Connection, cid: &str, sid: &str) -> Result<Vec<MemberView>> {
    let mut q = c.prepare_cached(
        "SELECT p.participant_id,p.identity_id,p.kind,p.role,p.membership_epoch,p.removal_reason,
                p.conversation_id=?2 AND p.tenant_id=i.tenant_id AND room.id IS NOT NULL
         FROM session_participants sp
         JOIN participants p ON p.participant_id=sp.participant_id
           AND p.membership_epoch=sp.membership_epoch AND p.active=1
         JOIN identities i ON i.id=p.identity_id AND i.revoked=0
         LEFT JOIN conversations room ON room.id=?2 AND room.tenant_id=p.tenant_id
         WHERE sp.session_id=?1 AND sp.state IN ('present','left') ORDER BY p.participant_id"
    ).map_err(|_| Error::storage())?;
    let mut members = Vec::new();
    let mut rows = q.query(params![sid, cid]).map_err(|_| Error::storage())?;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        if !row.get::<_, bool>(6).map_err(|_| Error::storage())? {
            return Err(Error::forbidden());
        }
        let kind: String = row.get(2).map_err(|_| Error::storage())?;
        members.push(MemberView {
            participant_id: row.get(0).map_err(|_| Error::storage())?,
            identity_id: row.get(1).map_err(|_| Error::storage())?,
            conversation_id: cid.into(),
            kind: serde_json::from_value(serde_json::Value::String(kind))
                .map_err(|_| Error::storage())?,
            role: row.get(3).map_err(|_| Error::storage())?,
            membership_epoch: row.get(4).map_err(|_| Error::storage())?,
            active: true,
            removal_reason: row.get(5).map_err(|_| Error::storage())?,
        });
    }
    Ok(members)
}

pub(super) struct Fact {
    data: JournalData,
    members: Vec<MemberView>,
}

impl Fact {
    pub(super) fn new(
        data: JournalData,
        current: &[MemberView],
        subject: &MemberView,
        allowed: impl Fn(&MemberView) -> bool,
    ) -> Result<Self> {
        let (_, _, pid, epoch, _) = fields(&data)?;
        let present = current.iter().any(|m| {
            m.participant_id == subject.participant_id
                && m.membership_epoch == subject.membership_epoch
        });
        let members: Vec<_> = current
            .iter()
            .chain((!present).then_some(subject))
            .filter(|member| allowed(member))
            .cloned()
            .collect();
        if !members
            .iter()
            .any(|m| m.participant_id == pid && m.membership_epoch == epoch)
        {
            return Err(Error::forbidden());
        }
        Ok(Self { data, members })
    }

    fn write(self, c: &Connection, correlation: Option<(&str, &str)>) -> Result<()> {
        let Self { data, members } = self;
        let (id, session, pid, epoch, kind) = fields(&data)?;
        c.execute(
            "INSERT INTO session_participant_facts(fact_k,fact_id,conversation_id,session_id,participant_id,
               membership_epoch,kind,fact_json,audience_json) VALUES((SELECT next_k FROM next_lifecycle_key),?1,?2,?3,?4,?5,?6,?7,?8)",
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
            correlation,
        )
    }
}

pub(super) fn publish(
    c: &Connection,
    store: &Store,
    facts: Vec<Fact>,
    mut before_append: impl FnMut(&SessionView) -> Result<()>,
) -> Result<()> {
    let events = facts.iter().map(|f| f.members.len() as u64).sum();
    if !crate::conversations::capacity(c, events, 0, store)? {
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
    let (_, held) = crate::session_control::ending::budget::pending(c);
    if count
        .saturating_add(held)
        .saturating_add(facts.len() as u64)
        > store.limits().operation_receipts
    {
        return Err(Error::new(
            "capacity-exceeded",
            "Participant lifecycle fact capacity exhausted",
        ));
    }
    let correlation: Option<(String, String)> = c
        .query_row(
            "SELECT actor,operation_id FROM journal_context WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    let source = correlation
        .as_ref()
        .map(|(owner, operation)| (owner.as_str(), operation.as_str()));
    for fact in facts {
        before_append(fields(&fact.data)?.1)?;
        fact.write(c, source)?;
    }
    Ok(())
}
