//! Cold retrieval by the public invitation ID and original recipient. Only
//! the sealed issuer/target pair is returned, never the other recipients.
use crate::{
    check::{self, storage},
    session_invitations::{Member, Offer, Origin, Reason},
    session_invitees,
    session_receipt::Receipt,
    Command, ConversationKey, Error, PrincipalKey, Reads, Result, SessionKey,
};
use rusqlite::{params, Row};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetKey {
    pub conversation: ConversationKey,
    pub session: SessionKey,
    pub invitation_id: String,
    pub member: Member,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetRecord {
    pub target: TargetKey,
    pub source: Origin,
    pub offer: Offer,
    /// None is the current pending invitation. Resolved records never
    /// authorize a fresh acceptance or withdrawal.
    pub decision: Option<Decision>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    pub command: Command,
    pub operation_id: Vec<u8>,
    pub actor: Member,
    pub revision: u64,
    pub reason: Reason,
}

impl Reads<'_> {
    /// One indexed read under the exact, current target and issuer epochs.
    /// The service must still check its recipient credential and action
    /// ceiling, and keep issuer/decision operation IDs private.
    pub fn session_invitation_target(&self, key: &TargetKey) -> Result<Option<TargetRecord>> {
        check::id(&key.invitation_id, "invitation ID")?;
        check::id(&key.member.participant, "target participant")?;
        if key.member.epoch == 0 || key.member.epoch > 9_007_199_254_740_991 {
            return Err(Error::Invalid("target epoch"));
        }
        let principal = key.member.principal;
        let mut stmt = self
            .sql
            .prepare_cached(session_invitees::target_sql())
            .map_err(storage)?;
        let mut rows = stmt
            .query(params![
                key.invitation_id,
                principal.get(),
                key.member.participant,
                key.member.epoch,
                key.session.get(),
                key.conversation.get(),
                principal.tenant().get()
            ])
            .map_err(storage)?;
        rows.next()
            .map_err(storage)?
            .map(|row| key.decode(row))
            .transpose()
    }
}

impl TargetKey {
    fn decode(&self, row: &Row<'_>) -> Result<TargetRecord> {
        let member = |i: usize| -> Result<Member> {
            let principal =
                PrincipalKey::new(self.member.principal.tenant(), row.get(i).map_err(storage)?);
            let participant: String = row.get(i + 1).map_err(storage)?;
            check::id(&participant, "participant").map_err(|_| Error::Storage)?;
            let epoch: u64 = row.get(i + 2).map_err(storage)?;
            if epoch == 0 {
                return Err(Error::Storage);
            }
            Ok(Member {
                principal,
                participant,
                epoch,
            })
        };
        let issue: i64 = row.get(0).map_err(storage)?;
        let source = Origin {
            invitation_id: self.invitation_id.clone(),
            revision: row.get(1).map_err(storage)?,
            issuer: member(2)?,
            operation_id: row.get(5).map_err(storage)?,
        };
        let current: u64 = row.get(7).map_err(storage)?;
        if source.revision > current || source.issuer.principal == self.member.principal {
            return Err(Error::Storage);
        }
        let target = (self.member.principal.get(), issue);
        let offer = Receipt::offer(
            &row.get::<_, Vec<u8>>(6).map_err(storage)?,
            source.revision,
            target,
        )?;
        let terminal: Option<i64> = row.get(8).map_err(storage)?;
        let decision = if let Some(op) = row.get::<_, Option<i64>>(9).map_err(storage)? {
            let command: Command = row.get(10).map_err(storage)?;
            let actor = member(14)?;
            let actor_ref = (actor.principal.get(), row.get(13).map_err(storage)?);
            let ended = terminal == Some(op);
            let (revision, reason) = Receipt::decision(
                &row.get::<_, Vec<u8>>(12).map_err(storage)?,
                ended,
                actor_ref,
                target,
            )?;
            if op <= issue
                || revision <= source.revision
                || revision > current
                || (ended && revision != current)
                || !matches!(command, Command::SessionReject | Command::SessionCancel)
                || (command == Command::SessionReject && actor != self.member)
                || (command == Command::SessionCancel && !ended)
            {
                return Err(Error::Storage);
            }
            Some(Decision {
                command,
                operation_id: row.get(11).map_err(storage)?,
                actor,
                revision,
                reason,
            })
        } else {
            None
        };
        Ok(TargetRecord {
            target: self.clone(),
            source,
            offer,
            decision,
        })
    }
}

#[test]
fn the_target_reader_uses_only_index_seeks() {
    let mut db = rusqlite::Connection::open_in_memory().unwrap();
    crate::schema::migrate(&mut db, &crate::Config::default()).unwrap();
    let mut statement = db
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {}",
            session_invitees::target_sql()
        ))
        .unwrap();
    let plan = statement
        .query_map(params!["sinv_01", 2, "recipient", 1, 1, 1, 1], |r| {
            r.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter().any(|p| p.contains("durable_invitation_name")),
        "{plan:?}"
    );
    assert_eq!(
        plan.iter()
            .filter(|p| p.contains("durable_session_latest"))
            .count(),
        2,
        "{plan:?}"
    );
    assert!(
        plan.iter()
            .all(|p| !p.contains("SCAN ") && !p.contains("TEMP B-TREE")),
        "{plan:?}"
    );
}
