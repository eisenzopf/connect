//! One immutable public participant binding per issuer or invited target.
//! The only mutation is a transition from pending to one resolution.
use crate::{
    check::{self, storage},
    membership::SessionRoster,
    session_invitations::{Action, Member, Origin, Original, Request, Target},
    Error, PrincipalKey, Reads, Result, Tx, MAX_MEMBERS,
};
use rusqlite::{params_from_iter, ToSql};
use std::collections::BTreeMap;

pub(crate) fn retained(key: &str) -> String {
    format!("EXISTS (SELECT 1 FROM durable_session_invitees WHERE issue_op_k={key} OR resolved_op_k={key})")
}

pub(crate) type Slots = BTreeMap<PrincipalKey, Slot>;

/// Seek the immutable invitation ID first. The two latest-appearance seeks
/// use the partial index, even after many reinvites of the same participant.
/// A decision is anchored at the actor's appearance *before* that decision.
pub(crate) fn target_sql() -> &'static str {
    static QUERY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    QUERY.get_or_init(|| {
        format!(
            "SELECT i.issue_op_k,i.issued_revision,i.principal_k,i.participant_id,i.epoch,
                o.operation_id,a.outcome,m.invitation_revision,m.invitation_terminal_op_k,
                t.resolved_op_k,d.command,d.operation_id,r.outcome,
                actor.issue_op_k,actor.principal_k,actor.participant_id,actor.epoch
         FROM durable_session_invitees i INDEXED BY durable_invitation_name
         CROSS JOIN durable_session_invitees t ON t.issue_op_k=i.issue_op_k
           AND t.principal_k=?2 AND t.participant_id=?3 AND t.epoch=?4
           AND t.session_k=i.session_k AND t.invitation_id IS NULL
           AND t.issued_revision=i.issued_revision
         JOIN {issues} o ON o.op_k=i.issue_op_k AND o.owner_k=i.principal_k
           AND o.session_k=?5 AND o.journal_conversation_k=?6 AND o.tenant_k=?7
         JOIN {outcomes} a ON a.op_k=i.issue_op_k
         JOIN {members} m ON m.session_k=?5 AND m.conversation_k=?6 AND m.tenant_k=?7
           AND m.principal_k=t.principal_k AND m.epoch=t.epoch
         JOIN {members} issuer ON issuer.session_k=?5 AND issuer.conversation_k=?6
           AND issuer.tenant_k=?7 AND issuer.principal_k=i.principal_k AND issuer.epoch=i.epoch
         LEFT JOIN {decisions} d ON d.op_k=t.resolved_op_k AND d.session_k=?5
           AND d.journal_conversation_k=?6 AND d.tenant_k=?7
         LEFT JOIN {outcomes} r ON r.op_k=d.op_k
         LEFT JOIN durable_session_invitees actor ON actor.principal_k=d.owner_k
           AND actor.issue_op_k=(SELECT issue_op_k FROM durable_session_invitees
                WHERE session_k=?5 AND principal_k=d.owner_k AND issue_op_k<d.op_k
                  AND (invitation_id IS NULL OR issued_revision=0)
                ORDER BY issue_op_k DESC LIMIT 1)
         WHERE i.invitation_id=?1 AND i.session_k=?5
           AND (t.resolved_op_k IS NOT NULL OR (m.invitation_terminal_op_k IS NULL
             AND NOT EXISTS (SELECT 1 FROM durable_session_invitees
                  WHERE session_k=?5 AND principal_k=?2 AND issue_op_k>i.issue_op_k
                    AND (invitation_id IS NULL OR issued_revision=0))))",
            issues = crate::operations::SESSION_ISSUES,
            outcomes = crate::operations::SESSION_OFFERS,
            members = crate::membership::SESSION_MEMBERS,
            decisions = crate::operations::SESSION_DECISIONS,
        )
    })
}

/// Every additional issue must preserve the Session's original negotiation
/// even if the creator later lost their membership.
pub(crate) fn initial_offer(reads: &Reads<'_>, session: i64) -> Result<Vec<u8>> {
    let sql = format!(
        "SELECT a.outcome FROM durable_session_invitees i
        JOIN {} a ON a.op_k=i.issue_op_k WHERE i.session_k=?1
        AND i.invitation_id IS NOT NULL AND i.issued_revision=0",
        crate::operations::SESSION_OFFERS
    );
    reads
        .sql
        .query_row(&sql, [session], |r| r.get(0))
        .map_err(storage)
}

pub(crate) struct Slot {
    pub member: Member,
    pub issue: i64,
    pub source: Origin,
    pub creator: bool,
    pub resolved: Option<i64>,
}
impl Slot {
    pub fn target(&self) -> Target {
        Target {
            member: self.member.clone(),
            source: self.source.clone(),
        }
    }
    pub(crate) fn pending(&self) -> bool {
        !self.creator && self.resolved.is_none()
    }
}

fn tuples(pattern: &str, n: usize) -> String {
    std::iter::repeat_n(pattern, n)
        .collect::<Vec<_>>()
        .join(",")
}

pub(crate) fn write(
    tx: &mut Tx<'_>,
    request: &Request,
    op: i64,
    revision: u64,
    slots: &Slots,
) -> Result<()> {
    let session = request.original.session.get();
    let actor = &request.original.actor;
    match &request.action {
        Action::Issue {
            invitation_id,
            targets,
            ..
        } => {
            let mut values: Vec<&dyn ToSql> = vec![&op, &session, &revision, invitation_id];
            let mut sql=String::from("INSERT INTO durable_session_invitees(issue_op_k,session_k,issued_revision,invitation_id,principal_k,participant_id,epoch) VALUES (?1,?2,?3,?4,?,?,?),");
            sql.push_str(&tuples("(?1,?2,?3,NULL,?,?,?)", targets.len()));
            for member in std::iter::once(actor).chain(targets) {
                values.extend([
                    &member.principal.key as &dyn ToSql,
                    &member.participant,
                    &member.epoch,
                ]);
            }
            let n = tx
                .sql
                .execute(&sql, params_from_iter(values))
                .map_err(|e| {
                    if check::is_unique_violation(&e) {
                        Error::Conflict("invitation ID already issued")
                    } else {
                        storage(e)
                    }
                })?;
            if n != targets.len() + 1 {
                return Err(Error::Storage);
            }
            tx.bytes += invitation_id.len()
                + std::iter::once(actor)
                    .chain(targets)
                    .map(|m| 48 + m.participant.len())
                    .sum::<usize>();
        }
        Action::Cancel { .. } | Action::Decline { .. } => {
            let all = matches!(&request.action, Action::Cancel { .. });
            let keys: Vec<_> = slots
                .values()
                .filter(|s| s.pending() && (all || s.member == *actor))
                .map(|s| (s.issue, s.member.principal.get()))
                .collect();
            if keys.is_empty() {
                return Err(Error::Conflict("no pending invitation"));
            }
            let sql = format!(
                "UPDATE durable_session_invitees SET resolved_op_k=?1
                WHERE session_k=?2 AND invitation_id IS NULL AND resolved_op_k IS NULL
                  AND (issue_op_k,principal_k) IN (VALUES {})",
                tuples("(?,?)", keys.len())
            );
            let args = [op, session]
                .into_iter()
                .chain(keys.iter().flat_map(|(a, b)| [*a, *b]));
            let changed = tx
                .sql
                .execute(&sql, params_from_iter(args))
                .map_err(storage)?;
            if changed != keys.len() {
                return Err(Error::Conflict("invitation target changed"));
            }
            tx.bytes += 8 * changed;
        }
    }
    Ok(())
}

pub(crate) fn current(
    reads: &Reads<'_>,
    origin: &Original,
    roster: &SessionRoster,
) -> Result<Slots> {
    let keys: Vec<_> = roster
        .members
        .iter()
        .map(|(p, epoch)| (p.get(), *epoch as i64))
        .collect();
    lookup(reads, origin, &keys, true)
}

/// For fresh commands seek the latest issued appearance in each current
/// membership. Historical receipts instead seek their frozen operation keys.
pub(crate) fn lookup(
    reads: &Reads<'_>,
    origin: &Original,
    keys: &[(i64, i64)],
    latest: bool,
) -> Result<Slots> {
    if keys.is_empty() || keys.len() > MAX_MEMBERS {
        return Err(Error::Storage);
    }
    let source = if latest {
        "(SELECT newest.issue_op_k FROM durable_session_invitees newest
           WHERE newest.session_k=:sid AND newest.principal_k=g.principal_k
           AND (newest.invitation_id IS NULL OR newest.issued_revision=0)
           ORDER BY newest.issue_op_k DESC LIMIT 1)"
    } else {
        "g.ref"
    };
    let epoch = if latest { "AND t.epoch=g.ref" } else { "" };
    // The bounded grant set must be the outer loop. An ordinary JOIN can
    // instead scan the Session's historical issues once per current grant.
    let sql=format!("WITH wanted(principal_k,ref) AS (VALUES {})
        SELECT t.principal_k,t.participant_id,t.epoch,t.issue_op_k,t.issued_revision,
               t.invitation_id IS NOT NULL,t.resolved_op_k,
               issuer.principal_k,issuer.participant_id,issuer.epoch,issuer.invitation_id,o.operation_id
        FROM wanted g CROSS JOIN durable_session_invitees t ON t.issue_op_k={source}
          AND t.principal_k=g.principal_k AND t.session_k=:sid {epoch}
        JOIN {} o ON o.op_k=t.issue_op_k AND o.session_k=t.session_k AND o.tenant_k=:tenant AND o.journal_conversation_k=:cid
        JOIN durable_session_invitees issuer ON issuer.issue_op_k=t.issue_op_k AND issuer.principal_k=o.owner_k
         AND issuer.session_k=t.session_k AND issuer.issued_revision=t.issued_revision AND issuer.invitation_id IS NOT NULL
        WHERE t.invitation_id IS NULL OR t.issued_revision=0",
        tuples("(?,?)",keys.len()),crate::operations::SESSION_ISSUES);
    let tenant = origin.actor.principal.tenant();
    let args = keys.iter().flat_map(|(a, b)| [*a, *b]).chain([
        origin.session.get(),
        tenant.get(),
        origin.conversation.get(),
    ]);
    let mut stmt = reads.sql.prepare(&sql).map_err(storage)?;
    let rows = stmt
        .query_map(params_from_iter(args), |r| {
            let member = |i: usize| -> rusqlite::Result<Member> {
                Ok(Member {
                    principal: PrincipalKey::new(tenant, r.get(i)?),
                    participant: r.get(i + 1)?,
                    epoch: r.get(i + 2)?,
                })
            };
            Ok(Slot {
                member: member(0)?,
                issue: r.get(3)?,
                creator: r.get(5)?,
                resolved: r.get(6)?,
                source: Origin {
                    issuer: member(7)?,
                    invitation_id: r.get(10)?,
                    operation_id: r.get(11)?,
                    revision: r.get(4)?,
                },
            })
        })
        .map_err(storage)?;
    let mut result = Slots::new();
    for row in rows {
        let slot = row.map_err(storage)?;
        if result.insert(slot.member.principal, slot).is_some() {
            return Err(Error::Storage);
        }
    }
    Ok(result)
}
