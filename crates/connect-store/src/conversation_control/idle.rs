//! The runtime owns deadline scheduling. This keyed transition still
//! closes the conversation and writes its authorized recipients atomically.
use super::*;
use grants::idle_rule::Timer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleDecision {
    Inactive,
    Later(i64),
    Blocked,
    Closed,
}

/// A stale wake never selects anything by age alone. Only this original
/// may be closed and the policy, activity and blockers are current at commit.
const CHECK: &str = "SELECT
    MAX(v.opened_at,
        COALESCE((SELECT MAX(accepted_at) FROM messages WHERE conversation_id=v.id),v.opened_at),
        COALESCE(?2,v.opened_at)
    ) + v.idle_close_secs,
    ?3
    OR EXISTS(SELECT 1 FROM sip_legs WHERE conversation_id=v.id AND state NOT IN ('ended','cancelled','failed','forbidden'))
    OR EXISTS(SELECT 1 FROM operations WHERE conversation_id=v.id AND ledger_version=1 AND state NOT IN ('completed','cancelled','failed'))
    FROM conversations v WHERE v.id=?1 AND v.closed=0 AND v.policy='ephemeral' AND v.idle_close_secs IS NOT NULL";

fn deadline(c: &Connection, cid: &str, last: Option<i64>, room: &grants::RoomInfo) -> Result<i64> {
    let timeout =
        i64::try_from(room.idle.ok_or_else(Error::storage)?).map_err(|_| Error::storage())?;
    let activity = crate::messages::journal::last_activity(c, cid)?;
    room.created
        .max(last.unwrap_or_default())
        .max(activity.unwrap_or_default())
        .checked_add(timeout)
        .ok_or_else(Error::storage)
}
fn schedule(
    c: &Connection,
    cid: &str,
    due: &mut Option<grants::idle::Due>,
) -> Result<Option<IdleDecision>> {
    if crate::session_media::fenced(c, cid)? {
        return Ok(Some(IdleDecision::Inactive));
    }
    let mut last = None;
    let mut live = false;
    let external = crate::voice::journal::installed(c)
        .map(|index| index.busy(cid))
        .transpose()?
        .unwrap_or(false);
    for sid in crate::runtime_membership::conversation_sessions(c, cid)? {
        let session = crate::session_control::view(c, cid, &sid)?;
        last = Some(session.updated_at.max(last.unwrap_or_default()));
        live |= !matches!(
            session.state.as_str(),
            "ended" | "rejected" | "cancelled" | "failed"
        );
    }
    if let Some(index) = grants::index(c) {
        if grants::address_key(&index, cid)?.is_none() {
            return Ok(Some(IdleDecision::Inactive));
        }
        let info = grants::room(c, cid)?;
        if info.closed || info.policy != "ephemeral" {
            return Ok(Some(IdleDecision::Inactive));
        }
        let at = deadline(c, cid, last, &info)?;
        if at > crate::now() {
            return Ok(Some(IdleDecision::Later(at)));
        }
        let pending = external || crate::sessions::pending_bootstrap_operation(c, cid)?;
        if live || pending {
            return Ok(Some(IdleDecision::Blocked));
        }
        let installed = crate::operations::application::installed(c).ok_or_else(Error::storage)?;
        let timer = Timer {
            tenant: installed.identities.tenant_address(&info.tenant)?,
            room: info.key,
            revision: info.revision,
            deadline: at,
        };
        *due = Some(grants::idle::Due {
            timer,
            closed: info.closed,
            no_pending: !pending,
            empty: !live,
        });
        return Ok(None);
    }
    let read = c
        .query_row(CHECK, rusqlite::params![cid, last, live || external], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?))
        })
        .optional()
        .map_err(|_| Error::storage())?;
    Ok(match read {
        None => Some(IdleDecision::Inactive),
        Some((at, _)) if at > crate::now() => Some(IdleDecision::Later(at)),
        Some((_, true)) => Some(IdleDecision::Blocked),
        Some(_) => None,
    })
}

/// A refused writer keeps its scope names and the exact blocked name.
/// No grant, SQLite transaction or roster lock crosses the wait.
pub struct IdleAdmission {
    id: String,
    scopes: Vec<AuthorityScope>,
    armed: Option<Timer>,
    waiting: Option<AuthorityScope>,
    manager: std::sync::Weak<crate::authority_fences::Manager>,
}

impl IdleAdmission {
    /// Blocking background lane only. A changed scope can resume immediately.
    pub fn wait_for_release(&mut self) -> Result<()> {
        if let Some(scope) = self.waiting.take() {
            self.manager
                .upgrade()
                .ok_or_else(Error::forbidden)?
                .wait_idle_writer(scope)?;
        }
        Ok(())
    }
}

impl Store {
    /// Startup and overflow only. The immutable primary key avoids offsets.
    pub fn idle_deadlines_after(&self, after: i64) -> Result<Vec<(i64, String, i64)>> {
        self.require_runtime_owner()?;
        let db = self.connection()?;
        if let Some(index) = grants::index(&db) {
            return grants::idle_page(&index, after);
        }
        let mut q = db
            .prepare_cached(
                "SELECT conversation_k,id,opened_at+idle_close_secs
            FROM conversations WHERE conversation_k>?1 AND closed=0 AND policy='ephemeral'
            AND idle_close_secs IS NOT NULL ORDER BY conversation_k LIMIT 256",
            )
            .map_err(|_| Error::storage())?;
        let rows = q
            .query_map([after], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(|_| Error::storage())?;
        rows.collect::<rusqlite::Result<_>>()
            .map_err(|_| Error::storage())
    }

    /// Trusted timer input. Any delay or obstruction is returned to the owner.
    pub fn check_idle_conversation(&self, cid: &str) -> Result<IdleDecision> {
        self.check_idle_conversation_waiting(cid, &mut None)
    }

    /// Remember contention at the failed scope and release every partial
    /// grant. A fresh precommit read still checks all scopes and blockers.
    pub fn check_idle_conversation_waiting(
        &self,
        cid: &str,
        pending: &mut Option<IdleAdmission>,
    ) -> Result<IdleDecision> {
        self.require_runtime_owner()?;
        let mut admission = if let Some(held) = pending.take() {
            if held.id != cid {
                return Err(Error::forbidden());
            }
            held
        } else {
            let c = self.connection()?;
            let mut due = None;
            if let Some(decision) = schedule(&c, cid, &mut due)? {
                return Ok(decision);
            }
            let scopes =
                crate::authority_admission::conversation_scopes(&c, cid, AuthorityMode::Write)?;
            IdleAdmission {
                id: cid.to_owned(),
                armed: due.map(|d| d.timer),
                scopes,
                waiting: None,
                manager: std::sync::Arc::downgrade(&self.authority),
            }
        };
        if !admission
            .manager
            .ptr_eq(&std::sync::Arc::downgrade(&self.authority))
        {
            return Err(Error::forbidden());
        }
        let guard = match self
            .authority
            .try_idle_writer(&admission.scopes, &mut admission.waiting)
        {
            Ok(guard) => guard,
            Err(_) if admission.waiting.is_some() => {
                *pending = Some(admission);
                return Ok(IdleDecision::Blocked);
            }
            Err(error) => return Err(error),
        };
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        self.require_runtime_owner()?;
        let mut due = None;
        if let Some(decision) = schedule(&tx, cid, &mut due)? {
            return Ok(decision);
        }
        let scopes =
            crate::authority_admission::conversation_scopes(&tx, cid, AuthorityMode::Write)?;
        let current = due.as_ref().map(|d| d.timer);
        if !self.authority_covers(&guard, &scopes) || current != admission.armed {
            // The committed scope changed between admission and the
            // transaction. The new scope itself is the wake.
            admission.scopes = scopes;
            admission.armed = current;
            *pending = Some(admission);
            return Ok(IdleDecision::Blocked);
        }
        if let Some(due) = due {
            grants::idle::commit(
                self,
                tx,
                cid,
                admission.armed.ok_or_else(Error::storage)?,
                due,
            )?;
            return Ok(IdleDecision::Closed);
        }
        crate::sessions::ensure_conversation_closable(&tx, cid)?;
        let mut recipients=tx.prepare("SELECT identity_id FROM participants WHERE conversation_id=?1 AND active=1 ORDER BY identity_id").map_err(|_|Error::storage())?;
        let ids = recipients
            .query_map([cid], |r| r.get::<_, String>(0))
            .map_err(|_| Error::storage())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Error::storage())?;
        drop(recipients);
        if !capacity(&tx, ids.len() as u64, 0, self)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Conversation policy journal capacity exceeded",
            ));
        }
        tx.execute(
            "UPDATE conversations SET closed=1,reason_code=0,reason='idle timeout' WHERE id=?1",
            [cid],
        )
        .map_err(|_| Error::storage())?;
        insert_events(
            &tx,
            ids.iter().map(String::as_str),
            cid,
            "conversation_closed",
            None,
        )?;
        self.require_runtime_owner()?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(IdleDecision::Closed)
    }
}
