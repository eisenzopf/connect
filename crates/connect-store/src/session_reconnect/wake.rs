//! Recover the live timer index once, then revisit a Session only on a
//! committed input or its next exact deadline. The metadata snapshot is
//! released before the writer rechecks authority.
use super::*;

/// Instructions to the service scheduler. These carry no media authority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reconnect {
    Idle,
    /// Recheck the current generation at this wall-clock boundary.
    At {
        millis: i64,
        /// Original permission or replacement claim needs revalidation on revocation.
        claim: bool,
    },
    /// Durable Session end committed. Core teardown may need retry.
    Ended {
        conversation: String,
    },
}

enum Work {
    Closed(String),
    Wait(Reconnect),
    Reconcile(String, Option<i64>),
}

impl Store {
    /// Startup and bounded signal overflow only. A fresh runtime must also
    /// revisit future deadlines and old-generation lifetimes.
    pub fn reconnect_seed(&self, after: &str) -> Result<Vec<String>> {
        let owner = self.require_runtime_owner()?;
        let snapshot = self.session_readers.reconnect()?;
        let _facts = crate::authority_facts::Interval::begin(&snapshot, Some(&owner));
        crate::authority_facts::steady(&snapshot, |tx| {
            crate::authority_facts::all(
                tx,
                "SELECT id FROM sessions WHERE id>?1 AND state IN ('accepted','ready','active') ORDER BY id LIMIT 64",
                params![after],
                |r| r.get(0),
            )
        })
    }

    fn reconnect_work(&self, sid: &str) -> Result<Work> {
        let owner = self.require_runtime_owner()?;
        let snapshot = self.session_readers.reconnect()?;
        let _facts = crate::authority_facts::Interval::begin(&snapshot, Some(&owner));
        crate::authority_facts::steady(&snapshot, |tx| {
            let session: Option<(String,String,Option<i64>,bool)> = tx.query_row_cached(
                "SELECT s.conversation_id,s.state,b.deadline_millis,b.session_id IS NOT NULL FROM sessions s LEFT JOIN session_reconnect_boundaries b ON b.session_id=s.id WHERE s.id=?1",
                [sid],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
            ).optional().map_err(|_| Error::storage())?;
            let Some((cid, state, deadline, boundary)) = session else {
                return Ok(Work::Wait(Reconnect::Idle));
            };
            if matches!(
                state.as_str(),
                "ended" | "failed" | "cancelled" | "rejected"
            ) {
                return Ok(Work::Closed(cid));
            }
            if !boundary {
                return Ok(Work::Wait(Reconnect::Idle));
            }
            if matches!(state.as_str(), "accepted" | "ready") {
                return Ok(
                    if crate::session_lifecycle::can_activate(tx, self, &cid, sid)?
                        || crate::session_participant_lifecycle::has_departed_presence(tx, self, sid)?
                    {
                        Work::Reconcile(cid, deadline)
                    } else {
                        Work::Wait(Reconnect::Idle)
                    },
                );
            }
            if state != "active" {
                return Ok(Work::Wait(Reconnect::Idle));
            }
            let (departed, appearance) =
                crate::session_participant_lifecycle::appearance_wake(tx, self, sid)?;
            if departed {
                return Ok(Work::Reconcile(cid, deadline));
            }
            let now = chrono::Utc::now().timestamp_millis();
            let grace = match (connected_now(tx, self, sid)?, deadline) {
                (true, None) => None,
                (false, Some(at)) if chart::in_time(now, at) => Some(at),
                (false, Some(_)) => match negotiation_until(tx, self, sid)? {
                    Some(until) if until > now => Some(until),
                    _ => return Ok(Work::Reconcile(cid, deadline)),
                },
                _ => return Ok(Work::Reconcile(cid, deadline)),
            };
            Ok(Work::Wait(
                match grace.into_iter().chain(appearance).min() {
                    Some(millis) => Reconnect::At {
                        millis,
                        claim: appearance.is_some()
                            || deadline.is_some_and(|at| !chart::in_time(now, at)),
                    },
                    None => Reconnect::Idle,
                },
            ))
        })
    }

    /// Process one specific Session. Stale or duplicate notifications for a
    /// healthy or closed Session never queue a writer.
    pub fn reconnect_turn(&self, sid: &str) -> Result<Reconnect> {
        self.reconnect_observation(sid).map(|(turn, _)| turn)
    }

    /// Also identify a Session that another command already closed. This
    /// observation is read-only. Only a newly committed loss requests Core
    /// teardown. A missing row or missing boundary is never an end witness.
    pub fn reconnect_observation(&self, sid: &str) -> Result<(Reconnect, Option<String>)> {
        match self.reconnect_work(sid)? {
            Work::Wait(wait) => Ok((wait, None)),
            Work::Closed(cid) => Ok((Reconnect::Idle, Some(cid))),
            Work::Reconcile(cid, deadline) => {
                if self.reconcile_loss(&cid, sid, Some(deadline))? {
                    return Ok((Reconnect::Ended { conversation: cid }, None));
                }
                // Re-arm from the committed loss instant, never from a retry.
                match self.reconnect_work(sid)? {
                    Work::Wait(wait) => Ok((wait, None)),
                    Work::Closed(cid) => Ok((Reconnect::Idle, Some(cid))),
                    Work::Reconcile(..) => Err(Error::new(
                        "authority-busy",
                        "Session changed during reconnection",
                    )),
                }
            }
        }
    }
}
