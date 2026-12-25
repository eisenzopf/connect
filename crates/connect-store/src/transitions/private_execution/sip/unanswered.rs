//! The server's own release of the dials that nobody answered before a crash.
//! No request asks for it and no person stands behind it. The rule is in
//! connect-call-settlement; this file binds it to the signed chain of the call
//! and looks only when something would be refused because of such a dial.
use super::*;
use connect_call_settlement::{release_unanswered, Dial, Held, Unanswered};
use connect_durable::session_journal::MAX_FACTS;

const EVIDENCE: &str = "local_absence";

/// The server's decision, as it is signed.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Freed {
    evidence: String,
    /// The runtime that decided. It is never the call's own.
    runtime: String,
    /// The copy that decided. It is always the one that dialled.
    copy: String,
    ring_limit: u64,
}

impl Child {
    fn unanswered(
        &self,
        copy: &str,
        runtime: &str,
        at: i64,
    ) -> std::result::Result<Unanswered, Held> {
        let dial = Dial {
            call: self.facts().ok_or(Held::NotLost)?,
            answered: self.answer.is_some() || self.answered.is_some() || self.ready.is_some(),
            answer_stored_first: self.start.copy.is_some(),
            dialled_by: self.start.copy.as_deref(),
            switched_on: self.start.policy.release_unanswered,
        };
        let now = u64::try_from(at).map_err(|_| Held::NotLost)?;
        release_unanswered(&dial, copy, runtime, now)
    }

    /// Apply the signed decision. It stands in later copies too, so the names
    /// come from the decision and not from the reader.
    pub(super) fn free(&mut self, freed: &Freed, at: i64) -> Result<()> {
        let decided = self
            .unanswered(&freed.copy, &freed.runtime, at)
            .map_err(|_| Error::storage())?;
        if freed.evidence != EVIDENCE || freed.ring_limit != decided.ring_limit() {
            return Err(Error::storage());
        }
        self.released = Some(at);
        Ok(())
    }
}

impl Directory {
    /// The next dials that one append may free. They share a tenant. `tried`
    /// are those that an earlier append of this pass could not free.
    pub(super) fn due_unanswered(
        &self,
        session: Option<&str>,
        copy: &str,
        runtime: &str,
        at: i64,
        tried: &HashSet<String>,
    ) -> Vec<(String, String, Freed)> {
        let mut tenant = None;
        self.unsettled
            .iter()
            .filter_map(|id| {
                let child = self.children.get(id)?;
                let mine = session.is_none_or(|s| child.start.source.session_id == s);
                if !mine || tried.contains(id) || tenant.is_some_and(|t| t != &child.tenant) {
                    return None;
                }
                let decided = child.unanswered(copy, runtime, at).ok()?;
                tenant = Some(&child.tenant);
                let freed = Freed {
                    evidence: EVIDENCE.into(),
                    runtime: runtime.into(),
                    copy: copy.into(),
                    ring_limit: decided.ring_limit(),
                };
                Some((id.clone(), child.start.record.clone(), freed))
            })
            .take(MAX_FACTS)
            .collect()
    }
}

impl Store {
    /// A connection or a call is about to be admitted. If
    /// lost dials would refuse that, free those that nobody answered. It costs
    /// one look at an empty set while no dial is lost.
    pub(crate) fn make_room_for_call(&self, session: &str) -> Result<()> {
        let full = {
            let c = self.connection()?;
            if !read(&c, |d| Some(!d.unsettled.is_empty()))?.unwrap_or(false) {
                return Ok(());
            }
            crate::connection_control::occupied_connections(&c)? >= self.limits().connections
        };
        self.free_unanswered_calls((!full).then_some(session))
            .map(|_| ())
    }

    /// A Session is about to end. Only its own lost dials can keep it open, so
    /// only those are looked at, however full the connections are. A fault in
    /// another Session's call can't refuse this end.
    pub(crate) fn free_unanswered_calls_of(&self, session: &str) -> Result<()> {
        let c = self.connection()?;
        let none = !read(&c, |d| Some(!d.unsettled.is_empty()))?.unwrap_or(false);
        drop(c);
        if none {
            return Ok(());
        }
        self.free_unanswered_calls(Some(session)).map(|_| ())
    }

    /// Free the dials that nobody answered, of one Session or all. A start
    /// calls this once after it settled what the earlier runtime left open.
    pub(crate) fn free_unanswered_calls(&self, session: Option<&str>) -> Result<usize> {
        let (mut freed, mut tried) = (0, HashSet::new());
        loop {
            let batch = {
                let owner = self.require_runtime_owner()?;
                let Some(index) = owner.private_executions.get() else {
                    return Ok(freed);
                };
                let state = index.0.read().map_err(err)?;
                state.sip.due_unanswered(
                    session,
                    self.authority.state_identity(),
                    self.runtime_epoch(),
                    crate::now(),
                    &tried,
                )
            };
            if batch.is_empty() {
                return Ok(freed);
            }
            // A dial that this append can't free is not offered again, so the
            // pass ends, and it still reaches the dials of every other tenant.
            tried.extend(batch.iter().map(|(id, ..)| id.clone()));
            freed += self.free_batch(batch)?;
        }
    }

    /// One append for the whole batch, or nothing.
    fn free_batch(&self, batch: Vec<(String, String, Freed)>) -> Result<usize> {
        let mut scopes = Vec::new();
        let batch = {
            let c = self.connection()?;
            // A dial whose record can't be read stays held. The others go on.
            batch
                .into_iter()
                .filter(|(_, record, _)| {
                    crate::transitions::rows::unlisted(&c, record)
                        .and_then(|row| crate::transitions::admission::mutation_row_scopes(&row))
                        .map(|found| scopes.extend(found))
                        .is_ok()
                })
                .collect::<Vec<_>>()
        };
        if batch.is_empty() {
            return Ok(0);
        }
        let guard = self.acquire_authority(
            &crate::AuthorityScope::merged(&scopes)?,
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        let mut c = self.connection_with_authority(&guard)?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(err)?;
        let owner = self.require_runtime_owner()?;
        let index = owner.private_executions.get().ok_or_else(Error::storage)?;
        let writer = owner
            .session_writer
            .get()
            .and_then(|b| b.durable.upgrade())
            .ok_or_else(Error::storage)?;
        let at = crate::now();
        let steps = batch
            .into_iter()
            // A person may have released one since the look above.
            .filter_map(|(id, _, freed)| {
                step(self, &tx, index, &id, Action::Free(freed), at)
                    .ok()
                    .map(|step| (id, step))
            })
            .collect::<Vec<_>>();
        if steps.is_empty() {
            return Ok(0);
        }
        let (facts, decided): (Vec<_>, Vec<_>) = steps
            .into_iter()
            .map(|(id, Step { env, child, fact })| (fact, (id, env, child)))
            .unzip();
        let tx = MovementTransaction::new(tx);
        let deliveries = facts.iter().map(|fact| fact.deliveries.len()).sum();
        let debit = self.reserve_journal_deliveries(&tx, deliveries)?;
        writer.append_application_group(&tx, &facts).map_err(err)?;
        let mut state = index.0.write().map_err(err)?;
        if !owner.current()
            || decided.iter().any(|(id, env, _)| {
                state.sip.children.get(id).map(|v| v.seal) != Some(env.sip.previous)
            })
        {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(err)?;
        debit.committed();
        let mut ended = Vec::with_capacity(decided.len());
        for (_, env, child) in decided {
            ended.extend(child.as_ref().map(|v| v.start.clone()));
            state.sip.publish(env.sip, child, env.seal);
        }
        drop(state);
        // The release is committed. A hold that can't be taken off here is
        // taken off at the next start, and must not keep the others.
        let mut kept = 0;
        for start in &ended {
            let (cid, sid) = (&start.source.conversation_id, &start.source.session_id);
            if let Err(error) =
                self.retire_provider_release(cid, sid, format!("sip:{}", start.record))
            {
                kept += 1;
                tracing::warn!(code = %error.code, "A freed telephone call keeps its hold until the next start");
            }
        }
        tracing::warn!(
            calls = ended.len(),
            kept,
            "Freed the space of telephone calls that nobody answered before the server stopped"
        );
        Ok(ended.len())
    }
}
