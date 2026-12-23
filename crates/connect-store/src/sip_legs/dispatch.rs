//! The wire admission is consumed in Rust under the same authority guard
//! used for End. A durable claim always precedes this non-repeatable gate.
use super::{journal::*, *};
use crate::{StoreChange, StoreChangeSignal};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(super) struct Admission {
    pub(super) cancelled: CancellationToken,
    credential: crate::RuntimeCredentialWitness,
    updates: Arc<Subscription>,
    until: i64,
}

struct Subscription {
    cid: String,
    session: String,
    changed: AtomicBool,
    wake: Notify,
}
impl Subscription {
    fn invalidate(&self) {
        self.changed.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}
impl StoreChangeSignal for Subscription {
    fn changed(&self, change: &StoreChange) {
        if matches!(
            change,
            StoreChange::PeerAuthority
                | StoreChange::SessionAuthority
                | StoreChange::RecoverSessions
        ) || matches!(change,StoreChange::SessionInput(sid) if sid == &self.session)
        {
            self.invalidate();
        }
    }
    fn wants_conversation_changes(&self) -> bool {
        true
    }
    fn conversation_changed(&self, cid: &str) {
        if cid == self.cid {
            self.invalidate();
        }
    }
}

impl Store {
    /// When this call must be answered, or `None` once it may no longer be placed.
    pub fn sip_deadline(&self, job: &SipLegJob) -> Result<Option<i64>> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let row = required(tx)?.row(&job.leg.id)?;
            if job.action != SipLegAction::Start
                || !row.matches_job(job)
                || !matches!(row.leg.state.as_str(), "starting" | "active")
                || row.leg.end_requested
            {
                return Ok(None);
            }
            permitted_dial(row.allowed(tx, false))
                .map(|admission| admission.map(|(until, _)| until))
        })
    }
    pub fn sip_origination_cancelled(&self, job: &SipLegJob) -> Result<bool> {
        Ok(self.sip_deadline(job)?.is_none())
    }
    /// Keep the single activation behind its dispatch permit. An authority
    /// change must settle before accepting even an immediately ready answer.
    /// None hands cleanup back to the adapter without resubmitting signaling.
    pub async fn wait_for_sip_activation<T>(
        self: &Arc<Self>,
        job: &SipLegJob,
        activation: impl std::future::Future<Output = T>,
    ) -> Result<Option<T>> {
        let owner = self.telephone()?;
        let Some(Admission {
            cancelled,
            credential,
            updates,
            mut until,
        }) = ({
            let rows = owner.sip.read()?;
            if job.action != SipLegAction::Start
                || !rows
                    .legs
                    .get(&job.leg.id)
                    .is_some_and(|r| r.matches_job(job))
            {
                return Ok(None);
            }
            rows.originating.get(&job.leg.id).cloned()
        })
        else {
            return Ok(None);
        };
        tokio::pin!(activation);
        let mut answer = None;
        loop {
            let remaining = until
                .saturating_mul(1000)
                .saturating_sub(chrono::Utc::now().timestamp_millis());
            if remaining <= 0 || cancelled.is_cancelled() || !credential.current() {
                return Ok(None);
            }
            // Clear before reading the changed scope. A concurrent change
            // sets the bit again, including during the async handoff.
            let changed = updates.changed.swap(false, Ordering::AcqRel);
            if !changed && answer.is_some() {
                return Ok(answer);
            }
            tokio::select! {
                biased;
                _ = owner.retired.cancelled() => return Ok(None),
                _ = tokio::time::sleep(std::time::Duration::from_millis(remaining as u64)) => return Ok(None),
                _ = cancelled.cancelled() => return Ok(None),
                _ = credential.invalidated() => return Ok(None),
                checked = async {
                    let store = self.clone();
                    let attempt = job.clone();
                    tokio::task::spawn_blocking(move || store.sip_deadline(&attempt)).await
                }, if changed => {
                    let Some(current) = checked.map_err(err)?? else {
                        return Ok(None);
                    };
                    until = until.min(current);
                },
                _ = updates.wake.notified(), if !changed => {},
                result = &mut activation, if !changed => answer = Some(result),
            }
        }
    }
    pub fn sip_dispatch_allowed(&self, job: &SipLegJob) -> Result<bool> {
        let index = self.telephone()?.sip.clone();
        let id = &job.leg.id;
        self.with_sip_leg(&index, id, |db, row| {
            let expected = match job.action {
                SipLegAction::Start => "starting",
                SipLegAction::End => "ending",
            };
            if !row.matches_job(job)
                || row.leg.state != expected
                || index.read()?.dispatched.contains_key(id)
            {
                return Ok(false);
            }
            let updates = if job.action == SipLegAction::Start {
                let updates = Arc::new(Subscription {
                    cid: row.scope.cid.clone(),
                    session: row.leg.session_id.clone(),
                    changed: AtomicBool::new(false),
                    wake: Notify::new(),
                });
                let registered: Arc<dyn StoreChangeSignal> = updates.clone();
                self.register_store_changes(&registered)?;
                Some(updates)
            } else {
                None
            };
            let admission = row.allowed(db, job.action == SipLegAction::End);
            let refusal = row.refusal(admission.as_ref().err());
            let Some((until, metadata)) = permitted_dial(admission)? else {
                index.commit(self, db, &row, refusal, i64::MAX)?;
                return Ok(false);
            };
            let owner = self.require_runtime_owner()?;
            let permit = updates
                .map(|updates| {
                    crate::peer_authority::credential_witness::session_http(&owner, &metadata).map(
                        |credential| Admission {
                            cancelled: CancellationToken::new(),
                            credential,
                            updates,
                            until,
                        },
                    )
                })
                .transpose()?;
            let mut rows = index.write()?;
            if !owner.current()
                || permit.as_ref().is_some_and(|p| !p.credential.current())
                || until <= crate::now()
                || rows.legs.get(id).is_none_or(|r| r.digest != row.digest)
                || rows.dispatched.contains_key(id)
            {
                return Ok(false);
            }
            rows.dispatched.insert(
                id.clone(),
                row.generation().ok_or_else(Error::storage)?.into(),
            );
            if let Some(permit) = permit {
                rows.originating.insert(id.clone(), permit);
            }
            Ok(true)
        })
    }
}
