//! A claim is the conservative, durable boundary before transport work.
//! A crash after claiming is never permission to send a second INVITE or BYE.
use super::{journal::*, *};

impl Row {
    pub(super) fn allowed(
        &self,
        c: &Connection,
        end: bool,
    ) -> Result<(i64, crate::CredentialMetadata)> {
        let effects = crate::tasks::effect_journal::installed(c).ok_or_else(unavailable)?;
        let (credential, issuer, task, effect, permission) = if end {
            let intent = self
                .end
                .as_ref()
                .filter(|_| self.leg.end_requested)
                .ok_or_else(Error::forbidden)?;
            (
                &intent.credential,
                &intent.actor,
                &intent.task,
                effects.end("sip_end", &self.leg.id, &intent.request)?,
                "sip_end",
            )
        } else {
            if self.leg.end_requested {
                return Err(Error::forbidden());
            }
            (
                &self.credential,
                &self.scope.actor,
                &self.task,
                effects.unique("sip_leg", &self.leg.id)?,
                "sip_dial",
            )
        };
        let until = match (effect, task) {
            (Some(id), Some(task)) if effects.task(&id)? == *task => {
                crate::tasks::effect_deadline(c, &id, crate::now())?
            }
            (None, None) => i64::MAX,
            _ => return Err(Error::forbidden()),
        };
        // Reuse the admission lookup for the live credential dependency pins.
        let metadata = crate::peer_credentials::credential_metadata(c, credential)?;
        let actor = &metadata.actor;
        actor.require(permission)?;
        if metadata.tenant_id != self.scope.tenant_id
            || actor.identity_id != *issuer
            || self
                .audience
                .iter()
                .any(|m| !actor.permits_recipient(&m.identity))
        {
            return Err(Error::forbidden());
        }
        let cid = &self.scope.cid;
        let member = crate::audience::member(c, issuer, cid, true)?;
        if !self.audience.iter().any(|m| {
            m.identity == *issuer
                && m.participant == member.participant_id
                && m.epoch == member.membership_epoch
        }) {
            return Err(Error::forbidden());
        }
        let room = crate::membership::journal::room(c, cid)?;
        if room.key != self.scope.room || room.tenant != self.scope.tenant_id {
            return Err(Error::forbidden());
        }
        if !end {
            if room.closed || crate::session_media::fenced(c, cid)? {
                return Err(Error::forbidden());
            }
            let session = crate::sessions::get(c, cid, &self.leg.session_id)?;
            if session.participant_id != self.peer {
                return Err(Error::forbidden());
            }
            crate::sessions::require_original_epoch(c, issuer, &session)?;
            crate::sessions::require_original_epoch(c, &self.peer, &session)?;
            require_dial_authority(actor, &session)?;
        }
        Ok((until.min(actor.expires_at), metadata))
    }
    pub(super) fn refusal(&self, error: Option<&Error>) -> Change {
        let reason = if error.is_some_and(|e| e.code == "unsupported-media-profile") {
            "unsupported-media-profile"
        } else if self.leg.state == "starting" {
            "authority-revoked-before-dispatch"
        } else {
            "authority-revoked"
        };
        Change::Refuse {
            reason: reason.into(),
        }
    }
}

impl Store {
    /// Resolve authority from the installed leg, never from a caller's copy
    /// of the job. The exclusive Conversation and member guards cover
    /// both the decision and its publication. Only a durable checkpoint
    /// needs a SQLite writer, opened inside Index::commit.
    pub(super) fn with_sip_leg<T>(
        &self,
        index: &Index,
        id: &str,
        apply: impl FnOnce(&mut Connection, Row) -> Result<T>,
    ) -> Result<T> {
        let cid = index.row(id)?.scope.cid;
        let held = self.runtime_conversation_authority(|_| Ok(vec![cid.clone()]))?;
        let mut c = self.connection_with_authority(&held)?;
        self.require_runtime_conversations(&c, &held, std::slice::from_ref(&cid))?;
        if !std::ptr::eq(index, required(&c)?.as_ref()) {
            return Err(unavailable());
        }
        let row = index.row(id)?;
        if row.scope.cid != cid {
            return Err(conflict());
        }
        apply(&mut c, row)
    }
    pub fn recover_sip_legs(&self) -> Result<usize> {
        let index = self.telephone()?.sip.clone();
        // A leg queued in another copy is not dialled here, so it holds nothing.
        let pending: Vec<_> = {
            let rows = index.read()?;
            rows.legs
                .values()
                .filter(|r| match r.leg.state.as_str() {
                    "starting" | "active" | "ending" => true,
                    "pending" => r.foreign(&rows.copy),
                    _ => false,
                })
                .map(|r| (r.leg.id.clone(), r.digest))
                .collect()
        };
        let mut count = 0;
        for (id, digest) in pending {
            self.with_sip_leg(&index, &id, |db, row| {
                if row.digest == digest {
                    let change = if row.foreign(&index.read()?.copy) {
                        Change::RestoredCopy
                    } else {
                        Change::Interrupted
                    };
                    index.commit(self, db, &row, change, i64::MAX)?;
                    count += 1;
                }
                Ok(())
            })?;
        }
        Ok(count)
    }
    /// Register before checking the queue. A publication before the wait
    /// leaves a permit and a publication before registration leaves work.
    pub async fn sip_work_ready(&self) -> Result<()> {
        let telephone = self.telephone()?;
        loop {
            let ready = telephone.sip.work.notified();
            if !telephone.sip.read()?.pending.is_empty() {
                return Ok(());
            }
            tokio::select! {
                _ = telephone.retired.cancelled() => return Err(unavailable()),
                _ = ready => {}
            }
        }
    }
    pub fn claim_sip_leg_job(&self) -> Result<Option<SipLegJob>> {
        let index = self.telephone()?.sip.clone();
        let Some((order, id)) = index.read()?.pending.first().cloned() else {
            return Ok(None);
        };
        self.with_sip_leg(&index, &id, |db, row| {
            if !row.ready() || row.order != order {
                return Ok(None);
            }
            let end = row.leg.state == "active";
            if row.foreign(&index.read()?.copy) {
                index.commit(self, db, &row, Change::RestoredCopy, i64::MAX)?;
                return Ok(None);
            }
            let allowed = row.allowed(db, end);
            let refusal = row.refusal(allowed.as_ref().err());
            let Some((until, _)) = permitted_dial(allowed)? else {
                index.commit(self, db, &row, refusal, i64::MAX)?;
                return Ok(None);
            };
            let (credential_id, actor_id, end_intent_id, action) = if end {
                let intent = row.end.as_ref().ok_or_else(Error::storage)?;
                (
                    intent.credential.clone(),
                    intent.actor.clone(),
                    Some(intent.id.clone()),
                    SipLegAction::End,
                )
            } else {
                (
                    row.credential.clone(),
                    row.scope.actor.clone(),
                    None,
                    SipLegAction::Start,
                )
            };
            index.commit(self, db, &row, Change::Claim, until)?;
            Ok(Some(SipLegJob {
                leg: index.row(&id)?.leg,
                credential_id,
                actor_id,
                action,
                end_intent_id,
            }))
        })
    }
    /// The preparation is local. The first active, uncertain or terminal
    /// observation binds its identity for authoritative late callbacks.
    pub fn prepare_sip_leg(&self, job: &SipLegJob, connection_id: &str) -> Result<()> {
        if job.action != SipLegAction::Start
            || connection_id.is_empty()
            || connection_id.len() > 256
        {
            return Err(Error::forbidden());
        }
        let owner = self.telephone()?;
        let mut rows = owner.sip.write()?;
        let id = &job.leg.id;
        let row = rows.legs.get(id).ok_or_else(Error::forbidden)?;
        if !row.matches_job(job)
            || row.leg.state != "starting"
            || row.leg.end_requested
            || rows.dispatched.contains_key(id)
            || rows.prepared.contains_key(id)
            || rows.connections.contains_key(connection_id)
        {
            return Err(conflict());
        }
        rows.prepared.insert(id.clone(), connection_id.into());
        rows.connections.insert(connection_id.into(), id.clone());
        Ok(())
    }
    pub fn sip_leg_end_requested(&self, id: &str) -> Result<bool> {
        Ok(self.telephone()?.sip.row(id)?.leg.end_requested)
    }
    pub fn finish_sip_leg_job(
        &self,
        job: &SipLegJob,
        state: &str,
        reason: Option<&str>,
    ) -> Result<()> {
        if !matches!(
            state,
            "active" | "ended" | "failed" | "uncertain" | "cancelled"
        ) {
            return Err(Error::new("invalid-request", "Invalid SIP leg state"));
        }
        let index = self.telephone()?.sip.clone();
        self.with_sip_leg(&index, &job.leg.id, |db, row| {
            if row.terminal() || row.leg.state == "uncertain" {
                return Ok(());
            }
            if !row.matches_job(job) {
                return Err(Error::forbidden());
            }
            let expected = match job.action {
                SipLegAction::Start => "starting",
                SipLegAction::End => "ending",
            };
            if row.leg.state != expected {
                return Ok(());
            }
            let connection =
                if job.action == SipLegAction::Start && matches!(state, "active" | "uncertain") {
                    let rows = index.read()?;
                    if !rows.dispatched.contains_key(&job.leg.id) {
                        return Err(Error::forbidden());
                    }
                    // A failed cleanup may be followed by a normal end, even
                    // across restart. Keep the connection on this very fact.
                    Some(
                        rows.prepared
                            .get(&job.leg.id)
                            .ok_or_else(Error::storage)?
                            .clone(),
                    )
                } else {
                    row.leg.connection_id.clone()
                };
            index.commit(
                self,
                db,
                &row,
                Change::Observe {
                    state: state.into(),
                    connection,
                    reason: reason.map(str::to_owned),
                },
                i64::MAX,
            )
        })
    }
}
