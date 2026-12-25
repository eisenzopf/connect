//! The durable claim fences physical creation and termination. Read-only
//! reconciliation is driven by provider signals or unresolved startup work.
use super::*;
use connect_protocol::{membership::ContentKind, tasks::EffectState};

impl Row {
    fn allowed(&self, c: &Connection, route: &VoiceRoute, end: bool) -> Result<i64> {
        let now = crate::now();
        let (credential, permission, deadline) = if end {
            let intent = self.end.as_ref().ok_or_else(Error::forbidden)?;
            if !required(c)?.may_end(self) {
                return Err(Error::forbidden());
            }
            let index = crate::tasks::effect_journal::installed(c).ok_or_else(unavailable)?;
            let effect = index.end("call_end", &self.call.id, &intent.request)?;
            let until = match effect {
                Some(e) => crate::tasks::effect_deadline(c, &e, now)?,
                None => i64::MAX,
            };
            (&intent.credential, "call_end", until)
        } else {
            if !route.enabled
                || self.call.end_requested
                || !crate::audience::original_to_identity(
                    c,
                    &route.identity_id,
                    &self.scope.cid,
                    ContentKind::Call,
                    &self.call.id,
                )?
            {
                return Err(Error::forbidden());
            }
            let index = crate::tasks::effect_journal::installed(c).ok_or_else(unavailable)?;
            let until = match (index.unique("call", &self.call.id)?, &self.start_task) {
                (None, None) => i64::MAX,
                (Some(effect), Some(task)) if &index.task(&effect)? == task => {
                    crate::tasks::effect_deadline(c, &effect, now)?
                }
                _ => return Err(Error::forbidden()),
            };
            (&self.credential, "call_start", until)
        };
        let a = actor_from_connection(c, credential)?;
        a.require(permission)?;
        crate::audience::require_original(
            c,
            &a,
            &self.scope.cid,
            ContentKind::Call,
            &self.call.id,
        )?;
        let room = crate::conversations::authorized_conversation(c, &a, &self.scope.cid)?;
        if !end && (room.closed || crate::session_media::fenced(c, &self.scope.cid)?) {
            return Err(Error::forbidden());
        }
        Ok(a.expires_at.min(deadline))
    }
    pub(in crate::voice) fn deadline(&self, c: &Connection, job: &VoiceJob) -> Result<i64> {
        match job.action {
            VoiceAction::Poll
                if self.call.provider_id.is_some()
                    && !self.terminal()
                    && !matches!(self.call.state.as_str(), "pending" | "starting" | "ending") =>
            {
                Ok(i64::MAX)
            }
            VoiceAction::Start if self.call.state == "starting" => {
                self.allowed(c, &route(c, &self.call.route_id)?, false)
            }
            VoiceAction::End
                if self.call.state == "ending"
                    && self.end.as_ref().is_some_and(|e| {
                        e.status == Status::Claimed && Some(&e.id) == job.end_intent_id.as_ref()
                    }) =>
            {
                self.allowed(c, &job.route, true)
            }
            _ => Err(Error::forbidden()),
        }
    }
    pub(in crate::voice) fn observe_end(&mut self) {
        if self.terminal() {
            self.call.end_requested = false;
            if let Some(i) = &mut self.end {
                i.status = if self.call.state == "ended" {
                    Status::Fulfilled
                } else {
                    Status::Blocked
                };
            }
        } else if let Some(i) = &mut self.end {
            if i.status == Status::Claimed {
                i.status = Status::Dispatched;
            }
        }
    }
}
/// What an end of a call that another copy accepted needs first.
enum Read {
    Live,
    Request,
    Awaited,
}
impl Index {
    /// The copy that accepted a call may end it. So may the copy that took
    /// over the provider account, for a call that the provider knows.
    pub(in crate::voice) fn may_end(&self, row: &Row) -> bool {
        !row.foreign(&self.copy) || (self.takes_over && row.call.provider_id.is_some())
    }
    /// The recorded state can be the original's from before the backup, so it
    /// proves nothing. Ask once for each end request. A failed read leaves the
    /// request waiting for the next reconciliation.
    fn read_before_end(&self, task: &Schedule, row: &Row) -> Result<Read> {
        let mut rows = self.rows.write().map_err(err)?;
        let intent = row.end.as_ref().ok_or_else(Error::storage)?.id.clone();
        let live = rows.live.remove(&row.call.id);
        let asked = rows
            .asked
            .get(&row.call.id)
            .filter(|(id, _)| *id == intent)
            .map(|(_, at)| *at);
        if let (Some(read), Some(asked)) = (live, asked) {
            if crate::proves_live(read, asked) {
                return Ok(Read::Live);
            }
        }
        rows.pending.remove(task);
        if asked.is_some() {
            return Ok(Read::Awaited);
        }
        let now = std::time::Instant::now();
        rows.asked.insert(row.call.id.clone(), (intent, now));
        Ok(Read::Request)
    }
    /// A provider read started at `at` found the call live.
    pub(in crate::voice) fn seen_live(&self, id: &str, at: std::time::Instant) -> Result<()> {
        let mut rows = self.rows.write().map_err(err)?;
        let Some(row) = rows.calls.get(id) else {
            return Ok(());
        };
        if row.terminal() || !row.foreign(&self.copy) {
            return Ok(());
        }
        let end = row.pending();
        rows.live.insert(id.into(), at);
        if end.is_some_and(|task| rows.pending.insert(task)) {
            self.work.notify_one();
        }
        Ok(())
    }
    pub(in crate::voice) fn admit(&self, job: &VoiceJob) -> Result<bool> {
        let mut rows = self.rows.write().map_err(err)?;
        let row = rows.calls.get(&job.call.id).ok_or_else(Error::forbidden)?;
        if row.call != job.call || row.control != job.control_url {
            return Ok(false);
        }
        let key = match job.action {
            VoiceAction::Start if row.call.state == "starting" => String::from("start"),
            VoiceAction::End if row.call.state == "ending" => {
                let i = row.end.as_ref().ok_or_else(Error::forbidden)?;
                if i.status != Status::Claimed || job.end_intent_id.as_ref() != Some(&i.id) {
                    return Ok(false);
                }
                i.id.clone()
            }
            VoiceAction::Poll
                if row.call.provider_id.is_some()
                    && !row.terminal()
                    && !matches!(row.call.state.as_str(), "pending" | "starting" | "ending") =>
            {
                return Ok(true)
            }
            VoiceAction::Poll => return Err(Error::forbidden()),
            _ => return Ok(false),
        };
        if rows.dispatched.get(&job.call.id) == Some(&key) {
            return Ok(false);
        }
        rows.dispatched.insert(job.call.id.clone(), key);
        Ok(true)
    }
    fn schedule(&self, id: &str) -> Result<()> {
        let mut rows = self.rows.write().map_err(err)?;
        let row = rows.calls.get(id).ok_or_else(Error::forbidden)?;
        if row.terminal()
            || row.call.provider_id.is_none()
            || matches!(row.call.state.as_str(), "starting" | "ending")
        {
            return Ok(());
        }
        let order = row.order;
        if rows.pending.insert((2, order, id.to_owned())) {
            self.work.notify_one()
        }
        Ok(())
    }
    pub(crate) fn effect(
        &self,
        id: &str,
        wire: Option<&str>,
        outcome: &Call,
    ) -> Result<EffectState> {
        let rows = self.read()?;
        // An enclosing task can inspect the staged command before commit.
        let call = rows.calls.get(id).map(|r| &r.call).unwrap_or(outcome);
        if let Some(request) = wire {
            match rows.intents.get(&(id.to_owned(), request.into())) {
                Some(Status::Blocked) => return Ok(EffectState::Failed),
                Some(Status::Fulfilled) => return Ok(EffectState::Succeeded),
                _ => (),
            }
            return Ok(match call.state.as_str() {
                "ended" | "cancelled" => EffectState::Succeeded,
                "failed" | "forbidden" => EffectState::Failed,
                "uncertain" => EffectState::Uncertain,
                _ => EffectState::Dispatched,
            });
        }
        Ok(if call.provider_id.is_some() {
            EffectState::Succeeded
        } else if matches!(
            call.state.as_str(),
            "ended" | "cancelled" | "failed" | "forbidden"
        ) {
            EffectState::Failed
        } else if call.state == "uncertain" {
            EffectState::Uncertain
        } else {
            EffectState::Dispatched
        })
    }
    pub(in crate::voice) fn complete_ingress(
        &self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        value: Ingress,
        until: i64,
    ) -> Result<()> {
        self.commit(store, tx, Change::Ingress(value), false, until)
    }
    pub(in crate::voice) fn configure(
        &self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        actor: &Actor,
        route: &VoiceRoute,
        phone: &str,
    ) -> Result<()> {
        if let Some(old) = self.read()?.ingress.get(&route.id) {
            return if old.phone == phone && old.credential == actor.credential_id {
                self.discovery.notify_one();
                Ok(())
            } else {
                Err(conflict())
            };
        }
        let scope = Scope::new(&tx, &route.conversation_id, &actor.identity_id)?;
        let value = Ingress {
            scope,
            route: route.id.clone(),
            credential: actor.credential_id.clone(),
            phone: phone.into(),
            since: crate::now(),
            scanned: 0,
        };
        self.complete_ingress(store, tx, value, actor.expires_at)
    }
    pub(in crate::voice) fn import(
        &self,
        store: &Store,
        tx: rusqlite::Transaction<'_>,
        actor: &Actor,
        call: Call,
        control: Option<String>,
        projection: Projection,
    ) -> Result<()> {
        store.require_provider_account()?;
        let mut row = Row::new(&tx, actor, call)?;
        row.control = control;
        row.projection = Some(projection);
        self.save(store, tx, row, true, actor.expires_at)
    }
}
impl Store {
    pub(crate) fn telephone(&self) -> Result<Arc<Index>> {
        let owner = self.require_runtime_owner()?;
        let writer = owner
            .session_writer
            .get()
            .filter(|v| v.available())
            .ok_or_else(unavailable)?;
        Ok(writer.telephone.clone())
    }
    pub async fn voice_work_ready(&self) -> Result<()> {
        let index = self.telephone()?;
        loop {
            let wake = index.work.notified();
            if !index.read()?.pending.is_empty() {
                return Ok(());
            }
            wake.await;
        }
    }
    pub async fn voice_ingress_changed(&self) -> Result<()> {
        self.telephone()?.discovery.notified().await;
        Ok(())
    }
    /// A trusted adapter can request a catch-up scan. A hint cannot supply
    /// the route or the result and grants no access to a provider account.
    pub fn notify_voice_ingress(&self) -> Result<()> {
        self.telephone()?.discovery.notify_one();
        Ok(())
    }
    /// One local operator signal schedules one bounded pass. The cursor and
    /// hints are ephemeral. Only verified observations can change a call.
    pub fn request_voice_reconciliation(&self, max: usize) -> Result<usize> {
        use std::ops::Bound::{Excluded, Unbounded};
        let index = self.telephone()?;
        let mut rows = index.rows.write().map_err(err)?;
        let start = rows.last_observed.as_ref().map_or(Unbounded, Excluded);
        let keys: Vec<_> = rows
            .observable
            .range::<(i64, String), _>((start, Unbounded))
            .chain(rows.observable.iter())
            .take(max.min(1024).min(rows.observable.len()))
            .cloned()
            .collect();
        rows.last_observed = keys.last().cloned();
        let mut added = 0;
        for (order, id) in keys {
            if rows.pending.insert((2, order, id)) {
                added += 1;
            }
        }
        drop(rows);
        if added > 0 {
            index.work.notify_one();
        }
        index.discovery.notify_one();
        Ok(added)
    }
    pub fn request_voice_observation(&self, id: &str) -> Result<()> {
        self.telephone()?.schedule(id)
    }
    pub fn recover_voice_calls(&self) -> Result<()> {
        let index = self.telephone()?;
        let calls: Vec<_> = index
            .read()?
            .calls
            .values()
            .filter(|r| !r.terminal())
            .map(|r| (r.call.id.clone(), r.scope.cid.clone()))
            .collect();
        for (id, cid) in calls {
            let row = index.row(&id)?;
            // A call queued in another copy is not sent here, so it holds nothing.
            let unsent = row.call.state == "pending" && row.foreign(&index.copy);
            if unsent || matches!(row.call.state.as_str(), "starting" | "ending") {
                let held = self.runtime_conversation_authority(|_| Ok(vec![cid.clone()]))?;
                let mut c = self.connection_with_authority(&held)?;
                let tx = c
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(err)?;
                self.require_runtime_conversations(&tx, &held, std::slice::from_ref(&cid))?;
                let mut current = index.row(&id)?;
                if current.revision != row.revision {
                    return Err(conflict());
                }
                current.call.state = "uncertain".into();
                current.released |= unsent;
                current.observe_end();
                index.save(self, tx, current, true, i64::MAX)?;
            }
            if row.call.provider_id.is_some() {
                index.schedule(&id)?;
            }
        }
        Ok(())
    }
    pub fn claim_voice_job(&self) -> Result<Option<VoiceJob>> {
        let index = self.telephone()?;
        let Some(task) = index.read()?.pending.first().cloned() else {
            return Ok(None);
        };
        let id = &task.2;
        let cid = index.row(id)?.scope.cid;
        let held = self.runtime_conversation_authority(|_| Ok(vec![cid.clone()]))?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(if task.0 == 2 {
                TransactionBehavior::Deferred
            } else {
                TransactionBehavior::Immediate
            })
            .map_err(err)?;
        self.require_runtime_conversations(&tx, &held, std::slice::from_ref(&cid))?;
        if !index.read()?.pending.contains(&task) {
            return Ok(None);
        }
        let mut row = index.row(id)?;
        let r = route(&tx, &row.call.route_id)?;
        let mut end_intent_id = None;
        let action = if task.0 == 2 {
            index.rows.write().map_err(err)?.pending.remove(&task);
            if row.terminal()
                || row.call.provider_id.is_none()
                || matches!(row.call.state.as_str(), "starting" | "ending")
            {
                return Ok(None);
            }
            VoiceAction::Poll
        } else {
            let end = task.0 == 0;
            if !end && row.foreign(&index.copy) {
                row.call.state = "uncertain".into();
                row.released = true;
                index.save(self, tx, row, true, i64::MAX)?;
                return Ok(None);
            }
            if end && row.foreign(&index.copy) && index.may_end(&row) {
                match index.read_before_end(&task, &row)? {
                    Read::Live => (),
                    Read::Request => {
                        return Ok(Some(VoiceJob {
                            call: row.call,
                            route: r,
                            action: VoiceAction::Poll,
                            control_url: row.control,
                            end_intent_id: None,
                        }))
                    }
                    Read::Awaited => return Ok(None),
                }
            }
            let Some(deadline) = crate::media_end::permitted(row.allowed(&tx, &r, end))? else {
                if end {
                    row.end.as_mut().ok_or_else(Error::storage)?.status = Status::Blocked;
                    row.call.end_requested = false;
                } else {
                    row.call.state = "forbidden".into();
                }
                index.save(self, tx, row, true, i64::MAX)?;
                return Ok(None);
            };
            if end {
                let intent = row.end.as_mut().ok_or_else(Error::storage)?;
                intent.status = Status::Claimed;
                end_intent_id = Some(intent.id.clone());
                row.call.state = "ending".into();
            } else {
                row.call.state = "starting".into();
            }
            index.save(self, tx, row.clone(), false, deadline)?;
            if end {
                VoiceAction::End
            } else {
                VoiceAction::Start
            }
        };
        Ok(Some(VoiceJob {
            call: row.call,
            route: r,
            action,
            control_url: row.control,
            end_intent_id,
        }))
    }
    #[cfg(feature = "test-support")]
    pub fn telephone_fixture(&self) -> Result<Arc<connect_durable::Durable>> {
        // A hosted fixture already owns the ordered journal and its capacity.
        // Never try to open an independent writer for the telephone adapter.
        if let Some(writer) = self.connector_journal.get() {
            return self
                .has_session_journal()
                .then(|| writer.clone())
                .ok_or_else(Error::storage);
        }
        let writer = Arc::new(
            connect_durable::Durable::open(
                self.path(),
                connect_durable::Config {
                    installation_id: [4; 16],
                    id_secret: [3; 32],
                    transition_journal: Some(crate::runtime_transition_journal()),
                    ..Default::default()
                },
            )
            .map_err(err)?,
        );
        self.own_connector_journal(writer.clone())?;
        Ok(writer)
    }
    #[cfg(feature = "test-support")]
    pub fn voice_claims(&self) -> Result<usize> {
        Ok(self.telephone()?.read()?.committed_claims)
    }
    #[cfg(feature = "test-support")]
    pub fn telephone_holds_for_test(&self, conversation: &str) -> Result<bool> {
        self.telephone()?.busy(conversation)
    }
    #[cfg(feature = "test-support")]
    pub fn voice_calls_for_test(&self) -> Result<Vec<Call>> {
        Ok(self
            .telephone()?
            .read()?
            .calls
            .values()
            .map(|r| r.call.clone())
            .collect())
    }
    #[cfg(feature = "test-support")]
    pub fn voice_evidence(&self, id: &str) -> Result<(Call, Option<Projection>)> {
        let row = self.telephone()?.row(id)?;
        Ok((row.call, row.projection))
    }
    #[cfg(feature = "test-support")]
    pub fn voice_provider_binding(&self, provider: &str) -> Result<Option<String>> {
        self.telephone()?.provider(provider)
    }
    #[cfg(feature = "test-support")]
    pub fn voice_changes(&self) -> Result<tokio::sync::watch::Receiver<u64>> {
        Ok(self.telephone()?.changes.subscribe())
    }
}
