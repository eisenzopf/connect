use super::*;
impl Vault {
    pub(crate) fn new(store: &Store) -> Self {
        Self {
            root: store.blob_directory.clone(),
            state: RwLock::default(),
        }
    }
    pub(crate) fn live(&self, name: &str) -> Result<bool> {
        Ok(self.state.read().map_err(err)?.live.contains(name))
    }
    pub(crate) fn check_files(&self, store: &Store) -> Result<()> {
        let s = self.state.read().map_err(err)?;
        for object in s.current.values().filter_map(|c| c.object.as_ref()) {
            verification::verify_blob(store, &object.blob())?;
        }
        Ok(())
    }
    pub(crate) fn fold(&self, e: &Entry, w: &Durable) -> Result<()> {
        let env = decode(e)?;
        if env.change.seal(w)? != env.seal {
            return Err(Error::storage());
        }
        self.apply(e.seq, env.change, None)
    }
    pub(super) fn apply(&self, seq: i64, v: Change, bytes: Option<Arc<RecordBytes>>) -> Result<()> {
        let mut s = self.state.write().map_err(err)?;
        let id = v.id;
        let key = (v.scope.conversation_id.clone(), v.scope.session_id.clone());
        match v.action {
            Action::Create(d) => {
                if s.current.contains_key(&id) || !s.live.insert(d.object.name.clone()) {
                    return Err(Error::storage());
                }
                if let Some(at) = d.object.due {
                    s.deadlines.insert((at, id.clone()));
                }
                if d.epochs.is_some() {
                    if let Some(other) = s.sessions.insert(key.clone(), id.clone()) {
                        if other != id {
                            return Err(Error::storage());
                        }
                    }
                    s.pending.remove(&id);
                    s.by_room
                        .entry(key.0.clone())
                        .or_default()
                        .insert(key.1.clone());
                    let notice = Arc::new(Notice {
                        scope: v.scope.clone(),
                        id: id.clone(),
                        recipients: d.recipients,
                        at: v.at,
                        revision: d.session_revision,
                    });
                    s.notices.insert(id.clone(), notice.clone());
                    s.ready.insert(seq, notice);
                }
                *s.counts.entry(key).or_default() += 1;
                s.current.insert(
                    id,
                    Current {
                        scope: v.scope,
                        owner: d.owner,
                        handle: d.handle,
                        epochs: d.epochs.map(Arc::new),
                        object: Some(d.object),
                        bytes,
                    },
                );
            }
            Action::Select(job) => {
                let current = s.current.get(&id).ok_or_else(Error::storage)?;
                if current.scope != v.scope
                    || current.handle != job.expected
                    || current
                        .object
                        .as_ref()
                        .and_then(|o| o.due)
                        .is_none_or(|due| due > job.cutoff)
                    || s.jobs.contains_key(&id)
                    || s.by_op.contains_key(&job.operation)
                {
                    return Err(Error::storage());
                }
                s.by_op.insert(job.operation.clone(), id.clone());
                s.selections.insert((job.cutoff, id.clone()));
                s.jobs.insert(id, job);
            }
        }
        Ok(())
    }
    pub(crate) fn replace(
        &self,
        scope: &RecordScope,
        id: &str,
        expected: &RecordHandle,
        result: &RecordHandle,
        object: Option<Object>,
        staged: Option<Staged>,
    ) -> Result<()> {
        let mut s = self.state.write().map_err(err)?;
        if let Some(o) = &object {
            o.validate()?;
            if s.live.contains(&o.name) {
                return Err(Error::storage());
            }
        }
        let current = s.current.get_mut(id).ok_or_else(Error::storage)?;
        if current.scope != *scope
            || current.handle != *expected
            || expected.location != result.location
            || expected.revision.checked_add(1) != Some(result.revision)
        {
            return Err(Error::storage());
        }
        let prior = current.object.take().ok_or_else(Error::storage)?;
        current.handle = result.clone();
        current.object = object.clone();
        current.bytes = staged.as_ref().and_then(|st| st.bytes.clone());
        s.live.remove(&prior.name);
        if let Some(due) = prior.due {
            s.deadlines.remove(&(due, id.into()));
        }
        if let Some(o) = object {
            s.live.insert(o.name);
            if let Some(due) = o.due {
                s.deadlines.insert((due, id.into()));
            }
        }
        if let Some(job) = s.jobs.remove(id) {
            // Retain the immutable operation-to-record binding. An uncertain
            // retry resolves here, even after a superseding generation.
            // Only the active selection is retired.
            s.selections.remove(&(job.cutoff, id.into()));
        }
        Ok(())
    }
    pub(crate) fn enqueue(
        &self,
        w: &Durable,
        scope: RecordScope,
        snapshot: serde_json::Value,
    ) -> Result<()> {
        let mut s = self.state.write().map_err(err)?;
        let key = (scope.conversation_id.clone(), scope.session_id.clone());
        if s.sessions.contains_key(&key) {
            return Ok(());
        }
        let digest = w.ids().close_witness(
            &w.installation_id(),
            &serde_json::to_vec(&("terminal-record/v1", &scope)).map_err(err)?,
        );
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let uuid = uuid::Uuid::from_bytes(bytes).to_string();
        let retention: connect_protocol::record_retention::Policy =
            serde_json::from_value(snapshot["retention"].clone()).map_err(err)?;
        retention.validate()?;
        if s.current.contains_key(&uuid) || s.pending.contains_key(&uuid) {
            return Err(Error::storage());
        }
        s.by_room
            .entry(key.0.clone())
            .or_default()
            .insert(key.1.clone());
        s.sessions.insert(key, uuid.clone());
        s.pending.insert(
            uuid.clone(),
            RecordIntent {
                uuid,
                scope,
                policy: "connect-session-metadata-v1".into(),
                retention,
                snapshot,
            },
        );
        Ok(())
    }
}

pub(crate) fn principal(
    c: &Connection,
    scope: &RecordScope,
    owner: &str,
) -> Result<(i64, i64, i64)> {
    c.query_row("SELECT i.durable_tenant_k,i.durable_principal_k,v.conversation_k FROM identities i
        JOIN conversations v ON v.tenant_id=i.tenant_id WHERE i.id=?1 AND i.tenant_id=?2 AND v.id=?3",
        params![owner,scope.tenant_id,scope.conversation_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(err)
}
fn stage(
    store: &Store,
    c: &Connection,
    scope: &RecordScope,
    id: &str,
    owner: &str,
    action: Action,
    bytes: Option<Staged>,
) -> Result<()> {
    let vault = installed(c).ok_or_else(Error::storage)?;
    let runtime = store.require_runtime_owner()?;
    let writer = runtime
        .session_writer
        .get()
        .and_then(|b| b.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let (tenant, actor, conversation) = principal(c, scope, owner)?;
    let ready = matches!(&action,Action::Create(created) if created.epochs.is_some());
    store
        .authority_writer_boundary
        .record_notice(&scope.session_id, ready)?;
    let change = Change {
        tenant,
        actor,
        conversation,
        at: chrono::Utc::now().timestamp_millis(),
        scope: scope.clone(),
        id: id.into(),
        action,
    };
    let env = Envelope {
        seal: change.seal(&writer)?,
        change,
    };
    let fact = env.change.fact(serde_json::to_vec(&env).map_err(err)?)?;
    store.stage_application(fact, i64::MAX, move |seq| {
        let result = vault.apply(
            seq,
            env.change,
            bytes.as_ref().and_then(|s| s.bytes.clone()),
        );
        drop(bytes);
        result
    })
}
pub(crate) fn select_job(
    store: &Store,
    c: &Connection,
    scope: &RecordScope,
    id: &str,
    job: Job,
) -> Result<()> {
    let owner = current(c, id)?.ok_or_else(Error::storage)?.owner;
    stage(store, c, scope, id, &owner, Action::Select(job), None)
}
pub(crate) fn create(
    store: &Store,
    c: &Connection,
    scope: &RecordScope,
    bytes: RecordBytes,
    epochs: Option<Vec<RecordSourceEpoch>>,
) -> Result<RecordHandle> {
    let id = bytes.uuid.clone();
    let handle = bytes.handle(1);
    let vault = installed(c).ok_or_else(Error::storage)?;
    {
        let s = vault.state.read().map_err(err)?;
        if s.current.contains_key(&id) || s.pending.contains_key(&id) != epochs.is_some() {
            return Err(conflict());
        }
        let count = s
            .counts
            .get(&(scope.conversation_id.clone(), scope.session_id.clone()))
            .copied()
            .unwrap_or(0);
        if count >= MAX_RECORDS - usize::from(epochs.is_none()) {
            return Err(Error::new("capacity-exceeded", "Record capacity reached"));
        }
    }
    let owner = crate::audience::source_owner(
        c,
        &scope.conversation_id,
        ContentKind::Session,
        &scope.session_id,
    )?
    .ok_or_else(Error::forbidden)?;
    let mut recipients = vec![];
    if epochs.is_some() {
        let members = crate::audience::source_members(
            c,
            &scope.conversation_id,
            ContentKind::Session,
            &scope.session_id,
        )?;
        let mut q=c.prepare_cached("SELECT i.id,i.durable_principal_k,p.participant_id,p.membership_epoch FROM json_each(?1) a
            JOIN identities i ON i.id=a.value JOIN participants p ON p.identity_id=i.id AND p.tenant_id=i.tenant_id
            WHERE p.conversation_id=?2 AND p.active=1 AND i.revoked=0 ORDER BY p.participant_id").map_err(err)?;
        recipients = q
            .query_map(
                params![
                    serde_json::to_string(&members).map_err(err)?,
                    scope.conversation_id
                ],
                |r| {
                    Ok(Recipient {
                        identity: r.get(0)?,
                        principal: r.get(1)?,
                        participant: r.get(2)?,
                        epoch: r.get(3)?,
                    })
                },
            )
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        if recipients.len() != members.len() {
            return Err(Error::forbidden());
        }
    }
    let session_revision = mutations::session_revision(c, &scope.session_id)?.unwrap_or(1);
    let staged = stage_bytes(store, bytes)?;
    let action = Action::Create(Created {
        owner: owner.clone(),
        handle: handle.clone(),
        object: staged.object.clone(),
        epochs,
        recipients,
        session_revision,
    });
    stage(store, c, scope, &id, &owner, action, Some(staged))?;
    Ok(handle)
}
