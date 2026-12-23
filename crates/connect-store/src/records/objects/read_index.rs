use super::*;
type Ready = (RecordAvailability, Vec<(String, String, u64)>);
impl Notice {
    fn value(&self) -> RecordAvailability {
        RecordAvailability::Ready {
            session_id: self.scope.session_id.clone(),
            uuid: self.id.clone(),
            revision: 1,
        }
    }
}
pub(crate) fn current(c: &Connection, id: &str) -> Result<Option<Current>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.current.get(id).cloned())
}
pub(crate) fn for_session(c: &Connection, cid: &str, sid: &str) -> Result<Option<String>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.sessions.get(&(cid.into(), sid.into())).cloned())
}
pub(crate) fn sessions(c: &Connection, cid: &str) -> Result<Vec<String>> {
    let Some(v) = installed(c) else {
        return Ok(vec![]);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.by_room.get(cid).into_iter().flatten().cloned().collect())
}
pub(crate) fn intent(c: &Connection, id: &str) -> Result<Option<RecordIntent>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.pending.get(id).cloned())
}
pub(crate) fn due(c: &Connection, cutoff: i64, limit: usize) -> Result<Vec<(u8, i64, String)>> {
    let Some(v) = installed(c) else {
        return Ok(vec![]);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.selections
        .iter()
        .map(|(at, id)| (0, *at, id.clone()))
        .chain(
            s.deadlines
                .iter()
                .take_while(|(at, _)| *at <= cutoff)
                .filter(|(_, id)| !s.jobs.contains_key(id))
                .map(|(at, id)| (1, *at, id.clone())),
        )
        .take(limit)
        .collect())
}
pub(crate) fn next(c: &Connection, now: i64) -> Result<Option<i64>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(if !s.pending.is_empty() || !s.jobs.is_empty() {
        Some(now)
    } else {
        s.deadlines.first().map(|(at, _)| *at)
    })
}
/// The first deadline after this second of a record without a pending job.
pub(crate) fn later(c: &Connection, after: i64) -> Result<Option<i64>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.deadlines
        .range((after.saturating_add(1), String::new())..)
        .find(|(_, id)| !s.jobs.contains_key(id))
        .map(|(at, _)| *at))
}
pub(crate) fn pending(c: &Connection, limit: usize) -> Result<Vec<String>> {
    let Some(v) = installed(c) else {
        return Ok(vec![]);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.pending.keys().take(limit).cloned().collect())
}
pub(crate) fn job(c: &Connection, id: &str) -> Result<Option<Job>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.jobs.get(id).cloned())
}
pub(crate) fn selected(c: &Connection, operation: &str) -> Result<Option<String>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.by_op.get(operation).cloned())
}
pub(crate) fn watermark(c: &Connection) -> Result<u64> {
    let Some(v) = installed(c) else { return Ok(0) };
    let s = v.state.read().map_err(err)?;
    Ok(s.ready.last_key_value().map_or(0, |(seq, _)| *seq as u64))
}
pub(crate) fn stored(c: &Connection, id: &str, cid: &str, sid: &str) -> Result<Option<Ready>> {
    let Some(v) = installed(c) else {
        return Ok(None);
    };
    let s = v.state.read().map_err(err)?;
    if let Some(audience) = s.prior_ready.get(id) {
        let d = s.current.get(id).ok_or_else(Error::storage)?;
        return Ok(
            (d.scope.session_id == sid && d.scope.conversation_id == cid).then(|| {
                (
                    RecordAvailability::Ready {
                        session_id: sid.into(),
                        uuid: id.into(),
                        revision: 1,
                    },
                    audience.clone(),
                )
            }),
        );
    }
    Ok(s.notices
        .get(id)
        .filter(|n| n.scope.session_id == sid && n.scope.conversation_id == cid)
        .map(|n| {
            (
                n.value(),
                n.recipients
                    .iter()
                    .map(|r| (r.identity.clone(), r.participant.clone(), r.epoch))
                    .collect(),
            )
        }))
}
pub(crate) fn page(
    c: &Connection,
    after: u64,
    limit: usize,
) -> Result<Vec<(u64, String, RecordAvailability, Vec<String>)>> {
    let Some(v) = installed(c) else {
        return Ok(vec![]);
    };
    let s = v.state.read().map_err(err)?;
    Ok(s.ready
        .range(i64::try_from(after.saturating_add(1)).unwrap_or(i64::MAX)..)
        .take(limit)
        .map(|(seq, n)| {
            (
                *seq as u64,
                n.scope.conversation_id.clone(),
                n.value(),
                n.recipients.iter().map(|r| r.identity.clone()).collect(),
            )
        })
        .collect())
}
impl Vault {
    pub(in crate::records) fn load(&self, id: &str, d: Current) -> Result<Row> {
        let bytes = if let Some(object) = d.object {
            if let Some(bytes) = d.bytes {
                Some((*bytes).clone())
            } else {
                let size = object.body + object.manifest;
                let mut file =
                    verification::open_private_blob(&self.root, &object.name, size as u64)?;
                let mut data = vec![0u8; size];
                file.read_exact(&mut data).map_err(err)?;
                if hex::encode(Sha256::digest(&data)) != object.sha256 {
                    return Err(Error::storage());
                }
                let manifest = data.split_off(object.body);
                Some(RecordBytes {
                    uuid: id.into(),
                    body: data,
                    manifest,
                })
            }
        } else {
            None
        };
        let row = Row {
            handle: d.handle,
            bytes,
        };
        verify(&row)?;
        Ok(row)
    }
    pub(crate) fn list(
        &self,
        tenant: &str,
        cid: &str,
        sid: Option<&str>,
    ) -> Result<Vec<RecordHandle>> {
        let s = self.state.read().map_err(err)?;
        Ok(s.current
            .values()
            .filter(|d| {
                d.object.is_some()
                    && d.scope.tenant_id == tenant
                    && d.scope.conversation_id == cid
                    && sid.is_none_or(|id| id == d.scope.session_id)
            })
            .take(MAX_RECORDS + 1)
            .map(|d| d.handle.clone())
            .collect())
    }
}
pub(crate) fn event(
    c: &Connection,
    actor: &crate::Actor,
    m: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    notice_event(c, actor, m, seq, false)
}
/// Context keeps naming a record whose content is gone, so its absence is
/// explained. The caller projects the current state, never this notice. A
/// redacted record has its own later notice and is not named twice.
pub(crate) fn context_event(
    c: &Connection,
    actor: &crate::Actor,
    m: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    notice_event(c, actor, m, seq, true)
}
fn notice_event(
    c: &Connection,
    actor: &crate::Actor,
    m: &MemberView,
    seq: i64,
    gone: bool,
) -> Result<Option<JournalEvent>> {
    let vault = installed(c).ok_or_else(Error::storage)?;
    let notice = vault
        .state
        .read()
        .map_err(err)?
        .ready
        .get(&seq)
        .cloned()
        .ok_or_else(Error::storage)?;
    let scope = &notice.scope;
    if !m.active
        || m.identity_id != actor.identity_id
        || m.conversation_id != scope.conversation_id
        || !notice.recipients.iter().any(|r| {
            r.identity == m.identity_id
                && r.epoch == m.membership_epoch
                && r.participant == m.participant_id
        })
    {
        return Ok(None);
    }
    // None is a refusal. Any other answer describes a permitted record.
    match read::availability(c, actor, &scope.conversation_id, &scope.session_id)? {
        Some(RecordAvailability::Unavailable { .. }) if gone => (),
        Some(current) if current == notice.value() => (),
        _ => return Ok(None),
    }
    let name = Sha256::digest(
        serde_json::to_vec(&(
            "record-ready/v1",
            &notice.id,
            seq,
            &m.participant_id,
            m.membership_epoch,
        ))
        .map_err(err)?,
    );
    Ok(Some(JournalEvent {
        event_id: format!("evt_{}", hex::encode(name)),
        cursor: String::new(),
        source: EventSource {
            kind: "connect-record-outcome".into(),
            correlation_id: notice.id.clone(),
        },
        conversation_id: m.conversation_id.clone(),
        session_id: Some(scope.session_id.clone()),
        connection_id: None,
        participant_id: None,
        operation_id: None,
        kind: "record_ready".into(),
        revision: notice.revision,
        observed_at: notice.at / 1000,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: m.participant_id.clone(),
            membership_epoch: m.membership_epoch,
        }],
        data: JournalData::Record(notice.value()),
    }))
}
pub(crate) fn inventory(c: &Connection) -> Result<Vec<crate::SnapshotBlob>> {
    let mut objects = BTreeMap::new();
    // Inline bootstrap generations have no external file. A later
    // replacement still needs a predecessor and must enter the snapshot.
    let mut prior = c
        .prepare("SELECT uuid FROM main.session_records")
        .map_err(err)?;
    for id in prior
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(err)?
    {
        objects.insert(id.map_err(err)?, None);
    }
    let mut cursor = 0;
    loop {
        let page =
            connect_durable::session_journal::record_snapshot_page(c, cursor).map_err(err)?;
        if page.is_empty() {
            break;
        }
        for e in page {
            cursor = e.seq;
            match e.fact.subject_kind {
                SUBJECT_RECORD_OBJECT => {
                    let d = decode(&e)?.change;
                    if let Action::Create(created) = d.action {
                        if objects.insert(d.id, Some(created.object)).is_some() {
                            return Err(Error::storage());
                        }
                    }
                }
                connect_durable::session_journal::SUBJECT_RECORD => {
                    if let Some((id, obj)) = mutations::journal::inventory(&e)? {
                        *objects.get_mut(&id).ok_or_else(Error::storage)? = obj;
                    }
                }
                _ => (),
            }
        }
    }
    Ok(objects.into_values().flatten().map(|o| o.blob()).collect())
}
