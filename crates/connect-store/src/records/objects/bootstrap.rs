//! Import pre-journal record generations and deadlines exactly once before
//! replay. Public epochs and private records stay distinct. A retained ID or
//! terminal selection can never be claimed by a new operation after restart.
use super::*;

impl Vault {
    pub(in crate::records) fn bootstrap(&self, c: &Connection) -> Result<()> {
        let mut s = self.state.write().map_err(err)?;
        let mut intents = c
            .prepare("SELECT uuid FROM main.session_record_intents WHERE state='pending'")
            .map_err(err)?;
        let mut pending = intents.query([]).map_err(err)?;
        while let Some(row) = pending.next().map_err(err)? {
            let id: String = row.get(0).map_err(err)?;
            let intent = outcomes::intent(c, &id)?.ok_or_else(Error::storage)?;
            let k = (
                intent.scope.conversation_id.clone(),
                intent.scope.session_id.clone(),
            );
            if s.sessions.insert(k.clone(), id.clone()).is_some()
                || s.pending.insert(id, intent).is_some()
            {
                return Err(Error::storage());
            }
            s.by_room.entry(k.0).or_default().insert(k.1);
        }
        let mut records = c
            .prepare(
                "SELECT r.uuid,r.tenant_id,r.conversation_id,r.session_id,
             r.location,r.body_hash,r.manifest_hash,r.revision,r.deleted,r.body,r.manifest,
             r.retention_due,r.document_expires_at,i.state,i.format_version,a.owner_id
             FROM main.session_records r
             LEFT JOIN main.session_record_intents i ON i.uuid=r.uuid AND i.tenant_id=r.tenant_id
                AND i.conversation_id=r.conversation_id AND i.session_id=r.session_id
             LEFT JOIN main.audience_resources a ON a.kind='record' AND a.id=r.uuid
                AND a.conversation_id=r.conversation_id",
            )
            .map_err(err)?;
        let mut audiences = c.prepare("SELECT source_group,participant_id,membership_epoch
            FROM main.session_record_audiences WHERE uuid=?1 ORDER BY source_group,participant_id,membership_epoch").map_err(err)?;
        let mut rows = records.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let id: String = r.get(0).map_err(err)?;
            let scope = RecordScope {
                tenant_id: r.get(1).map_err(err)?,
                conversation_id: r.get(2).map_err(err)?,
                session_id: r.get(3).map_err(err)?,
            };
            scope.validate()?;
            let handle = RecordHandle {
                location: r.get(4).map_err(err)?,
                body_hash: r.get(5).map_err(err)?,
                manifest_hash: r.get(6).map_err(err)?,
                revision: r.get(7).map_err(err)?,
            };
            if selected_uuid(&handle.location).as_ref() != Some(&id)
                || s.pending.contains_key(&id)
                || s.current.contains_key(&id)
            {
                return Err(Error::storage());
            }
            let k = (scope.conversation_id.clone(), scope.session_id.clone());
            let owner = r
                .get::<_, Option<String>>(15)
                .map_err(err)?
                .unwrap_or_default();
            let epochs = match r.get::<_, Option<String>>(13).map_err(err)?.as_deref() {
                None => None,
                Some("ready") if r.get::<_, u64>(14).map_err(err)? == 2 && !owner.is_empty() => {
                    if s.sessions.insert(k.clone(), id.clone()).is_some() {
                        return Err(Error::storage());
                    }
                    s.by_room
                        .entry(k.0.clone())
                        .or_default()
                        .insert(k.1.clone());
                    let list = audiences
                        .query_map([&id], |v| {
                            Ok(RecordSourceEpoch {
                                source_group: v.get(0)?,
                                participant_id: v.get(1)?,
                                membership_epoch: v.get(2)?,
                            })
                        })
                        .map_err(err)?
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map_err(err)?;
                    if list.len() > 4096 {
                        return Err(Error::storage());
                    }
                    Some(Arc::new(list))
                }
                _ => return Err(Error::storage()),
            };
            let (object, bytes) = if r.get::<_, bool>(8).map_err(err)? {
                (None, None)
            } else {
                // These immutable bytes have no external blob. Their verified
                // handle survives only until the next journal generation.
                let bytes = RecordBytes {
                    uuid: id.clone(),
                    body: r.get(9).map_err(err)?,
                    manifest: r.get(10).map_err(err)?,
                };
                bytes.validate()?;
                let (due, expires) = retention::deadlines(Some(&bytes))?;
                if handle != bytes.handle(handle.revision)
                    || due != r.get(11).map_err(err)?
                    || expires != r.get(12).map_err(err)?
                {
                    return Err(Error::storage());
                }
                if let Some(at) = due {
                    s.deadlines.insert((at, id.clone()));
                }
                let object = Object {
                    name: String::new(),
                    sha256: hex::encode(
                        Sha256::new()
                            .chain_update(&bytes.body)
                            .chain_update(&bytes.manifest)
                            .finalize(),
                    ),
                    body: bytes.body.len(),
                    manifest: bytes.manifest.len(),
                    due,
                    expires,
                    availability: readiness::manifest_policy(&bytes.manifest)
                        .unwrap_or(Availability::Denied),
                };
                (Some(object), Some(Arc::new(bytes)))
            };
            *s.counts.entry(k).or_default() += 1;
            s.current.insert(
                id,
                Current {
                    scope,
                    owner,
                    handle,
                    epochs,
                    object,
                    bytes,
                },
            );
        }
        let mut q = c
            .prepare(
                "SELECT operation_id,uuid,expected_json,cutoff,decision_json,state
            FROM main.record_retention_jobs",
            )
            .map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let operation: String = r.get(0).map_err(err)?;
            let id: String = r.get(1).map_err(err)?;
            if s.by_op.insert(operation.clone(), id.clone()).is_some() {
                return Err(Error::storage());
            }
            let current = s.current.get(&id).ok_or_else(Error::storage)?;
            if r.get::<_, String>(5).map_err(err)? != "pending" {
                continue;
            }
            let expected: RecordHandle =
                serde_json::from_str(&r.get::<_, String>(2).map_err(err)?).map_err(err)?;
            let cutoff = r.get(3).map_err(err)?;
            if current.handle != expected || current.object.is_none() {
                // An already published replacement supersedes this job.
                continue;
            }
            if current
                .object
                .as_ref()
                .and_then(|o| o.due)
                .is_none_or(|due| due > cutoff)
            {
                return Err(Error::storage());
            }
            let decision: retention::Decision =
                serde_json::from_str(&r.get::<_, String>(4).map_err(err)?).map_err(err)?;
            decision.validate()?;
            s.selections.insert((cutoff, id.clone()));
            if s.jobs
                .insert(
                    id,
                    Job {
                        operation,
                        expected,
                        cutoff,
                        decision,
                    },
                )
                .is_some()
            {
                return Err(Error::storage());
            }
        }
        let mut notices = c
            .prepare(
                "SELECT f.uuid,f.conversation_id,f.session_id,
            a.identity_id,a.participant_id,a.membership_epoch FROM main.record_ready_facts f
            LEFT JOIN main.record_ready_audiences a ON a.uuid=f.uuid
            ORDER BY f.uuid,a.participant_id,a.membership_epoch",
            )
            .map_err(err)?;
        let mut rows = notices.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let id: String = r.get(0).map_err(err)?;
            let d = s.current.get(&id).ok_or_else(Error::storage)?;
            if d.scope.conversation_id != r.get::<_, String>(1).map_err(err)?
                || d.scope.session_id != r.get::<_, String>(2).map_err(err)?
                || d.epochs.is_none()
            {
                return Err(Error::storage());
            }
            let list = s.prior_ready.entry(id).or_default();
            if let Some(identity) = r.get::<_, Option<String>>(3).map_err(err)? {
                list.push((identity, r.get(4).map_err(err)?, r.get(5).map_err(err)?));
            }
        }
        Ok(())
    }
}
