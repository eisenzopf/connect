//! Validate the inventoried descriptions before enabling dispatch, copying
//! a stopped installation or publishing a restore. Orphans are never copied.
use super::*;
use std::collections::BTreeSet;

pub(super) fn root(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_owned();
    name.push(".private-sdp");
    name.into()
}

fn inventory(c: &Connection, vault: Option<&Vault>) -> Result<BTreeSet<String>> {
    let mut refs = BTreeSet::new();
    let mut offers = c
        .prepare(
            "SELECT n.identity_id,m.operation_id,p.conversation_id,n.session_id,n.id,
                json_extract(m.offer_json,'$.substrate_setup.sdp')
         FROM connection_offers m
         LEFT JOIN connections n ON n.id=m.connection_id
         LEFT JOIN participants p ON p.participant_id=n.participant_id
         WHERE json_type(m.offer_json,'$.substrate_setup.sdp') IS NOT NULL",
        )
        .map_err(io)?;
    let mut rows = offers.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let field = |i: usize| row.get::<_, String>(i).map_err(io);
        let scope = offer_scope(&field(0)?, &field(1)?, &field(2)?, &field(3)?, &field(4)?);
        let reference = field(5)?;
        vault.ok_or_else(Error::storage)?.read(&scope, &reference)?;
        refs.insert(reference);
    }

    // Include refused preparations and wire rejections, even when the
    // original had no live connection and hence no connection_offers row.
    let mut originals = c
        .prepare(
            "SELECT owner_id,intent_json,digest,command_type,operation_id
         FROM operations WHERE command_type IN ('connection.prepare','connection.offer')
         AND (json_type(intent_json,'$.offer.substrate_setup.sdp') IS NOT NULL
           OR json_type(intent_json,'$.request.intent.offer.substrate_setup.sdp') IS NOT NULL)",
        )
        .map_err(io)?;
    let mut rows = originals.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let field = |i: usize| row.get::<_, String>(i).map_err(io);
        let mut value: Value = serde_json::from_str(&field(1)?).map_err(io)?;
        let intent = if field(3)? == "connection.prepare" {
            if value["request"]["preparation_id"] != field(4)? {
                return Err(Error::storage());
            }
            &mut value["request"]["intent"]
        } else {
            if value["operation_id"] != field(4)? {
                return Err(Error::storage());
            }
            &mut value
        };
        let scope = offer_scope(
            &field(0)?,
            intent["operation_id"].as_str().ok_or_else(Error::storage)?,
            intent["conversation_id"]
                .as_str()
                .ok_or_else(Error::storage)?,
            intent["session_id"].as_str().ok_or_else(Error::storage)?,
            intent["connection_id"]
                .as_str()
                .ok_or_else(Error::storage)?,
        );
        let slot = intent
            .pointer_mut("/offer/substrate_setup/sdp")
            .ok_or_else(Error::storage)?;
        let reference = slot.as_str().ok_or_else(Error::storage)?.to_owned();
        *slot = Value::String(vault.ok_or_else(Error::storage)?.read(&scope, &reference)?);
        if crate::transitions::digest(&value)?.0 != field(2)? {
            return Err(Error::storage());
        }
        refs.insert(reference);
    }

    super::replacement::inventory(c, vault, &mut refs)?;
    let mut ice = c.prepare(
        "SELECT o.record_id,i.previous_local_answer,i.answer_sdp FROM operations o
         LEFT JOIN native_webrtc_ice_operations i ON i.operation_record_id=o.record_id
         WHERE o.command_type='connection.update' AND json_extract(o.intent_json,'$.payload.action')='ice-restart'",
    ).map_err(io)?;
    let mut rows = ice.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let record: String = row.get(0).map_err(io)?;
        let e = super::ice::evidence(c, vault.ok_or_else(Error::storage)?, &record)?;
        refs.insert(e.proposed_ref);
        refs.insert(e.previous_ref);
        for i in [1, 2] {
            if let Some(reference) = row.get::<_, Option<String>>(i).map_err(io)? {
                refs.insert(reference);
            }
        }
    }
    let invalid:bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM native_webrtc_ice_state s
         WHERE (s.ice_generation=0 AND NOT EXISTS(
           SELECT 1 FROM native_admission_sources a JOIN connection_offers m
           ON a.connection_id=m.connection_id AND a.operation_id=m.operation_id
           WHERE a.operation_record_id=s.parent_record_id AND a.connection_id=s.connection_id
           AND json_extract(m.offer_json,'$.substrate_setup.sdp')=s.remote_offer))
         OR (s.ice_generation>0 AND NOT EXISTS(
           SELECT 1 FROM native_webrtc_ice_operations i WHERE i.operation_record_id=s.last_record_id
           AND i.parent_record_id=s.parent_record_id AND i.committed=1
           AND i.expected_ice_generation+1=s.ice_generation AND i.proposed_remote_offer=s.remote_offer))
         OR s.ice_generation!=(SELECT count(*) FROM native_webrtc_ice_operations i
           WHERE i.parent_record_id=s.parent_record_id AND i.committed=1))
         OR EXISTS(SELECT 1 FROM native_webrtc_ice_operations i JOIN operations o ON o.record_id=i.operation_record_id
           WHERE o.command_type!='connection.update' OR json_extract(o.intent_json,'$.payload.action') IS NOT 'ice-restart'
           OR (i.committed=1 AND o.state!='completed'))",[],|r|r.get(0)).map_err(io)?;
    if invalid {
        return Err(Error::storage());
    }
    Ok(refs)
}

impl Vault {
    pub(crate) fn activate(store: &Store, ids: &IdCodec, c: &Connection) -> Result<Arc<Self>> {
        let storage = if store.is_ephemeral() {
            Storage::Memory(Default::default())
        } else {
            Storage::Disk(root(store.path()))
        };
        let vault = Self::new(ids, storage)?;
        let retained = inventory(c, Some(&vault))?;
        // Only at exclusive startup, after authenticating the complete set.
        // A staged object left by rollback or death is never a receipt.
        if let Storage::Disk(path) = &vault.storage {
            if path.try_exists().map_err(io)? {
                directory(path, false)?;
                for item in fs::read_dir(path).map_err(io)? {
                    let item = item.map_err(io)?;
                    let name = item.file_name().into_string().map_err(io)?;
                    if retained.contains(&name) {
                        continue;
                    }
                    if identifier(&name).is_ok() {
                        vault.decrypt(&name, &mut vault.storage.read(&name)?)?;
                    } else if !name.strip_prefix(".stage-").is_some_and(|suffix| {
                        suffix.len() == 6 && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
                    }) {
                        return Err(Error::storage());
                    }
                    private(&fs::symlink_metadata(item.path()).map_err(io)?, false)?;
                    fs::remove_file(item.path()).map_err(io)?;
                }
                fs::File::open(path)
                    .and_then(|f| f.sync_all())
                    .map_err(io)?;
            }
        }
        Ok(Arc::new(vault))
    }

    pub(crate) fn copy_snapshot(&self, database: &Path) -> Result<()> {
        let c = Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(io)?;
        let destination = Storage::Disk(root(database));
        for reference in inventory(&c, Some(self))? {
            let bytes = self.storage.read(&reference)?;
            self.decrypt(&reference, &mut bytes.clone())?;
            destination.publish(&reference, bytes.clone())?;
            if destination.read(&reference)? != bytes {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
}

impl Store {
    /// Offline recovery only. Check the bytes against the captured SQLite
    /// snapshot, not a later inventory of a running service. No API returns
    /// descriptions or keys to a backup caller.
    pub fn protected_sdp_snapshot(
        database: &Path,
        ids: Option<&IdCodec>,
        destination: Option<&Path>,
    ) -> Result<()> {
        let vault = ids
            .map(|id| Vault::new(id, Storage::Disk(root(database))))
            .transpose()?;
        if let (Some(vault), Some(target)) = (vault.as_ref(), destination) {
            return vault.copy_snapshot(target);
        }
        let c = Connection::open_with_flags(
            destination.unwrap_or(database),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(io)?;
        let retained = inventory(&c, vault.as_ref())?;
        let path = root(destination.unwrap_or(database));
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                private(&meta, true)?;
                for entry in fs::read_dir(path).map_err(io)? {
                    let name = entry.map_err(io)?.file_name().into_string().map_err(io)?;
                    if !retained.contains(&name) {
                        return Err(Error::storage());
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && retained.is_empty() => (),
            Err(e) => return Err(io(e)),
        }
        Ok(())
    }
}
