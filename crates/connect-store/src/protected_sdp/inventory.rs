//! Validate the inventoried descriptions before enabling dispatch, copying
//! a stopped installation or publishing a restore. Orphans are never copied.
use super::*;
use std::collections::BTreeSet;

pub(super) fn root(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_owned();
    name.push(".private-sdp");
    name.into()
}

pub(super) fn inventory(
    c: &Connection,
    vault: Option<&Vault>,
    install: bool,
) -> Result<BTreeSet<String>> {
    let mut refs = BTreeSet::new();
    let (parents, publications) = parent::recover(c, vault)?;
    parents.retained(&mut refs)?;
    let preparations =
        crate::connection_control::preparation::recover(c, vault, &parents, &mut refs)?;
    let mut offers = c
        .prepare(
            "SELECT connection_id, json_extract(offer_json,'$.substrate_setup.sdp')
         FROM main.connection_offers WHERE json_type(offer_json,'$.substrate_setup.sdp') IS NOT NULL",
        )
        .map_err(io)?;
    let mut rows = offers.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let connection: String = row.get(0).map_err(io)?;
        let commitment: String = row.get(1).map_err(io)?;
        let scope = publications
            .replacement_scope(c, &parents, &connection, &commitment)?
            .map(Ok)
            .unwrap_or_else(|| publications.scope(c, &connection, &commitment))?;
        let (_, name) = parents.read(vault.ok_or_else(Error::storage)?, &scope, &commitment)?;
        refs.insert(name);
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
        let (plain, name) = parents.read(vault.ok_or_else(Error::storage)?, &scope, &reference)?;
        *slot = Value::String(plain);
        if crate::transitions::digest(&value)?.0 != field(2)? {
            return Err(Error::storage());
        }
        refs.insert(name);
    }

    super::replacement::inventory(c, vault, &parents, &mut refs)?;
    super::policy::inventory(c, vault, &parents, &mut refs)?;
    if let Some(v) = vault {
        parents.finish(v, &refs, install)?;
    }
    super::journal::recover(c, vault, &mut refs, install, &preparations)?;
    if install {
        preparations.activate(vault.ok_or_else(Error::storage)?)?;
    }
    // The active host folds these once during writer binding. Offline copies
    // have no writer, so verify the encrypted provider streams here before
    // publishing any object or accepting the restored installation.
    if !install && c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')",
        [],|row|row.get::<_,bool>(0)).map_err(io)? {
        use connect_durable::session_journal::{SUBJECT_PROVIDER_EFFECT,SUBJECT_RELEASE_CUSTODY};
        let needed:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE subject_kind IN (?1,?2,?3,?4,?5,?6))",
           rusqlite::params![SUBJECT_PROVIDER_EFFECT,SUBJECT_RELEASE_CUSTODY,connect_durable::session_journal::SUBJECT_ASSISTANT_LIFECYCLE,connect_durable::session_journal::SUBJECT_INCOMING_CONTACT,connect_durable::session_journal::SUBJECT_ROUTING,connect_durable::session_journal::SUBJECT_TELEPHONE],|row|row.get(0)).map_err(io)?;
        if needed {
            let v=vault.ok_or_else(Error::storage)?;
            crate::transitions::provider_sessions::journal::recover(c,v)?;
            crate::runtime_membership::releases::Index::recover(c,v)?;
            crate::assistant_lifecycle::recover(c,v)?;
            // An offline copy accepts no telephone work, so it owns none here.
            crate::voice::journal::recover(c,v,&crate::operations::application::Originals::default(),"",None)?;
            crate::participant_routes::bindings::verify_backup(c,v)?;
        }
    }
    Ok(refs)
}

// The host must finish replaying all owners that share the installation
// before reclaiming abandoned stages. Dropping an activation is read-only.
pub(crate) struct Activation {
    pub(crate) vault: Arc<Vault>,
    retained: BTreeSet<String>,
}

impl Vault {
    pub(crate) fn begin_activation(
        store: &Store,
        ids: &IdCodec,
        c: &Connection,
    ) -> Result<Activation> {
        let storage = if store.is_ephemeral() {
            Storage::Memory(Default::default())
        } else {
            Storage::Disk(root(store.path()))
        };
        let vault = Self::new(ids, storage)?;
        let retained = inventory(c, Some(&vault), true)?;
        Ok(Activation {
            vault: Arc::new(vault),
            retained,
        })
    }

    #[cfg(test)]
    pub(crate) fn activate(store: &Store, ids: &IdCodec, c: &Connection) -> Result<Arc<Self>> {
        Self::begin_activation(store, ids, c)?.finish()
    }
}

impl Activation {
    pub(crate) fn finish(self) -> Result<Arc<Vault>> {
        let Self { vault, retained } = self;
        // Only at exclusive startup, after authenticating the complete set.
        // A staged object left by rollback or death is never a receipt.
        if let Storage::Disk(path) = &vault.storage {
            if path.try_exists().map_err(io)? {
                directory(path, false)?;
                let mut abandoned = Vec::new();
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
                    abandoned.push(item.path());
                }
                if !abandoned.is_empty() {
                    for item in abandoned {
                        fs::remove_file(item).map_err(io)?;
                    }
                    fs::File::open(path)
                        .and_then(|f| f.sync_all())
                        .map_err(io)?;
                }
            }
        }
        Ok(vault)
    }
}

impl Vault {
    pub(crate) fn copy_snapshot(&self, database: &Path) -> Result<()> {
        let c = Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(io)?;
        let destination = Storage::Disk(root(database));
        let snapshot = c.unchecked_transaction().map_err(io)?;
        let retained = inventory(&snapshot, Some(self), false)?;
        snapshot.commit().map_err(io)?;
        for reference in retained {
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
        let snapshot = c.unchecked_transaction().map_err(io)?;
        let retained = inventory(&snapshot, vault.as_ref(), false)?;
        snapshot.commit().map_err(io)?;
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
