//! Read-only direct credential verification for operator setup and recovery.
//! Do not open a writer, run migrations, or authorize a grant from raw JSON.
//! This path does not participate in runtime admission.
use super::*;
use crate::{operations::application::Originals, CredentialMetadata};
use connect_durable::session_journal::{credential_recovery, SUBJECT_CREDENTIAL_GRANT};
use std::path::Path;

fn err<T>(_: T) -> Error {
    Error::storage()
}

/// Read historical bindings before the live directory is installed. A replay
/// owns one cursor and at most one page of signed decisions. Never publish
/// this temporary index or use it to authorize a new command.
#[derive(Default)]
pub(crate) struct History(Option<Box<Cursor>>);
struct Cursor {
    index: Originals,
    verifier: connect_durable::InstallationVerifier,
    pending: std::collections::VecDeque<connect_durable::session_journal::Entry>,
    after: i64,
    done: bool,
}
impl History {
    pub(crate) fn before(&mut self, c: &rusqlite::Connection, seq: i64) -> Result<&Originals> {
        self.load(c, Some(seq))
    }
    /// Bind a new private attempt to its original issuer at the journal cut.
    /// An already installed directory may include later grants, so only
    /// immutable bootstrap credentials can supplement this prefix.
    pub(crate) fn matches_credential(
        &mut self,
        c: &rusqlite::Connection,
        seq: i64,
        id: &str,
        issuer: &str,
    ) -> Result<bool> {
        let index = self.before(c, seq)?;
        let owner = index.identities.get(issuer).map_err(err)?;
        if owner.revoked || index.credentials.withdrawn(issuer, Some(id))? {
            return Ok(false);
        }
        if let Some(grant) = index.credentials.get(id)? {
            return Ok(!grant.revoked
                && grant.identity == issuer
                && owner.keys == Some(grant.keys)
                && owner.tenant_id == grant.tenant);
        }
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.credentials WHERE id=?1 AND identity_id=?2 AND revoked=0)",
            [id, issuer],
            |r| r.get(0),
        ).map_err(err)
    }
    /// Whether a room had this address at the journal cut. A room opened by
    /// the mounted writer has only a signed opening. Its SQL projection is
    /// installed with the live directory, after this replay.
    pub(crate) fn matches_room(
        &mut self,
        c: &rusqlite::Connection,
        seq: i64,
        id: &str,
        tenant: &str,
        (tenant_k, room): (i64, i64),
    ) -> Result<bool> {
        use rusqlite::OptionalExtension;
        let stored: Option<(String, i64)> = c
            .query_row(
                "SELECT tenant_id,conversation_k FROM main.conversations WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(err)?;
        if let Some((owner, key)) = stored {
            return Ok(owner == tenant && key == room);
        }
        self.load(c, Some(seq))?;
        let cursor = self.0.as_ref().ok_or_else(Error::storage)?;
        let Some(entry) =
            connect_durable::session_journal::room_opening(c, tenant_k, room, seq).map_err(err)?
        else {
            return Ok(false);
        };
        crate::membership::journal::opening::inspect(
            &entry,
            &cursor.verifier,
            &cursor.index.identities,
            id,
            tenant,
        )
    }
    fn load(&mut self, c: &rusqlite::Connection, until: Option<i64>) -> Result<&Originals> {
        if self.0.is_none() {
            let index = Originals::default();
            index.identities.bootstrap(c)?;
            self.0 = Some(Box::new(Cursor {
                index,
                verifier: connect_durable::installation_verifier(c).map_err(err)?,
                pending: Default::default(),
                after: 0,
                done: false,
            }));
        }
        let cursor = self.0.as_mut().ok_or_else(Error::storage)?;
        if until.is_some_and(|seq| seq <= cursor.after) {
            return Err(Error::storage());
        }
        while !cursor.done {
            if cursor.pending.is_empty() {
                cursor.pending = credential_recovery(c, cursor.after).map_err(err)?.into();
            }
            let Some(next) = cursor.pending.front() else {
                cursor.done = true;
                break;
            };
            if until.is_some_and(|seq| next.seq >= seq) {
                break;
            }
            let entry = cursor.pending.pop_front().ok_or_else(Error::storage)?;
            cursor.after = entry.seq;
            if entry.fact.subject_kind == SUBJECT_CREDENTIAL_GRANT {
                grants::inspect(&entry, &cursor.verifier, &cursor.index)?;
            } else if crate::enrollment::journal::matches(&entry) {
                // Device grants are never direct bearers for offline inspection.
                if until.is_some() {
                    crate::enrollment::journal::inspect(
                        c,
                        &entry,
                        &cursor.verifier,
                        &cursor.index,
                    )?;
                }
            } else {
                crate::provisioning::journal::inspect(&entry, &cursor.verifier, &cursor.index)?;
            }
        }
        Ok(&cursor.index)
    }
}

impl Store {
    /// Verify a local operator or direct credential and its current identity
    /// against one read snapshot. Device grants and delegation require their
    /// specialized mounted owners and cannot be recovered as a direct bearer.
    pub fn inspect_file_credential(path: &Path, token: &str) -> Result<CredentialMetadata> {
        let digest = bearer_digest(token)?;
        let mut connection =
            rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(err)?;
        let tx = connection.transaction().map_err(err)?;
        let current = match crate::peer_credentials::metadata_for_verifier(&tx, &digest) {
            Ok(meta) if meta.enrollment.is_none() && meta.user_authorization.is_none() => {
                Some(meta)
            }
            Ok(_) => return Err(Error::unauthorized()),
            Err(e) if e.code == "unauthorized" => None,
            Err(e) => return Err(e),
        };
        if !tx.query_row("SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='durable_journal_facts')",[],|r|r.get::<_,bool>(0)).map_err(err)? {
            return current.ok_or_else(Error::unauthorized);
        }
        let mut history = History::default();
        let index = history.load(&tx, None)?;
        let at = now();
        let mut selected = current;
        if let Some(meta) = selected.as_mut() {
            let parent = index.identities.get(&meta.actor.identity_id)?;
            if parent.revoked
                || parent.tenant_id != meta.tenant_id
                || meta.installation_id != index.identities.installation()?
                || (meta.durable_keys.is_some() && meta.durable_keys != parent.keys)
            {
                return Err(Error::unauthorized());
            }
            meta.durable_keys = parent.keys;
        }
        for grant in index.credentials.active(None, at)? {
            if !grant.matches(&digest) {
                continue;
            }
            if selected.is_some() || grant.enrollment.is_some() || grant.consent.is_some() {
                return Err(Error::unauthorized());
            }
            let parent = index.identities.get(&grant.identity)?;
            let metadata = grant.metadata(at)?;
            if parent.revoked
                || parent.tenant_id != grant.tenant
                || parent.keys != Some(grant.keys)
                || metadata.installation_id != index.identities.installation()?
            {
                return Err(Error::unauthorized());
            }
            selected = Some(metadata);
        }
        selected.ok_or_else(Error::unauthorized)
    }
}

/// Match the isolated Store test writer. A simulated restart must use the
/// original file, including its permissions, and cannot replace it.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_installation(path: &Path) {
    use std::io::Write;
    let mut file = path.as_os_str().to_owned();
    file.push(".durable-installation");
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let expected = [&[4u8; 16][..], &[3u8; 32][..]].concat();
    match options.open(&file) {
        Ok(mut f) => f.write_all(&expected).unwrap(),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            assert!(std::fs::read(file).unwrap() == expected);
        }
        Err(e) => panic!("Cannot install test writer file {e}"),
    }
}
