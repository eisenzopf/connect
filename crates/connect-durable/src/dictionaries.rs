//! The only writer of `durable_tenants`, `durable_principals` and
//! `durable_sessions`.
//!
//! Tenants and principals are client-supplied text, interned once into an
//! INTEGER key. The writer's map ([`Interner`]) holds **only live entries**:
//! an entry exists while at least one pin holds it. [`Tx::tenant`] and
//! [`Tx::principal`] take a pin; [`crate::Durable::release`] drops it, and the
//! entry leaves the map with its last pin. The runtime pins what its loaded
//! owners use (an owner's principal, a loaded conversation's members) and
//! releases on unload, so the map is bounded by live state, never by history.
//! A hit costs no statement. A miss costs one indexed read on the
//! dictionary's UNIQUE column; a new name adds one INSERT, once.
//!
//! Sessions are server-issued: [`Tx::new_session`] is one INSERT and the
//! external ID is the encoded key, so no text column, index or map exists.
//! A session row is the durable record that the session opened.
use crate::check::{self, storage};
use crate::keys::{ConversationKey, Keys, PrincipalKey, SessionKey, TenantKey};
use crate::worker::{Reads, Tx, Undo};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;

struct Pinned {
    key: i64,
    pins: u32,
}

/// Live name-to-key maps. Only pinned entries are present.
#[derive(Default)]
pub(crate) struct Interner {
    tenants: HashMap<Box<str>, Pinned>,
    tenant_names: HashMap<i64, Box<str>>,
    principals: HashMap<(i64, Box<str>), Pinned>,
    principal_names: HashMap<i64, (i64, Box<str>)>,
}

impl Interner {
    pub(crate) fn tenants(&self) -> usize {
        self.tenants.len()
    }
    pub(crate) fn principals(&self) -> usize {
        self.principals.len()
    }

    fn pin_tenant(&mut self, id: &str, key: i64) {
        self.tenants
            .entry(id.into())
            .or_insert(Pinned { key, pins: 0 })
            .pins += 1;
        self.tenant_names.entry(key).or_insert_with(|| id.into());
    }

    fn pin_principal(&mut self, tenant: i64, id: &str, key: i64) {
        self.principals
            .entry((tenant, id.into()))
            .or_insert(Pinned { key, pins: 0 })
            .pins += 1;
        self.principal_names
            .entry(key)
            .or_insert_with(|| (tenant, id.into()));
    }

    pub(crate) fn unpin_tenant(&mut self, key: i64) {
        let Some(name) = self.tenant_names.get(&key) else {
            return;
        };
        if let Some(entry) = self.tenants.get_mut(name) {
            entry.pins -= 1;
            if entry.pins == 0 {
                self.tenants.remove(name);
                self.tenant_names.remove(&key);
            }
        }
    }

    pub(crate) fn unpin_principal(&mut self, key: i64) {
        let Some(name) = self.principal_names.get(&key) else {
            return;
        };
        let name = (name.0, name.1.clone());
        if let Some(entry) = self.principals.get_mut(&name) {
            entry.pins -= 1;
            if entry.pins == 0 {
                self.principals.remove(&name);
                self.principal_names.remove(&key);
            }
        }
    }
}

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    let max = |sql: &str| -> Result<i64> {
        c.query_row(sql, [], |r| r.get::<_, Option<i64>>(0))
            .map(|v| v.unwrap_or(0))
            .map_err(storage)
    };
    keys.tenant = max("SELECT max(tenant_k) FROM durable_tenants")?;
    keys.principal = max("SELECT max(principal_k) FROM durable_principals")?;
    keys.session = max("SELECT max(session_k) FROM durable_sessions")?;
    Ok(())
}

impl Tx<'_> {
    /// Rule D1: the tenant's key, pinned until released. Map hit: no
    /// statement. Miss: one read on `tenant_id`; new: one INSERT.
    pub fn tenant(&mut self, id: &str) -> Result<TenantKey> {
        check::id(id, "tenant_id")?;
        if let Some(entry) = self.live.names.tenants.get(id) {
            let key = entry.key;
            self.live.names.pin_tenant(id, key);
            self.undo.push(Undo::Tenant(key));
            return Ok(TenantKey(key));
        }
        let found: Option<i64> = self
            .sql
            .prepare_cached("SELECT tenant_k FROM durable_tenants WHERE tenant_id=?1")
            .map_err(storage)?
            .query_row([id], |r| r.get(0))
            .optional()
            .map_err(storage)?;
        let key = match found {
            Some(key) => key,
            None => {
                let key = self.keys.tenant + 1;
                self.sql
                    .prepare_cached("INSERT INTO durable_tenants(tenant_k,tenant_id) VALUES(?1,?2)")
                    .map_err(storage)?
                    .execute(params![key, id])
                    .map_err(storage)?;
                self.keys.tenant = key;
                self.bytes += id.len() + 8;
                key
            }
        };
        self.live.names.pin_tenant(id, key);
        self.undo.push(Undo::Tenant(key));
        Ok(TenantKey(key))
    }

    /// Rule D2: the principal's key within its tenant, pinned until
    /// released. Map hit: no statement. Miss: one read on
    /// `(tenant_k, principal_id)`; new: one INSERT.
    pub fn principal(&mut self, tenant: TenantKey, id: &str) -> Result<PrincipalKey> {
        check::id(id, "principal_id")?;
        check::assigned(tenant.0, self.keys.tenant, "tenant key")?;
        if let Some(entry) = self.live.names.principals.get(&(tenant.0, id.into())) {
            let key = entry.key;
            self.live.names.pin_principal(tenant.0, id, key);
            self.undo.push(Undo::Principal(key));
            return Ok(PrincipalKey {
                key,
                tenant: tenant.0,
            });
        }
        let found: Option<i64> = self
            .sql
            .prepare_cached(
                "SELECT principal_k FROM durable_principals WHERE tenant_k=?1 AND principal_id=?2",
            )
            .map_err(storage)?
            .query_row(params![tenant.0, id], |r| r.get(0))
            .optional()
            .map_err(storage)?;
        let key = match found {
            Some(key) => key,
            None => {
                let key = self.keys.principal + 1;
                self.sql
                    .prepare_cached("INSERT INTO durable_principals(principal_k,tenant_k,principal_id) VALUES(?1,?2,?3)")
                    .map_err(storage)?
                    .execute(params![key, tenant.0, id])
                    .map_err(storage)?;
                self.keys.principal = key;
                self.bytes += id.len() + 16;
                key
            }
        };
        self.live.names.pin_principal(tenant.0, id, key);
        self.undo.push(Undo::Principal(key));
        Ok(PrincipalKey {
            key,
            tenant: tenant.0,
        })
    }

    /// Rule D3: a session opened in a conversation. One INSERT; the external
    /// session ID is [`SessionKey::external`].
    pub fn new_session(&mut self, conversation: ConversationKey) -> Result<SessionKey> {
        check::assigned(conversation.0, self.keys.conversation, "conversation key")?;
        let key = self.keys.session + 1;
        self.sql
            .prepare_cached("INSERT INTO durable_sessions(session_k,conversation_k) VALUES(?1,?2)")
            .map_err(storage)?
            .execute(params![key, conversation.0])
            .map_err(storage)?;
        self.keys.session = key;
        self.bytes += 16;
        Ok(SessionKey(key))
    }
}

/// Up to `limit` principal keys above `after`, in key order: the delivery
/// sweep of journal retention walks the recipient keyspace with this.
pub(crate) fn principal_keys_after(c: &Connection, after: i64, limit: usize) -> Result<Vec<i64>> {
    let limit = i64::try_from(limit).map_err(|_| Error::Invalid("limit"))?;
    c.prepare_cached(
        "SELECT principal_k FROM durable_principals WHERE principal_k>?1 ORDER BY principal_k LIMIT ?2",
    )
    .map_err(storage)?
    .query_map(params![after, limit], |r| r.get(0))
    .map_err(storage)?
    .collect::<rusqlite::Result<Vec<i64>>>()
    .map_err(storage)
}

impl Reads<'_> {
    /// The conversation a session belongs to.
    pub fn session_conversation(&self, session: SessionKey) -> Result<Option<ConversationKey>> {
        self.sql
            .prepare_cached("SELECT conversation_k FROM durable_sessions WHERE session_k=?1")
            .map_err(storage)?
            .query_row([session.0], |r| r.get(0))
            .optional()
            .map(|k| k.map(ConversationKey))
            .map_err(storage)
    }

    /// A principal's text ID, for presenting a stored key.
    pub fn principal_id(&self, principal: PrincipalKey) -> Result<Option<String>> {
        self.sql
            .prepare_cached("SELECT principal_id FROM durable_principals WHERE principal_k=?1")
            .map_err(storage)?
            .query_row([principal.key], |r| r.get(0))
            .optional()
            .map_err(storage)
    }
}
