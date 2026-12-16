//! Bounded, exact startup targets. Installation ownership is separate from the
//! per-resource write fences held through each immediate maintenance transaction.
use crate::{AuthorityGuardSet, AuthorityMode, AuthorityScope, AuthorityWait, Store};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    ConnectionEpoch,
}
pub(crate) struct Candidate {
    pub id: String,
    cid: String,
    owner: Option<String>,
}
impl Candidate {
    fn scopes(&self) -> Result<Vec<AuthorityScope>> {
        let mut result = vec![AuthorityScope::conversation(
            &self.cid,
            AuthorityMode::Write,
        )?];
        if let Some(owner) = &self.owner {
            result.push(AuthorityScope::identity(owner, AuthorityMode::Write)?);
        }
        Ok(result)
    }
}
impl Kind {
    fn query(self) -> &'static str {
        match self {
            Self::ConnectionEpoch => "SELECT c.id,s.conversation_id,c.identity_id,c.participant_id,c.membership_epoch
                FROM main.connections c LEFT JOIN main.participants s ON s.participant_id=c.participant_id
                 AND s.identity_id=c.identity_id AND s.tenant_id=c.tenant_id
                 AND c.membership_epoch BETWEEN 1 AND s.membership_epoch
                WHERE c.state IN ('preparing','ready','active','held','retiring')
                  AND (c.observed_runtime_id IS NULL OR c.observed_runtime_id!=?1)",
        }
    }
    fn id_column(self) -> &'static str {
        match self {
            Self::ConnectionEpoch => "c.id",
        }
    }
}
fn select(
    epoch: &str,
    c: &Connection,
    kind: Kind,
    limit: u32,
    record: Option<&str>,
) -> Result<Vec<Candidate>> {
    let sql = if record.is_some() {
        format!("{} AND {}=?2", kind.query(), kind.id_column())
    } else {
        format!("{} ORDER BY {} LIMIT ?2", kind.query(), kind.id_column())
    };
    let value = record
        .map(|id| rusqlite::types::Value::Text(id.to_owned()))
        .unwrap_or_else(|| i64::from(limit).into());
    let mut st = c.prepare(&sql).map_err(|_| Error::storage())?;
    let installation = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let mut result = Vec::new();
    let rows = st
        .query_map(params![epoch, value], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, u64>(4)?,
            ))
        })
        .map_err(|_| Error::storage())?;
    for row in rows {
        let (id, physical, identity, participant, appearance) =
            row.map_err(|_| Error::storage())?;
        let cid = match installation.session_writer.get() {
            Some(bound) => {
                let restored =
                    bound
                        .grants
                        .connection_fence_room(&participant, &identity, appearance)?;
                if matches!((&restored, &physical), (Some(a), Some(b)) if a != b) {
                    return Err(Error::storage());
                }
                restored.or(physical).ok_or_else(Error::storage)?
            }
            None => {
                let Some(cid) = physical else {
                    // Only the installed fold can authenticate this participant.
                    // Resume the remaining prefix before the writer becomes ready.
                    installation
                        .deferred_connection_fence
                        .store(true, std::sync::atomic::Ordering::Release);
                    break;
                };
                cid
            }
        };
        result.push(Candidate {
            id,
            cid,
            owner: Some(identity),
        });
    }
    Ok(result)
}
fn prefix(
    epoch: &str,
    c: &Connection,
    kind: Kind,
    limit: u32,
) -> Result<(Vec<String>, Vec<AuthorityScope>)> {
    let mut ids = vec![];
    let mut scopes = BTreeSet::new();
    for candidate in select(epoch, c, kind, limit, None)? {
        let extra = candidate.scopes()?;
        if scopes.len() + extra.iter().filter(|s| !scopes.contains(*s)).count() > 64 {
            break;
        }
        scopes.extend(extra);
        ids.push(candidate.id);
    }
    Ok((ids, scopes.into_iter().collect()))
}
impl Store {
    pub(crate) fn startup_batch(
        &self,
        kind: Kind,
        limit: u32,
    ) -> Result<(Vec<String>, Arc<AuthorityGuardSet>)> {
        let _runtime = self.require_runtime_owner()?;
        if limit == 0 || limit > 1000 {
            return Err(Error::new("invalid-request", "Invalid startup batch limit"));
        }
        let wait = AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        loop {
            let (_, scopes) = prefix(self.runtime_epoch(), &*self.connection()?, kind, limit)?;
            let guard = self.acquire_authority(&scopes, &wait)?;
            let (ids, scopes) = prefix(self.runtime_epoch(), &*self.connection()?, kind, limit)?;
            if self.authority_covers(&guard, &scopes) {
                return Ok((ids, guard));
            }
        }
    }
    pub(crate) fn startup_rows(
        &self,
        c: &Connection,
        kind: Kind,
        ids: &[String],
        guard: &AuthorityGuardSet,
    ) -> Result<Vec<Candidate>> {
        let _runtime = self.require_runtime_owner()?;
        let mut result = vec![];
        for id in ids {
            for candidate in select(self.runtime_epoch(), c, kind, 1, Some(id))? {
                if !self.authority_covers(guard, &candidate.scopes()?) {
                    return Err(Error::new(
                        "authority-unavailable",
                        "Startup authority targets changed",
                    ));
                }
                result.push(candidate);
            }
        }
        Ok(result)
    }
}
