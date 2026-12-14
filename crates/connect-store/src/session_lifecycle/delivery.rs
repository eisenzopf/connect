//! Each admission and each delivery independently checks the current reader.
//! Return the immutable fact whose audience supplied this turn's scopes.
use crate::{Actor, AuthorityMode, AuthorityScope, PeerAuthorityGuard, Store};
use connect_protocol::{Error, Result};
use rusqlite::Connection;

pub(crate) struct Delivery<T> {
    scopes: Vec<AuthorityScope>,
    fact: T,
}

impl<T> Delivery<T> {
    pub(crate) fn checked<'a>(
        c: &Connection,
        actor: &Actor,
        cid: &str,
        fact: T,
        identities: impl Iterator<Item = &'a str>,
    ) -> Result<Self> {
        let mut scopes =
            crate::authority_admission::conversation_scopes(c, cid, AuthorityMode::Read)?;
        scopes.push(AuthorityScope::identity(
            &actor.identity_id,
            AuthorityMode::Read,
        )?);
        for identity in identities {
            scopes.push(AuthorityScope::identity(identity, AuthorityMode::Read)?);
        }
        Ok(Self {
            scopes: AuthorityScope::merged(&scopes)?,
            fact,
        })
    }
    pub(crate) fn scopes(self) -> Vec<AuthorityScope> {
        self.scopes
    }
    pub(crate) fn release(self, store: &Store, proof: &PeerAuthorityGuard) -> Result<T> {
        if !store.authority_covers(Store::peer_scopes(proof), &self.scopes) || !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(self.fact)
    }
}
