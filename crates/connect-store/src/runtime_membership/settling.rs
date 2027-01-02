//! The end of a roster change that a read of its conversation met.
use super::*;

/// What stands in the way of reading a conversation's rosters.
enum Standing {
    Nothing,
    /// A writer suspended a Session. It settles this very ticket.
    Suspended(Generation),
    /// A retired roster whose owner has still to publish the next one.
    Unpublished,
    /// A retired roster that nobody publishes again.
    Final,
}

impl Index {
    fn standing(&self, cid: &str) -> Result<Standing> {
        let installed = self.0.get().ok_or_else(Error::storage)?;
        let directory = installed.directory.read().map_err(|_| Error::storage())?;
        let ids = directory
            .dependents
            .get(&Key::new("conversation", cid, None));
        let mut standing = Standing::Nothing;
        for id in ids.into_iter().flatten() {
            if let Some(ticket) = directory.suspended.get(id.as_ref()) {
                let settled = ticket.settled.get_or_init(Generation::default);
                return Ok(Standing::Suspended(settled.clone()));
            }
            match directory.sessions.get(id) {
                Some(session) if session.generation.current() => {}
                Some(session) if session.owner == Owner::Publishing => {
                    standing = Standing::Unpublished;
                }
                _ => return Ok(Standing::Final),
            }
        }
        Ok(standing)
    }
}

impl Store {
    /// Resolves once no roster of this conversation is being changed: true
    /// when all of them can be read, false when one never will be. For a
    /// read that was refused because of such a change and has given back
    /// what it took. This grants nothing. The caller repeats the whole read.
    pub async fn rosters_settle(&self, cid: &str) -> bool {
        loop {
            // A publication, and an owner that gives up, release this after
            // they changed the directory. Listen before the look.
            let released = self.authority.release_signal().listen();
            let standing = self
                .require_runtime_owner()
                .and_then(|owner| owner.memberships.standing(cid));
            match standing {
                Ok(Standing::Nothing) => return true,
                Ok(Standing::Suspended(ticket)) => ticket.invalidated().await,
                Ok(Standing::Unpublished) => released.await,
                Ok(Standing::Final) | Err(_) => return false,
            }
        }
    }
}
