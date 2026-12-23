//! Installed audio authority for one private provider call.
//!
//! The rights are checked once, when the route is installed. Every commit that
//! can take one of them away names a key of this route: it pauses the route
//! before the change can be seen, and rechecks it before anyone else can write.
//! A packet only reads the epoch, so a held writer or SQL never pauses audio.
use super::*;
use crate::media_authorization::established::{Key, Route};
use crate::peer_authority::{
    attach_credential_keys, attach_physical_bindings, held_connection, SessionLifetime,
};
use arc_swap::ArcSwap;
use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

/// The live calls of the two private people and the person outside. A Session
/// ends in memory first, so its end is read from here and not from a commit.
type Calls = Arc<ArcSwap<Vec<SessionLifetime>>>;

/// Dropping the last owner ends the route, also for audio still queued.
pub struct PrivateProviderMediaRoute {
    route: Arc<Route>,
    calls: Calls,
    expires_at: i64,
}
impl std::fmt::Debug for PrivateProviderMediaRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateProviderMediaRoute(redacted)")
    }
}
impl PrivateProviderMediaRoute {
    /// Audio may pass now. False while a relevant change is being saved.
    pub fn current(&self) -> bool {
        self.route.epoch.current() && self.calls.load().iter().all(SessionLifetime::current)
    }
    /// This route never comes back. New audio needs a new installation.
    pub fn ended(&self) -> bool {
        self.route.epoch.is_terminal() || self.calls.load().iter().any(SessionLifetime::terminal)
    }
    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
}

struct Checked {
    keys: BTreeSet<Key>,
    calls: Vec<SessionLifetime>,
    scopes: Vec<AuthorityScope>,
    expires_at: i64,
}

fn calls(c: &Connection, session: &str, physical: &Value) -> Result<Vec<SessionLifetime>> {
    let private = physical["private"].as_array().ok_or_else(Error::storage)?;
    private
        .iter()
        .chain([&physical["remote"]])
        .map(|member| {
            let text = |field: &str| member[field].as_str().ok_or_else(Error::storage);
            let epoch = member["membership_epoch"]
                .as_u64()
                .ok_or_else(Error::storage)?;
            let (_, grant) = crate::runtime_membership::adapters::granted(
                c,
                session,
                text("participant_id")?,
                epoch,
            )?;
            match held_connection(c, session, text("connection_id")?)? {
                Some(live) => live.lifetime(grant),
                None => Ok(SessionLifetime::role(grant)),
            }
        })
        .collect()
}

/// The original call. Its rights are always read again from here.
struct Original {
    context: PrivateProviderContext,
    applied: Arc<PrivateProviderApplied>,
}

impl Original {
    fn check(&self, store: &Store, c: &Connection) -> Result<Checked> {
        let (memory, facts) =
            store.private_provider_memory(c, &self.context, &self.applied, Horizon::Installed)?;
        Ok(Checked {
            keys: self.keys(c, &memory, &facts)?,
            calls: calls(c, &memory.sid, &facts.physical)?,
            scopes: memory.scopes,
            expires_at: memory.expires_at,
        })
    }

    fn keys(
        &self,
        c: &Connection,
        memory: &crate::events::observations::memory::Facts,
        facts: &Facts,
    ) -> Result<BTreeSet<Key>> {
        let room = crate::membership::journal::room(c, &memory.cid)?.key;
        let record = self.context.consultation_record_id();
        let device = facts.endpoint["device_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        // What the provider was given, and who may still see it.
        let mut keys = BTreeSet::from([
            Key::given_content(&memory.cid),
            Key::room_content(Some(room)),
            Key::room_content(None),
            Key::new("conversation-view", &memory.cid, None),
            Key::new("conversation", &memory.cid, None),
            Key::new("private-consultation", record, None),
            Key::new("owner-operation", record, None),
            Key::new("endpoint", &self.context.endpoint, None),
            Key::new("device", device, None),
            Key::new("session", &memory.sid, None),
            Key::new("owner-session", &memory.sid, None),
            Key::new("session-audience", &memory.sid, None),
        ]);
        for actor in [&facts.actor, &facts.delegate] {
            keys.insert(Key::new("identity", &actor.identity_id, None));
            attach_credential_keys(c, &actor.credential_id, &mut keys)?;
        }
        for (_, participant, _) in &facts.audience {
            keys.insert(Key::new("participant", participant, None));
            keys.insert(Key::new(
                "session-participant",
                &memory.sid,
                Some(participant),
            ));
        }
        // The live calls themselves, after any device replacement.
        attach_physical_bindings(
            c,
            &memory.sid,
            &facts.physical,
            &Default::default(),
            None,
            &mut keys,
        )?;
        let private = facts.physical["private"]
            .as_array()
            .ok_or_else(Error::storage)?;
        for member in private.iter().chain([&facts.physical["remote"]]) {
            for (relation, field) in [
                ("sip-record", "record_id"),
                ("sip-connection", "connection_id"),
                ("sip-endpoint", "endpoint_id"),
                ("identity", "identity_id"),
            ] {
                if let Some(id) = member[field].as_str() {
                    keys.insert(Key::new(relation, id, None));
                }
            }
            for field in [
                "credential_id",
                "route_credential_id",
                "endpoint_credential_id",
            ] {
                if let Some(id) = member[field].as_str() {
                    attach_credential_keys(c, id, &mut keys)?;
                }
            }
        }
        Ok(keys)
    }
}

impl Store {
    /// Check the original private call once and keep the answer installed.
    /// Audio that is already flowing does not wait for this.
    pub fn install_private_provider_media_route(
        &self,
        context: &PrivateProviderContext,
        applied: &Arc<PrivateProviderApplied>,
        wait: &crate::AuthorityWait,
    ) -> Result<PrivateProviderMediaRoute> {
        let original = Original {
            context: context.clone(),
            applied: applied.clone(),
        };
        let scopes = {
            let c = self.connection()?;
            original.check(self, &c)?.scopes
        };
        let held = self.acquire_authority(&scopes, wait)?;
        let owner = self.require_runtime_owner()?;
        // Hold SQL until the route is in the index, so that no commit can fall
        // between the check and its first notice.
        let c = self.connection()?;
        let checked = original.check(self, &c)?;
        if !self.authority_covers(&held, &checked.scopes) {
            return Err(Error::new(
                "authority-busy",
                "Private audio rights changed during installation",
            ));
        }
        let remaining = (chrono::DateTime::from_timestamp(checked.expires_at, 0)
            .ok_or_else(Error::forbidden)?
            - chrono::Utc::now())
        .to_std()
        .map_err(|_| Error::forbidden())?;
        let until = Instant::now()
            .checked_add(remaining)
            .ok_or_else(Error::forbidden)?;
        let registry = self.media_authorization_registry();
        let epoch = registry.established_epoch(until, owner.media_retirement_flag())?;
        let expires_at = checked.expires_at;
        let known = Mutex::new(checked.keys.clone());
        let calls: Calls = Arc::new(ArcSwap::from_pointee(checked.calls));
        let settled = calls.clone();
        let listed = Arc::new(OnceLock::<Weak<Route>>::new());
        let own = listed.clone();
        let route = Route::new(epoch, move |store, c, _| {
            let next = original.check(store, c)?;
            if next.expires_at < expires_at {
                return Err(Error::forbidden());
            }
            // A replaced device or a rotated credential brings new keys. The
            // writer still holds SQL here, so none of their changes is missed.
            let mut known = known.lock().map_err(|_| Error::storage())?;
            let added = next.keys.difference(&known).cloned().collect::<Vec<_>>();
            if !added.is_empty() {
                let route = own.get().and_then(Weak::upgrade);
                let route = route.ok_or_else(Error::forbidden)?;
                let registry = store.media_authorization_registry();
                registry.established.extend(added.iter().cloned(), &route)?;
                known.extend(added);
            }
            settled.store(Arc::new(next.calls));
            Ok(())
        });
        listed
            .set(Arc::downgrade(&route))
            .map_err(|_| Error::storage())?;
        registry.established.insert(checked.keys, &route)?;
        Ok(PrivateProviderMediaRoute {
            route,
            calls,
            expires_at,
        })
    }
}
