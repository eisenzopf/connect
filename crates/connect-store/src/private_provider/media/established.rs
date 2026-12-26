//! The rights of one private provider call, kept installed for its audio.
use super::*;
use crate::media_authorization::established::Key;
use crate::media_authorization::installed_audio::{self, Checked, InstalledAudio};
use crate::peer_authority::{
    attach_credential_keys, attach_physical_bindings, held_connection, SessionLifetime,
};
use std::collections::BTreeSet;

/// The live calls of the two private people and the person outside.
struct Calls(Vec<SessionLifetime>);

impl installed_audio::Live for Calls {
    fn current(&self) -> bool {
        self.0.iter().all(SessionLifetime::current)
    }
    fn ended(&self) -> bool {
        self.0.iter().any(SessionLifetime::terminal)
    }
}

/// Dropping the last owner ends the route, also for audio still queued.
pub struct PrivateProviderMediaRoute(InstalledAudio<Calls>);

impl std::fmt::Debug for PrivateProviderMediaRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateProviderMediaRoute(redacted)")
    }
}
impl PrivateProviderMediaRoute {
    /// Audio may pass now. False while a relevant change is being saved.
    pub fn current(&self) -> bool {
        self.0.current()
    }
    /// This route never comes back. New audio needs a new installation.
    pub fn ended(&self) -> bool {
        self.0.ended()
    }
    pub fn expires_at(&self) -> i64 {
        self.0.expires_at()
    }
}

fn calls(c: &Connection, session: &str, physical: &Value) -> Result<Calls> {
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
        .collect::<Result<_>>()
        .map(Calls)
}

/// The original call. Its rights are always read again from here.
struct Original {
    context: PrivateProviderContext,
    applied: Arc<PrivateProviderApplied>,
}

impl installed_audio::Original for Original {
    type Live = Calls;
    fn check(&self, store: &Store, c: &Connection) -> Result<Checked<Calls>> {
        let (memory, facts) =
            store.private_provider_memory(c, &self.context, &self.applied, Horizon::Installed)?;
        Ok(Checked {
            keys: self.keys(c, &memory, &facts)?,
            live: calls(c, &memory.sid, &facts.physical)?,
            scopes: memory.scopes,
            expires_at: memory.expires_at,
        })
    }
}

impl Original {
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
            true,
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
        self.install_audio(original, wait)
            .map(PrivateProviderMediaRoute)
    }
}
