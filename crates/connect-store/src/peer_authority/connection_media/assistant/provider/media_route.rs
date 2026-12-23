//! The rights of one public assistant instance, kept installed for its audio.
use super::*;
use crate::media_authorization::established::Key;
use crate::media_authorization::installed_audio::{self, Checked, InstalledAudio};
use crate::runtime_membership::Generation;
use std::collections::BTreeSet;

/// The assistant's own call, and exactly the people it was admitted with.
struct Call {
    audience: Generation,
    view: Arc<PeerConnectionProjection>,
}

impl installed_audio::Live for Call {
    fn current(&self) -> bool {
        self.view.session_lifetime.current() && self.audience.current()
    }
    fn ended(&self) -> bool {
        self.view.session_lifetime.terminal() || !self.audience.current()
    }
}

/// Dropping the last owner ends the route, also for audio still queued.
pub struct AssistantProviderMediaRoute(InstalledAudio<Call>);
redacted!(AssistantProviderMediaRoute);

impl AssistantProviderMediaRoute {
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
    pub fn target(&self) -> Arc<PeerConnectionProjection> {
        self.0.live().view.clone()
    }
}

/// The original instance. Its rights are always read again from here.
struct Original {
    context: AssistantProviderContext,
    applied: Arc<AssistantProviderApplied>,
}

impl installed_audio::Original for Original {
    type Live = Call;
    fn check(&self, store: &Store, c: &Connection) -> Result<Checked<Call>> {
        let context = &self.context;
        // Taken first, so that nobody can join unseen after the check.
        let session = context.origin.session_id();
        let audience = crate::runtime_membership::adapters::audience(c, session)?;
        // Only the journal announces changes to the instance itself.
        if journal::get(c, &context.delivery)?.is_none() {
            return Err(Error::forbidden());
        }
        let facts = resolve_installed(
            store,
            c,
            &context.origin,
            &context.credential,
            &context.endpoint,
        )?;
        let update = self.applied.exporting(c)?;
        let expires_at =
            store.assistant_memory(c, context, &self.applied, &facts, update.as_deref())?;
        Ok(Checked {
            keys: self.keys(c, &facts)?,
            live: Call {
                audience,
                view: Arc::new(facts.view),
            },
            scopes: facts.scopes,
            expires_at,
        })
    }
}

impl Original {
    fn keys(&self, c: &Connection, facts: &Facts) -> Result<BTreeSet<Key>> {
        let origin = &self.context.origin;
        let conversation = origin.conversation_id();
        let room = crate::membership::journal::room(c, conversation)?.key;
        let device = facts.endpoint["device_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        // What the provider was given, and who may still see it.
        let mut keys = BTreeSet::from([
            Key::assistant_context(&self.context.delivery),
            Key::given_content(conversation),
            Key::room_content(Some(room)),
            Key::room_content(None),
            Key::new("conversation-view", conversation, None),
            Key::new("endpoint", &self.context.endpoint, None),
            Key::new("device", device, None),
        ]);
        for actor in [&facts.actor, &facts.delegate] {
            keys.insert(Key::new("identity", &actor.identity_id, None));
            established::attach_credential_keys(c, &actor.credential_id, &mut keys)?;
        }
        for (_, participant, _) in &facts.audience {
            keys.insert(Key::new("participant", participant, None));
        }
        // The assistant's own call.
        established::attach_origin_keys(c, origin, &facts.view, &mut keys)?;
        Ok(keys)
    }
}

impl Store {
    /// Check the original instance once and keep the answer installed.
    pub fn install_native_assistant_media_route(
        &self,
        context: &AssistantProviderContext,
        applied: &Arc<AssistantProviderApplied>,
        wait: &crate::AuthorityWait,
    ) -> Result<AssistantProviderMediaRoute> {
        let original = Original {
            context: context.clone(),
            applied: applied.clone(),
        };
        self.install_audio(original, wait)
            .map(AssistantProviderMediaRoute)
    }
}
