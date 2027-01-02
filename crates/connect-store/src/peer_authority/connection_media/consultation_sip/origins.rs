//! Purpose-bound media authority for an unchanged SIP audience outsider.
use super::*;
use crate::{
    InstalledAudienceRead, InstalledTelephoneOrigin, TelephoneMediaOrigin, TelephoneMediaRead,
};
#[derive(Clone)]
pub enum SipAudienceOrigin {
    Initial(Arc<InitialTelephoneMediaOrigin>),
    Established(Arc<TelephoneMediaOrigin>),
    /// A move by the running Session. The live line is its only custody.
    Installed(Arc<InstalledTelephoneOrigin>),
}
pub enum SipAudienceRead {
    Initial(Arc<InitialTelephoneMediaRead>),
    Established(Arc<TelephoneMediaRead>),
    Installed(Arc<InstalledAudienceRead>),
}
impl SipAudienceRead {
    pub fn session(&self) -> &connect_protocol::session_control::SessionView {
        match self {
            Self::Initial(r) => r.session(),
            Self::Established(r) => r.session(),
            Self::Installed(r) => r.session(),
        }
    }

    pub fn may_receive(&self) -> bool {
        self.current()
            && match self {
                Self::Initial(r) => r.may_receive(),
                Self::Established(r) => r.route_actor().permits("stream.subscribe"),
                Self::Installed(r) => r.route_actor().permits("stream.subscribe"),
            }
    }
    pub fn current(&self) -> bool {
        match self {
            Self::Initial(r) => r.current(),
            Self::Established(r) => r.current(),
            Self::Installed(r) => r.current(),
        }
    }
    pub fn member(&self) -> &connect_protocol::membership::MemberView {
        match self {
            Self::Initial(r) => r.member(),
            Self::Established(r) => r.member(),
            Self::Installed(r) => r.member(),
        }
    }
    pub(in crate::peer_authority::connection_media) fn permits_recipient(&self, id: &str) -> bool {
        match self {
            Self::Initial(r) => {
                r.endpoint_actor().permits_recipient(id) && r.route_actor().permits_recipient(id)
            }
            Self::Established(r) => r.route_actor().permits_recipient(id),
            Self::Installed(r) => r.route_actor().permits_recipient(id),
        }
    }
}
impl SipAudienceOrigin {
    pub fn participant_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().target.participant_id,
            Self::Established(o) => &o.snapshot().participant_id,
            Self::Installed(o) => &o.facts().participant_id,
        }
    }
    pub fn membership_epoch(&self) -> u64 {
        match self {
            Self::Initial(o) => o.source().target.membership_epoch,
            Self::Established(o) => o.snapshot().membership_epoch,
            Self::Installed(o) => o.facts().membership_epoch,
        }
    }
    pub fn connection_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.connection_id(),
            Self::Established(o) => &o.snapshot().connection_id,
            Self::Installed(o) => &o.facts().connection_id,
        }
    }
    pub fn runtime_connection_id(&self) -> &str {
        match self {
            Self::Initial(o) => o.runtime_connection_id(),
            Self::Established(o) => &o.snapshot().runtime_connection_id,
            Self::Installed(o) => &o.facts().runtime_connection_id,
        }
    }
    pub fn session_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().session_id,
            Self::Established(o) => &o.snapshot().session_id,
            Self::Installed(o) => &o.facts().session_id,
        }
    }
    pub(in crate::peer_authority::connection_media) fn conversation_id(&self) -> &str {
        match self {
            Self::Initial(o) => &o.source().conversation_id,
            Self::Established(o) => &o.snapshot().conversation_id,
            Self::Installed(o) => &o.facts().conversation_id,
        }
    }
    pub(super) fn generation(&self) -> u64 {
        match self {
            Self::Initial(_) => 1,
            Self::Established(o) => o.snapshot().generation,
            Self::Installed(o) => o.facts().generation,
        }
    }
    pub(in crate::peer_authority::connection_media) fn facts(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<(Vec<AuthorityScope>, serde_json::Value, i64)> {
        match self {
            Self::Initial(o) => store.initial_telephone_audience_facts(c, o),
            Self::Established(o) => store.telephone_audience_facts(c, o),
            Self::Installed(o) => o.audience_facts(
                store,
                c,
                crate::connection_control::private_consultation::Purpose::Media,
            ),
        }
    }
    pub(in crate::peer_authority::connection_media) fn facts_for(
        &self,
        store: &Store,
        c: &Connection,
        purpose: crate::connection_control::private_consultation::Purpose,
    ) -> Result<(Vec<AuthorityScope>, serde_json::Value, i64)> {
        if purpose.media() {
            return self.facts(store, c);
        }
        match self {
            Self::Initial(o) => store.initial_telephone_audience_facts_for(c, o, purpose),
            Self::Established(o) => store.telephone_audience_facts_for(c, o, purpose),
            Self::Installed(o) => o.audience_facts(store, c, purpose),
        }
    }
    /// Existing private programmes carry their own current context, independent
    /// of the caller preparing another consultation or return.
    pub(in crate::peer_authority::connection_media) fn current_facts(
        &self,
        store: &Store,
        c: &Connection,
    ) -> Result<(Vec<AuthorityScope>, serde_json::Value, i64)> {
        match self {
            Self::Initial(o) if o.source().is_private_candidate() => {
                store.initial_telephone_private_current_facts(c, o)
            }
            _ => self.facts(store, c),
        }
    }
    /// A return may close only its exact private candidate without that
    /// candidate's media rights. Other SIP programmes keep their media checks.
    pub(in crate::peer_authority::connection_media) fn return_facts(
        &self,
        store: &Store,
        c: &Connection,
        candidate: &str,
    ) -> Result<(Vec<AuthorityScope>, serde_json::Value, i64)> {
        if self.connection_id() != candidate {
            return self.current_facts(store, c);
        }
        match self {
            Self::Initial(o) if o.source().is_private_candidate() => self.facts_for(
                store,
                c,
                crate::connection_control::private_consultation::Purpose::Presence,
            ),
            _ => Err(Error::forbidden()),
        }
    }
    pub(in crate::peer_authority::connection_media) fn read(
        &self,
        store: &Store,
        c: &Connection,
        held: Arc<AuthorityGuardSet>,
        until: i64,
    ) -> Result<SipAudienceRead> {
        match self {
            Self::Initial(o) if o.source().is_private_candidate() => store
                .private_initial_telephone_media_in(c, o.clone(), held, until)
                .map(|r| SipAudienceRead::Initial(Arc::new(r))),
            Self::Initial(o) => store
                .initial_telephone_media_in(c, o.clone(), held, until)
                .map(|r| SipAudienceRead::Initial(Arc::new(r))),
            Self::Established(o) => store
                .telephone_media_established_in(c, o.clone(), held, until)
                .map(|r| SipAudienceRead::Established(Arc::new(r))),
            Self::Installed(o) => o
                .audience_read_in(store, c, held, until)
                .map(|r| SipAudienceRead::Installed(Arc::new(r))),
        }
    }
}
