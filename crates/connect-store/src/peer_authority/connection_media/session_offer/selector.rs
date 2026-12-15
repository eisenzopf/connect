//! The committed selector names an explicit operation. It carries no
//! permission and never crosses physical incarnations or membership epochs.
use super::*;
use crate::runtime_membership::{ConnectionScope, Generation};
use connect_protocol::native_streams::ReconciliationHint;

pub(in crate::peer_authority::connection_media) struct Selector {
    source: Weak<Active>,
    pub(super) membership: Generation,
    record: Arc<str>,
    hint: Option<Arc<ReconciliationHint>>,
}

impl Selector {
    pub(super) fn matches(&self, active: &Arc<Active>, record: Option<&Arc<str>>) -> bool {
        self.hint.is_none()
            && self.source.ptr_eq(&Arc::downgrade(active))
            && self.membership.current()
            && record.is_some_and(|current| Arc::ptr_eq(current, &self.record))
    }

    // A delivery interval can never be reused to issue another reoffer.
    pub(in crate::peer_authority::connection_media) fn delivery(
        &mut self,
        record: &str,
    ) -> Result<ReconciliationHint> {
        let source = self.source.upgrade().ok_or_else(Error::forbidden)?;
        let control = source.control.lock().map_err(|_| Error::storage())?;
        let hint = control
            .hint
            .as_ref()
            .filter(|hint| {
                hint.record_id == record && hint.subscription_record_id == self.record.as_ref()
            })
            .ok_or_else(Error::forbidden)?;
        self.hint = Some(hint.clone());
        Ok(hint.as_ref().clone())
    }

    pub(in crate::peer_authority::connection_media) fn current(&self, revision: u64) -> bool {
        self.membership.current()
            && self.source.upgrade().is_some_and(|origin| {
                origin.current()
                    && origin.phase.load(Ordering::Acquire) == READY
                    && origin.control.lock().is_ok_and(|control| {
                        origin.revision().ok() == Some(revision)
                            && self.hint.as_ref().is_none_or(|hint| {
                                control
                                    .hint
                                    .as_ref()
                                    .is_some_and(|current| Arc::ptr_eq(hint, current))
                            })
                            && control
                                .selector
                                .as_ref()
                                .is_some_and(|record| Arc::ptr_eq(record, &self.record))
                    })
            })
    }
}

impl Store {
    pub(in crate::peer_authority::connection_media) fn session_selector_read(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<NativeReconciliationRead> {
        let owner = current_owner(self, origin)?;
        let active = origin.session_active().ok_or_else(Error::forbidden)?;
        let (record, revision) = {
            let control = active.control.lock().map_err(|_| Error::storage())?;
            (
                control.selector.clone().ok_or_else(Error::forbidden)?,
                active.revision()?,
            )
        };
        if revision >= 9_007_199_254_740_991 || active.phase.load(Ordering::Acquire) != READY {
            return Err(Error::forbidden());
        }
        let mut scopes = active.scopes.to_vec();
        scopes.push(AuthorityScope::identity(
            &active.actor.identity_id,
            AuthorityMode::Read,
        )?);
        scopes.push(AuthorityScope::connection(
            origin.connection_id(),
            AuthorityMode::Read,
        )?);
        scopes.push(AuthorityScope::record(&active.record, AuthorityMode::Read)?);
        let guard = self.try_acquire_authority(&AuthorityScope::merged(&scopes)?)?;
        let media = self.session_media_read(origin, None, Some(&guard))?;
        let (metadata, signing_key) = origin.current_selector_signer(self)?;
        metadata.actor.require("connection.offer")?;
        metadata.actor.require("stream.subscribe")?;
        let audience = active.control_audience()?;
        if !audience.matches_principal(&metadata)
            || metadata.actor.credential_id != active.actor.credential_id
            || signing_key.public_key != origin.public_key
            || !owner
                .session_offers
                .lookup(origin.session_id(), origin.connection_id())?
                .is_some_and(|enrolled| std::ptr::eq(origin, enrolled.as_ref()))
        {
            return Err(Error::forbidden());
        }
        let membership = owner.memberships.connection(
            &metadata.actor,
            ConnectionScope {
                tenant: &metadata.tenant_id,
                conversation: origin.conversation_id(),
                session: origin.session_id(),
                participant: origin.participant_id(),
                epoch: origin.membership_epoch(),
                subjects: audience.recipients,
                epochs: Some(audience.epochs),
            },
        )?;
        let media = self.seal_session_selection(origin, None, media)?;
        let read = NativeReconciliationRead {
            owner,
            expires_at: media
                .expires_at
                .min(metadata.actor.expires_at)
                .min(signing_key.expires_at),
            media,
            parent: active.record.clone(),
            subscription: record.to_string(),
            selector: Some(Selector {
                source: Arc::downgrade(active),
                membership,
                record,
                hint: None,
            }),
            credential: metadata.actor.credential_id.clone(),
            key: origin.binding.key_id.clone(),
            device: origin.binding.device.id.clone(),
            revision,
            metadata,
            signing_key,
            peer_device: origin.binding.device.clone(),
        };
        read.require(self)?;
        Ok(read)
    }
}
