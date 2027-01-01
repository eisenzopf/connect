//! Two connections of one Session still may not hear each other while a
//! private consultation holds either of them. The Session owner keeps both
//! the connections and the consultation, so it answers without SQL.
use super::*;
use crate::media_authorization::established::Key;
use std::collections::BTreeSet;

impl NativeMediaOrigin {
    /// Planning only. An unrelated sibling (even one of the same Participant)
    /// cannot borrow the registration or the controller's execution grant.
    pub(crate) fn session_consultation_candidate(
        &self,
        store: &Store,
        parent: &crate::NativeConsultationOrigin,
    ) -> Result<Option<bool>> {
        use crate::connection_control::private_consultation::session::current_parent;
        use crate::transitions::private_execution::links::media;

        let Some(active) = self.session_active() else {
            return Ok(None);
        };
        let owner = current_owner(store, self)?;
        if !parent.owner.ptr_eq(&self.owner) || parent.runtime != store.runtime_epoch() {
            return Err(Error::forbidden());
        }
        if active.view.private_consultation.as_deref() != Some(parent.record_id()) {
            return Ok(Some(false));
        }
        let (issued, _, _, pin) = current_parent(
            store,
            parent.record_id(),
            &parent.digest,
            &parent.credential,
            &self.intent,
        )?;
        if issued.progress.operation != parent.request().operation_id
            || issued.admission.connection != parent.request().connection_id
            || !issued
                .admission
                .members
                .get(self.participant_id())
                .is_some_and(|(id, epoch)| {
                    id == &active.actor.identity_id && *epoch == self.membership_epoch()
                })
        {
            return Err(Error::forbidden());
        }
        let (record, registration) =
            media::session_invitation(&owner, store.runtime_epoch(), self.connection_id())?
                .ok_or_else(Error::forbidden)?;
        let leg = &registration.candidate;
        if record != parent.record_id()
            || registration.digest != parent.digest
            || leg.credential != parent.credential
            || Some(&leg.primary) != parent.request().connection_id.as_ref()
            || leg.participant != self.participant_id()
            || leg.epoch != self.membership_epoch()
            || leg.endpoint != self.endpoint_id
            || leg.revision != active.endpoint.revision
            || leg.device != self.binding.device.id
            || leg.sip_policy.is_some()
            || !owner
                .session_offers
                .lookup(self.session_id(), self.connection_id())?
                .is_some_and(|now| Arc::ptr_eq(&self.metadata, &now.metadata))
            || !active.data_ready()
            || !pin.current_in(store)
        {
            return Err(Error::forbidden());
        }
        Ok(Some(true))
    }
}

fn slot(origin: &NativeMediaOrigin) -> std::borrow::Cow<'_, [String]> {
    match origin.session_active() {
        Some(active) => active.slot.as_ref().into(),
        None => vec![origin.connection_id().to_owned()].into(),
    }
}

impl NativeMediaOrigin {
    /// This connection first, then each one the same person replaced with it.
    pub(in crate::peer_authority) fn device_line(&self) -> std::borrow::Cow<'_, [String]> {
        slot(self)
    }
}

/// Every reader of an ordered pair asks this, whichever way it was admitted.
pub(in crate::peer_authority::connection_media) fn require_private_scope(
    owner: &InstallationOwnership,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
) -> Result<()> {
    crate::authority_facts::used_process_state();
    let (to, from) = (slot(target), slot(source));
    let cut = if let (Some(to_active), Some(from_active)) =
        (target.session_active(), source.session_active())
    {
        let cut = crate::runtime_membership::topology::attempts::occupancy::session_pair(
            owner,
            target.session_id(),
            &to,
            &from,
            |receiving, selected| {
                let (origin, lineage) = if receiving {
                    (target, &to)
                } else {
                    (source, &from)
                };
                let Some(id) = selected["connection_id"].as_str() else {
                    return false;
                };
                if selected["participant_id"] != origin.participant_id()
                    || selected["membership_epoch"] != origin.membership_epoch()
                {
                    return false;
                }
                if id != origin.connection_id() {
                    // Only a confirmed physical successor can inherit a slot.
                    return lineage.iter().any(|previous| previous == id)
                        && selected["generation"]
                            .as_u64()
                            .is_some_and(|g| g < origin.generation());
                }
                selected["runtime_connection_id"] == origin.runtime_connection_id()
                    && selected["generation"] == origin.generation()
                    && selected["endpoint_id"] == origin.endpoint_id
                    && selected["device_id"] == origin.binding.device.id
                    && selected["key_id"] == origin.binding.key_id
                    && (origin.credential_epoch > 0
                        || origin
                            .binding
                            .credentials
                            .last()
                            .is_some_and(|id| selected["credential_id"] == *id))
            },
        )?;
        if cut.is_none()
            && (to_active.view.handoff_preparation || from_active.view.handoff_preparation)
        {
            return Err(Error::forbidden());
        }
        cut.and_then(|pair| pair.consultation)
    } else {
        None
    };
    for (origin, private, other) in [(target, &to, &from), (source, &from, &to)] {
        let marker = origin
            .session_active()
            .and_then(|a| a.view.private_consultation.as_deref())
            .map(|record| (record, origin));
        let partner = crate::transitions::private_execution::floor::partner(
            owner,
            private,
            marker,
            cut.as_deref(),
        )?;
        if partner.is_some_and(|id| !other.contains(&id)) {
            return Err(Error::forbidden());
        }
    }
    Ok(())
}

/// A handoff knows only the people of its own time. When the agent who got the
/// call asks somebody new in private, that open talk alone decides about their
/// signals to each other, just as if no handoff had come before it. Before its
/// switch the call goes on in public, and the two exchange no signals: a signal
/// that Core then refuses would be told to its sender as a failed one.
pub(in crate::peer_authority::connection_media) fn require_signal_scope(
    c: &Connection,
    owner: &InstallationOwnership,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
) -> Result<()> {
    use crate::transitions::private_execution::floor;
    for origin in [target, source] {
        if floor::awaits_the_switch(owner, origin.connection_id())? {
            return Err(Error::forbidden());
        }
    }
    let floors = (
        floor::open(c, target.connection_id())?,
        floor::open(c, source.connection_id())?,
    );
    let (Some(to), Some(from)) = floors else {
        return require_private_scope(owner, target, source);
    };
    let (asked, asker) = if to.candidate {
        (target, source)
    } else {
        (source, target)
    };
    if to.record != from.record
        || to.candidate == from.candidate
        || !slot(source).contains(&to.partner)
        || !slot(target).contains(&from.partner)
    {
        return require_private_scope(owner, target, source);
    }
    let marker = asked
        .session_active()
        .and_then(|a| a.view.private_consultation.as_deref())
        .map(|record| (record, asked));
    match floor::partner(owner, &slot(asked), marker, None)? {
        Some(partner) if slot(asker).contains(&partner) => Ok(()),
        _ => Err(Error::forbidden()),
    }
}

/// The commit that opens a consultation ends the installed routes it denies.
pub(in crate::peer_authority::connection_media) fn attach_private_keys(
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    keys: &mut BTreeSet<Key>,
) {
    for origin in [target, source] {
        attach_private_key(origin, keys);
    }
}

/// A later handoff ends the routes that this one installed for anyone it
/// leaves out of its own audience. The audio engine alone cannot: it brings
/// back their old programme when a later private consultation returns.
pub(in crate::peer_authority::connection_media) fn attach_audience_keys(
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
    keys: &mut BTreeSet<Key>,
) {
    for origin in [target, source] {
        let names = slot(origin);
        keys.extend(
            names
                .iter()
                .map(|id| Key::new("handoff-audience", id, None)),
        );
    }
}

/// The same for a pair whose other end is a phone. A phone cannot open a
/// consultation, so only the signed end of the pair can close it this way.
pub(in crate::peer_authority::connection_media) fn attach_private_key(
    origin: &NativeMediaOrigin,
    keys: &mut BTreeSet<Key>,
) {
    let names = slot(origin);
    keys.extend(names.iter().map(|id| Key::new("private-context", id, None)));
}
