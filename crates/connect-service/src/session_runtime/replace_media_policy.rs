//! The replacement target's rvoip media-policy glue over owner memory
//! (obligations A3, A5, A7 of the old `canonical_replacement/media.rs`).
//!
//! C2 (`connect_media::replace::media_path`) decides admission from the
//! owner's [`ReplaceLive`](connect_media::replace::ReplaceLive); what it
//! cannot see are rvoip values. These three checks are the rvoip side:
//!
//! - **A3** ([`narrow`]): every owner a control, receive or preparation path
//!   hands rvoip is narrowed by the replacement activation
//!   (`current_replacement`, or `prepare_replacement` for a prepared
//!   observation), as at media.rs:407, :516, :528 and :672. A missing
//!   activation refuses `NotReady`; the bare owner is returned only where
//!   the old held control did (activation not yet confirmed).
//! - **A5** ([`source_matches`]): the rvoip source of a private receive, or
//!   of a held packet read, must be exactly the publisher the owner's scene
//!   names (media.rs:927, :941): same conversation, session, connection,
//!   participant, membership epoch and generation, a selected stream with
//!   that logical ID whose medium the endpoint and Session allow, and the
//!   publisher's activation generation.
//! - **A7** ([`route_entries`]): the registry is asked only for the at most
//!   three route owners (`media_path::route_ids`) and only entries in the
//!   source session that are those owners reach `publisher` or `enroll`.
// Called by the replace media path's rvoip MediaPolicy once it is assembled.
#![cfg_attr(not(test), allow(dead_code))]
use connect_media::replace::live::ConnectionProjection;
use connect_media::replace::media_path::{route_ids, Pending, RouteEntry, Source};
use rvoip_core::participant_transitions::PreparedParticipantReplacement;
use rvoip_core::staged_streams::{
    ControlResult, MediaActivation, MediaOwner, MediaSource, PreparedMediaObservation,
    StreamControlError,
};
use rvoip_core::stream_lifecycle::{Medium, NegotiatedStream};
use std::sync::Arc;

/// The rvoip replacement activation as A3 uses it. Implemented for every
/// rvoip `MediaActivation` through [`Rvoip`]; generic so the rule is
/// checked without a live activation.
pub(crate) trait Narrowing {
    type Owner;
    type Pending;
    type Prepared;
    fn confirmed(&self) -> bool;
    fn current_replacement(
        &self,
        owner: Self::Owner,
        source: &Self::Owner,
        pending: &Self::Pending,
    ) -> ControlResult<Self::Owner>;
    fn prepare_replacement(
        &self,
        prepared: &Self::Prepared,
        owner: Self::Owner,
        source: &Self::Owner,
        pending: &Self::Pending,
    ) -> ControlResult<Self::Owner>;
}

/// A3 over a real rvoip activation.
pub(crate) struct Rvoip<'a, A: MediaActivation + ?Sized>(pub(crate) &'a A);

impl<A: MediaActivation + ?Sized> Narrowing for Rvoip<'_, A> {
    type Owner = MediaOwner;
    type Pending = PreparedParticipantReplacement;
    type Prepared = Arc<PreparedMediaObservation>;
    fn confirmed(&self) -> bool {
        self.0.confirmed_generation().is_some()
    }
    fn current_replacement(
        &self,
        owner: MediaOwner,
        source: &MediaOwner,
        pending: &PreparedParticipantReplacement,
    ) -> ControlResult<MediaOwner> {
        self.0.current_replacement(owner, source, pending)
    }
    fn prepare_replacement(
        &self,
        prepared: &Arc<PreparedMediaObservation>,
        owner: MediaOwner,
        source: &MediaOwner,
        pending: &PreparedParticipantReplacement,
    ) -> ControlResult<MediaOwner> {
        self.0.prepare_replacement(prepared, owner, source, pending)
    }
}

/// Which path is asking for an owner.
pub(crate) enum Path<'a, P> {
    /// A held control lease's `control_owner` (media.rs:516).
    HeldControl,
    /// A fresh `current` lease (media.rs:407, :566).
    Control,
    /// A private receive (media.rs:672); the result may route the source.
    Receive,
    /// A held lease's `control_prepared` (media.rs:528).
    Prepared(&'a P),
}

/// A3: the owner a path hands rvoip, narrowed by the replacement activation.
pub(crate) fn narrow<N: Narrowing>(
    activation: Option<&N>,
    path: Path<'_, N::Prepared>,
    owner: N::Owner,
    source: &N::Owner,
    pending: &N::Pending,
) -> ControlResult<N::Owner> {
    match path {
        Path::HeldControl => match activation.filter(|a| a.confirmed()) {
            Some(a) => a.current_replacement(owner, source, pending),
            None => Ok(owner),
        },
        Path::Control | Path::Receive => activation
            .ok_or(StreamControlError::NotReady)?
            .current_replacement(owner, source, pending),
        Path::Prepared(prepared) => activation
            .ok_or(StreamControlError::NotReady)?
            .prepare_replacement(prepared, owner, source, pending),
    }
}

/// A3 for the receive path: narrowed, then allowed to route this source.
pub(crate) fn receive_owner<A: MediaActivation + ?Sized>(
    activation: Option<&A>,
    owner: MediaOwner,
    source: &MediaOwner,
    pending: &PreparedParticipantReplacement,
) -> ControlResult<MediaOwner> {
    let mut owner = narrow(
        activation.map(Rvoip).as_ref(),
        Path::Receive,
        owner,
        source,
        pending,
    )?;
    owner.may_route_source = true;
    Ok(owner)
}

fn kind(medium: Medium) -> &'static str {
    match medium {
        Medium::Audio => "audio",
        Medium::Video => "video",
        Medium::Screen => "screen",
        Medium::Data => "data",
    }
}

/// A5: the rvoip `source` is exactly the publisher the owner's scene names.
/// `selected` is the publisher's negotiated streams (registry entry) and
/// `activation_generation` its activation's current connection generation.
pub(crate) fn source_matches(
    source: &MediaSource,
    publisher: &RouteEntry,
    selected: &[NegotiatedStream],
    view: &ConnectionProjection,
    activation_generation: u64,
) -> ControlResult<()> {
    if !matches!(view.connection.state.as_str(), "ready" | "active") {
        return Err(StreamControlError::NotReady);
    }
    if activation_generation != source.connection_generation {
        return Err(StreamControlError::Authority);
    }
    let allowed = |s: &NegotiatedStream| {
        view.endpoint_capabilities
            .iter()
            .any(|c| c == kind(s.requested.medium))
            && crate::canonical_media::session_capabilities_allow(
                &view.session.session,
                &view.accepted_capabilities,
                s.requested.medium,
                &s.format,
            )
    };
    if source.conversation.as_str() != view.connection.conversation_id
        || source.session.as_str() != publisher.session
        || source.session.as_str() != view.connection.session_id
        || source.connection.as_str() != publisher.connection
        || source.connection.as_str() != view.runtime_connection_id
        || source.participant.as_str() != view.connection.participant_id
        || source.membership_epoch != view.connection.membership_epoch
        || source.connection_generation != view.connection.generation
        || !selected
            .iter()
            .any(|s| s.requested.logical_id == source.logical_id && allowed(s))
    {
        return Err(StreamControlError::Authority);
    }
    Ok(())
}

/// A7: asks `lookup` (the private route registry) only for the route's at
/// most three owners, and keeps only entries that are those owners in the
/// source session. `describe` reads an entry's connection, session and
/// selection.
pub(crate) fn route_entries<E>(
    pending: &Pending,
    source: &Source,
    mut lookup: impl FnMut(&str) -> Option<E>,
    describe: impl Fn(&E) -> RouteEntry,
) -> Vec<(RouteEntry, E)> {
    let ids = route_ids(pending, source);
    ids.iter()
        .filter_map(|id| lookup(id))
        .map(|entry| (describe(&entry), entry))
        .filter(|(route, _)| route.session == source.session && ids.contains(&route.connection))
        .collect()
}

#[cfg(test)]
#[path = "replace_media_policy_tests.rs"]
mod tests;
