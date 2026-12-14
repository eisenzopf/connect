//! connect-service's side of the replace media interface
//! (`connect-media`, module `replace`); `ParticipantControl` over rvoip is
//! `super::replace_participant_control`. Nothing else of the media path lives in
//! connect-service once C1–C4 land.
//!
//! Events: the adapter turns rvoip callbacks (track readiness, role
//! change, cut result, target loss) into `connect_media::replace::OwnerEvent`s
//! and delivers them through `OwnerEvents`; it never polls the Store or
//! rvoip on a timer.
//!
//! The media path's live values come from the Session owner
//! ([`super::replace::ReplaceCarriers::snapshot`]), never from the Store's
//! native or telephone replacement reads: the conversions that once filled
//! `ReplaceLive` from those rows are gone, so no Store row can reach it.

// `ParticipantControl` over rvoip: `super::replace_participant_control`.

/// C2's `owner()` membership input, from the Session owner's membership in
/// the snapshot (`ReplaceLive::membership`, filled by the carriers from the
/// owner's permit and attachment) and the identity the registry projected.
/// Never built from a request or a command payload.
pub(crate) fn owner_member(
    live: &connect_media::replace::ReplaceLive,
    identity: &str,
) -> Option<connect_media::replace::media_path::CurrentMember> {
    let m = live.membership.as_ref()?;
    Some(connect_media::replace::media_path::CurrentMember {
        participant_id: m.participant_id.clone(),
        identity_id: identity.to_owned(),
        membership_epoch: m.membership_epoch,
        active: m.current,
        present: m.present,
    })
}

/// C3's `begin_allocation` membership input (`TargetOffer::member`), from
/// the same owner-held membership. `kind` is the signing identity's kind as
/// its credential binding states it.
pub(crate) fn target_member(
    live: &connect_media::replace::ReplaceLive,
    identity: &str,
    conversation: &str,
    kind: connect_protocol::provisioning::IdentityKind,
) -> Option<connect_protocol::membership::MemberView> {
    member_view(live.membership.as_ref()?, identity, conversation, kind)
}

/// The same input from the owner's membership itself.
pub(crate) fn member_view(
    m: &connect_media::replace::CurrentMembership,
    identity: &str,
    conversation: &str,
    kind: connect_protocol::provisioning::IdentityKind,
) -> Option<connect_protocol::membership::MemberView> {
    Some(connect_protocol::membership::MemberView {
        participant_id: m.participant_id.clone(),
        conversation_id: conversation.to_owned(),
        identity_id: identity.to_owned(),
        kind,
        role: m.role.clone(),
        membership_epoch: m.membership_epoch,
        active: m.current,
        removal_reason: None,
    })
}
