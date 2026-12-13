//! connect-service's side of the replace media interface
//! (`connect-media`, module `replace`): it implements
//! [`ParticipantControl`] over rvoip. Nothing else of the media path lives in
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
use connect_media::replace::{
    Confirmation, ControlError, LiveRefusal, ParticipantControl, Plan, Revisions,
};
use connect_session_runtime::CutPlan;

/// [`ParticipantControl`] over rvoip participant control. Skeleton: C1–C4
/// route each method to the rvoip call their file makes today; until then
/// every call is refused, so nothing is sent.
pub(crate) struct RvoipParticipantControl;

impl ParticipantControl for RvoipParticipantControl {
    fn prepare(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn takeover(&self, _: &str, _: &CutPlan) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn discard(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn drain(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn retire(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn fence(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn attach(&self, _: &str, _: &str) -> Result<(), ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
    fn plan(&self, _: &str, _: &str) -> Result<Plan, LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn activate(&self, _: &str, _: &str, _: Plan) -> Result<Revisions, ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
    fn preroll(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        Err(LiveRefusal::Missing("rvoip participant control"))
    }
    fn observe(&self, _: &str, _: &str) -> Result<Confirmation, ControlError> {
        Err(ControlError::Refused("rvoip participant control"))
    }
}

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
