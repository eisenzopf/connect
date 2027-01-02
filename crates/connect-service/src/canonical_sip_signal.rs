//! Actual installed SIP legs shared by native and received signal routing.
use crate::canonical_media::owner_telephone::line::Line;
use crate::canonical_runtime::Runtime;
use crate::initial_telephone::policy::Leg as InitialLeg;
use crate::session_runtime::publications::PublishedTelephone;
use connect_protocol::Result;
use connect_store::SipSignalOrigin;
use rvoip_core::adapter::ConnectionAdapter;
use rvoip_core::{dtmf::DtmfWriteError, ids::ConnectionId};
use std::sync::{Arc, Weak};

/// A telephone the running Session moved a member to, resolved for one signal.
struct InstalledLeg {
    line: Arc<Line>,
    origin: Arc<connect_store::InstalledTelephoneOrigin>,
    adapter: Arc<rvoip_sip::SipAdapter>,
    principal: rvoip_core::AuthenticatedPrincipal,
}
/// The same leg for async work. A line belongs to the large loop of owners
/// that `back_reference` describes, and this ends the compiler's walk there.
#[derive(Clone)]
pub(crate) struct Installed(Arc<dyn std::any::Any + Send + Sync>);
impl Installed {
    fn leg(&self) -> &InstalledLeg {
        self.0
            .downcast_ref()
            .expect("only an installed leg is ever wrapped")
    }
    /// A managed subscription captures the original audience in Core before
    /// any signal can enter the host queue. It holds no permission reader.
    pub(crate) fn subscribe(
        &self,
        host: &Runtime,
    ) -> WriteResult<rvoip_core::dtmf::DtmfSourceSubscription> {
        let leg = self.leg();
        let controller = SipLeg::Installed(self.clone()).controller()?;
        leg.adapter.subscribe_managed_dtmf_source(
            &host.core,
            leg.line.connection().clone(),
            &controller,
            leg.principal.clone(),
        )
    }
    /// Resolves once this exact line has ended.
    pub(crate) fn retired(&self) -> crate::back_reference::Work<'_, ()> {
        Box::pin(self.leg().line.retired())
    }
    /// Whether the line is still present, without keeping it alive.
    pub(crate) fn presence(&self) -> Box<dyn Fn() -> bool + Send + Sync> {
        let line = Arc::downgrade(&self.leg().line);
        Box::new(move || line.upgrade().is_some_and(|line| line.published_present()))
    }
}
impl Runtime {
    /// Everyone else on this call who is on a telephone now. One that ended
    /// or lost its route between the two reads is simply not a recipient.
    pub(crate) fn installed_dtmf_targets(
        &self,
        source: &connect_store::NativeMediaOrigin,
    ) -> Result<Vec<Installed>> {
        let Some(owner) = self.session_owner.get() else {
            return Ok(Vec::new());
        };
        Ok(owner
            .published_telephones(source.session_id())?
            .into_iter()
            .filter(|p| {
                p.conversation == source.conversation_id()
                    && p.target.participant_id != source.participant_id()
            })
            .filter_map(|p| self.installed_signal_leg(p))
            .collect())
    }

    /// Both directions use the same published line and route credential.
    pub(crate) fn installed_signal_leg(&self, p: PublishedTelephone) -> Option<Installed> {
        let (adapter, account) = self.telephone_account(p.line.route_reference()?).ok()?;
        let origin = p
            .line
            .signal_origin(
                &self.media.store,
                &p.conversation,
                &p.identity,
                &p.target,
                &account.route.credential_id,
            )
            .ok()?;
        Some(Installed(Arc::new(InstalledLeg {
            line: p.line,
            origin,
            adapter,
            principal: account.principal.clone(),
        })))
    }
}
type WriteResult<T> = std::result::Result<T, DtmfWriteError>;
#[derive(Clone)]
pub(crate) enum SipLeg {
    Initial(Arc<InitialLeg>),
    Established(Arc<crate::telephone_replacement::media::Policy>),
    Installed(Installed),
}
impl SipLeg {
    pub(crate) fn registration(&self) -> Option<&str> {
        match self {
            Self::Initial(leg) => leg.dtmf_registration.get().map(String::as_str),
            Self::Established(policy) => Some(&policy.dtmf_registration),
            Self::Installed(leg) => Some(leg.leg().line.public()),
        }
    }
    /// Every tone toward this phone takes its place here.
    pub(crate) fn tone_order(&self) -> &crate::canonical_native_dtmf::order::Order {
        match self {
            Self::Initial(leg) => &leg.tone_order,
            Self::Established(policy) => &policy.tone_order,
            Self::Installed(leg) => &leg.leg().line.tone_order,
        }
    }
    pub(crate) fn origin(&self) -> WriteResult<SipSignalOrigin> {
        match self {
            Self::Initial(leg) => leg
                .media
                .get()
                .cloned()
                .map(SipSignalOrigin::Initial)
                .ok_or(DtmfWriteError::Refused),
            Self::Established(policy) => policy
                .established_origin()
                .map(SipSignalOrigin::Established)
                .ok_or(DtmfWriteError::Refused),
            Self::Installed(leg) => Ok(SipSignalOrigin::Installed(leg.leg().origin.clone())),
        }
    }
    pub(crate) fn matches(&self, origin: &SipSignalOrigin) -> bool {
        match (self, origin) {
            (Self::Initial(leg), SipSignalOrigin::Initial(origin)) => leg
                .media
                .get()
                .is_some_and(|actual| Arc::ptr_eq(actual, origin)),
            (Self::Established(policy), SipSignalOrigin::Established(origin)) => policy
                .established_origin()
                .is_some_and(|actual| Arc::ptr_eq(&actual, origin)),
            (Self::Installed(leg), SipSignalOrigin::Installed(origin)) => {
                Arc::ptr_eq(&leg.leg().origin, origin)
            }
            _ => false,
        }
    }
    pub(crate) fn cancelled(&self) -> bool {
        match self {
            Self::Initial(leg) => leg.cancel.is_cancelled(),
            Self::Established(policy) => !policy.established_signal_current(),
            Self::Installed(leg) => !leg.leg().line.published_present(),
        }
    }
    pub(crate) fn connection(&self) -> WriteResult<ConnectionId> {
        self.origin()
            .map(|origin| ConnectionId::from_string(origin.runtime_connection_id()))
    }
    pub(crate) fn principal(&self) -> WriteResult<rvoip_core::AuthenticatedPrincipal> {
        match self {
            Self::Initial(leg) => Ok(leg.target.principal.clone()),
            Self::Established(policy) => policy.principal().map_err(|_| DtmfWriteError::Refused),
            Self::Installed(leg) => Ok(leg.leg().principal.clone()),
        }
    }
    pub(crate) fn controller(
        &self,
    ) -> WriteResult<Arc<rvoip_core::staged_streams::StreamController>> {
        if self.cancelled() {
            return Err(DtmfWriteError::Refused);
        }
        match self {
            Self::Initial(leg) => {
                let controller = leg
                    .controller
                    .get()
                    .and_then(Weak::upgrade)
                    .ok_or(DtmfWriteError::Refused)?;
                let prepared = leg.prepared.get().ok_or(DtmfWriteError::Refused)?;
                if !prepared.is_current() || !controller.is_bound_to_outbound(prepared) {
                    return Err(DtmfWriteError::Refused);
                }
                Ok(controller)
            }
            Self::Established(policy) => {
                let controller = policy.controller().map_err(|_| DtmfWriteError::Refused)?;
                if !controller.is_bound_to_replacement(&policy.pending) {
                    return Err(DtmfWriteError::Refused);
                }
                Ok(controller)
            }
            Self::Installed(leg) => leg
                .leg()
                .adapter
                .staged_controller(leg.leg().line.connection())
                .ok_or(DtmfWriteError::Refused),
        }
    }
    pub(crate) fn matches_member(&self, member: &connect_protocol::membership::MemberView) -> bool {
        match self {
            Self::Initial(leg) => {
                member.participant_id == leg.target.member.participant().as_str()
                    && member.membership_epoch == leg.target.member.epoch()
                    && member.identity_id == leg.target.principal.subject
            }
            Self::Established(policy) => policy.established_origin().is_some_and(|origin| {
                let s = origin.snapshot();
                member.participant_id == s.participant_id
                    && member.membership_epoch == s.membership_epoch
                    && member.identity_id == s.identity_id
            }),
            Self::Installed(leg) => {
                let f = leg.leg().origin.facts();
                member.participant_id == f.participant_id
                    && member.membership_epoch == f.membership_epoch
                    && member.identity_id == f.identity_id
            }
        }
    }
}
