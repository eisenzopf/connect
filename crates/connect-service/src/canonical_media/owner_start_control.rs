//! A start may initialize the exact selected streams and mute ingress.
//! Private preroll and public routes require separate owner decisions.
use super::owner_start::Start;
use super::*;
use crate::canonical_runtime::Physical;
use rvoip_core::stream_lifecycle::{StreamDirection, StreamGateAction};
use rvoip_uctp::v2::auth_dispatch::ResourceActivationAuthority;
use tokio::time::Instant;

#[derive(Clone)]
pub(super) struct Invocation {
    pub(super) start: Arc<Start>,
    pub(super) command: Arc<AuthorizedEnvelope>,
    pub(super) proof: Arc<ResourceActivationAuthority>,
    pub(super) physical: Arc<Physical>,
    pub(super) deadline: Instant,
}

impl Invocation {
    pub(super) fn current(&self) -> ControlResult<()> {
        let deny = || StreamControlError::Authority;
        if Instant::now() >= self.deadline || !self.command.resource_activation_current(&self.proof)
        {
            return Err(deny());
        }
        let authority = self
            .proof
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(deny)?;
        let plan = self.start.root.upgrade().ok_or_else(deny)?;
        let allocation = plan.allocated.get().ok_or_else(deny)?;
        allocation
            .authorized(&self.physical, &self.command, authority)
            .map_err(|_| deny())?;
        if authority.peer_guard().and_then(|p| p.replacement_record())
            != Some(self.start.record.as_str())
        {
            return Err(deny());
        }
        let runtime = plan.current().map_err(|_| deny())?;
        if !runtime
            .replacer
            .get()
            .and_then(|r| r.native_plan(&self.start.record))
            .is_some_and(|p| Arc::ptr_eq(&p, &plan))
        {
            return Err(deny());
        }
        Ok(())
    }

    fn owners(&self) -> ControlResult<(MediaOwner, MediaOwner)> {
        self.current()?;
        self.start.owners()
    }

    pub(super) fn control(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        let start = &self.start;
        if !std::ptr::eq(policy, Arc::as_ptr(&start.policy))
            || scope.connection != start.pending.binding().connection()
            || scope.session != start.pending.appearance().session()
            || scope.conversation.as_str() != start.target.session.session.conversation_id
            || !rvoip_core::staged_streams::reliable_data::same_credential(
                scope.principal,
                &start.principal,
            )
        {
            return Err(StreamControlError::Authority);
        }
        let allowed = match intent {
            MediaControlIntent::Initialize => true,
            MediaControlIntent::Change {
                expected,
                desired,
                replace,
            } => {
                *expected == 0
                    && replace.is_empty()
                    && desired
                        .iter()
                        .eq(start.plan.selected().iter().map(|s| &s.requested))
            }
            MediaControlIntent::Gate {
                expected,
                streams,
                action,
            } => {
                *expected == 1
                    && *action == StreamGateAction::Mute
                    && **streams
                        == start
                            .plan
                            .selected()
                            .iter()
                            .filter(|s| s.requested.direction != StreamDirection::Send)
                            .map(|s| s.requested.logical_id.clone())
                            .collect()
            }
            _ => false,
        };
        if !allowed {
            return Err(StreamControlError::Authority);
        }
        let (owner, _) = self.owners()?;
        MediaControl::new(
            Box::new(Held {
                invocation: self.clone(),
                owner,
            }),
            self.command.invocation_cancellation(),
            self.deadline,
        )
    }
}

struct Held {
    invocation: Invocation,
    owner: MediaOwner,
}

impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }

    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        let start = &self.invocation.start;
        let (owner, source) = self.invocation.owners()?;
        match start
            .activation
            .get()
            .filter(|a| a.confirmed_generation().is_some())
        {
            Some(a) => a
                .current_replacement(owner, &source, &start.pending)
                .map(Box::new),
            None => Ok(Box::new(owner)),
        }
    }

    fn control_prepared(
        &self,
        prepared: &Arc<PreparedMediaObservation>,
    ) -> ControlResult<Box<MediaOwner>> {
        let start = &self.invocation.start;
        let (owner, old) = self.invocation.owners()?;
        start
            .activation
            .get()
            .ok_or(StreamControlError::NotReady)?
            .prepare_replacement(prepared, owner, &old, &start.pending)
            .map(Box::new)
    }
}
