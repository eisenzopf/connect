//! A new Core publisher may precede publication of its Session grant. Check
//! the actual planned sources before accepting the automatic operation.
//! This read neither stages routes nor replaces the held checks at commit.
use super::*;
use rvoip_core::orchestrator::participant_control::ParticipantControlError;

impl Grant {
    pub(crate) fn preflight_reconciliation(
        &self,
        core: &rvoip_core::Orchestrator,
        #[cfg(feature = "test-support")] missing: impl Fn(&ConnectionId),
    ) -> Result<(), DispatchError> {
        let plan = self.plan.as_ref().ok_or(DispatchError::Authority)?;
        if !self.current() {
            return Err(DispatchError::Authority);
        }
        let scope = &self.scope.origin;
        let source = |id: &ConnectionId| {
            self.sources.get(id).ok_or_else(|| {
                #[cfg(feature = "test-support")]
                missing(id);
                StreamControlError::Authority
            })
        };
        let allowed = |owner: Box<MediaOwner>, medium: Medium| {
            if owner.may_route_source && owner.send_media.contains(&medium) {
                Ok(())
            } else {
                Err(StreamControlError::Authority)
            }
        };
        core.validate_staged_media_selection_sources(
            &scope.media.session,
            &scope.media.connection,
            plan.selection(),
            |stream, medium| {
                let publisher = source(&stream.connection)?;
                allowed(
                    publisher.receive(&self.connection, &scope.principal, stream)?,
                    medium,
                )
            },
            |member| {
                let publisher = source(&member.connection)?;
                allowed(
                    publisher.participant(
                        &self.policy,
                        &self.connection,
                        &scope.principal,
                        member,
                    )?,
                    member.medium,
                )
            },
        )
        .map_err(|error| match error {
            ParticipantControlError::Media(
                StreamControlError::Backpressure | StreamControlError::MetadataBusy,
            ) => DispatchError::StorageUnavailable,
            _ => DispatchError::Authority,
        })?;
        self.current().then_some(()).ok_or(DispatchError::Authority)
    }
}
