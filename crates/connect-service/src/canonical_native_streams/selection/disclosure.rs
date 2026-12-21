//! A parameter offer consumes the command's original authority. Its resource
//! marker permits a scoped refusal but cannot disclose operation results.
use super::*;
use crate::peer_authority::Grant;

pub(super) enum Disclosure {
    // Dropping the final envelope cancels the invocation. Keep it through
    // refusal classification, or transfer it uniquely to the resource exchange.
    Original(Arc<AuthorizedEnvelope>),
    Preparing,
    BrokerRefusal,
    Exchanged(Arc<AuthorizedEnvelope>),
}

impl Disclosure {
    // A broker may reject the unique envelope before retaining it. Its Drop
    // cancels the invocation child, but does not request operation cancellation.
    pub(super) fn prepare_error(&mut self, error: NativeOfferError) -> Error {
        if matches!(
            error,
            NativeOfferError::NotReady | NativeOfferError::Conflict
        ) && matches!(self, Self::Preparing)
        {
            *self = Self::BrokerRefusal;
        }
        refused(error)
    }

    pub(super) fn broker_outcome(cancelled: bool, expired: bool) -> OfferOutcome {
        if cancelled {
            OfferOutcome::Cancelled
        } else if expired {
            OfferOutcome::Expired
        } else {
            OfferOutcome::Refused
        }
    }
}

impl Selection<'_> {
    pub(super) async fn authorize_reply(&self, reply: &Reply) -> Result<()> {
        let resource = match &self.disclosure {
            Disclosure::Original(_) => return Ok(()),
            Disclosure::Preparing | Disclosure::BrokerRefusal => return Err(Error::forbidden()),
            Disclosure::Exchanged(resource) => resource,
        };
        // The activation grant is gone. Acquire only observation rights for
        // this signed original. Activation would require its old revision.
        let fresh = resource
            .reauthorize_subscription_resource_preparation(
                &self.runtime.stop,
                &self.physical.lifetime,
                self.deadline,
            )
            .await
            .map_err(|_| Error::forbidden())?;
        let authority = fresh
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        self.physical.validate(resource, authority)?;
        let plan = &self.armed.prepared;
        let current = authority
            .guard::<Arc<Grant>>()
            .ok_or_else(Error::forbidden)?
            .session_control_replay(authority.binding().credential_id(), plan.intent())?
            .ok_or_else(Error::forbidden)?;
        let binding = self
            .native
            .physical_source(&self.id)
            .map_err(|_| Error::forbidden())?;
        if !Arc::ptr_eq(&binding, &self.physical.binding)
            || plan.origin().session_offer_live() != Some(true)
            || current.scope.record != reply.record.record_id
            || current
                .scope
                .audience
                .as_ref()
                .is_none_or(|audience| !Arc::ptr_eq(audience, plan.audience()))
            || current.respond(&control::query(&plan.intent().operation_id))? != reply.record
        {
            return Err(Error::forbidden());
        }
        resource
            .install_resource_reply_authority(&fresh)
            .map_err(|_| Error::forbidden())
    }
}
