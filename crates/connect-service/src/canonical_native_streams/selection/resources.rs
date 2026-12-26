//! The signed parameter exchange owns no Session read. Reacquire current
//! authority once the adapter returns, before the one Core activation.
use super::*;

impl Selection<'_> {
    pub(super) async fn exchange(
        &mut self,
        plan: NativeSubscriptionPlan,
        initial: Arc<StreamInvocation>,
    ) -> Result<NativeSubscriptionOutcome> {
        let Disclosure::Original(a) = &self.disclosure else {
            return Err(Error::forbidden());
        };
        // The adapter sees the envelope token. A registered child can
        // already be cancelled while that parent remains live.
        self.check_lifetime()?;
        let native = self.engine.native()?.clone();
        let staged = native
            .stage_native_subscription_resources(
                &self.runtime.core,
                &self.id,
                a,
                initial.clone(),
                plan.clone(),
                self.deadline,
            )
            .await
            .map_err(refused)?;
        self.check_lifetime()?;
        self.armed.check(self.runtime, a, &self.physical)?;
        drop(initial);
        let Disclosure::Original(a) =
            std::mem::replace(&mut self.disclosure, Disclosure::Preparing)
        else {
            return Err(Error::forbidden());
        };
        let original = Arc::try_unwrap(a).map_err(|a| {
            self.disclosure = Disclosure::Original(a);
            Error::new("conflict", "Subscription planning is still retained")
        })?;
        let prepared = tokio::select! { biased;
            _ = self.runtime.stop.cancelled() => return Err(Error::forbidden()),
            _ = self.physical.lifetime.cancelled() => return Err(Error::forbidden()),
            _ = self.armed.stop.cancelled() => return Err(Error::forbidden()),
            result = staged.prepare(original) => result.map_err(|e| self.disclosure.prepare_error(e))?,
        };
        let resource = prepared.authorized();
        self.disclosure = Disclosure::Exchanged(resource.clone());
        let grant = resource
            .reauthorize_subscription_resource_preparation(
                &self.runtime.stop,
                &self.physical.lifetime,
                self.deadline,
            )
            .await
            .map_err(|_| Error::forbidden())?;
        let authority = grant
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        let receipt = self.armed.check_resumed(self.runtime, authority)?;
        self.physical.validate(&resource, authority)?;
        let binding = native
            .physical_source(&self.id)
            .map_err(|_| Error::forbidden())?;
        if !Arc::ptr_eq(&binding, &self.physical.binding)
            || resource.invocation_cancellation().is_cancelled()
        {
            return Err(Error::forbidden());
        }
        // The exchange consumed the original plan. A fresh read can only
        // revalidate those exact resources under the resumed grant.
        let (_, current) = self
            .runtime
            .media
            .selection_invocation(
                &self.runtime.core,
                resource,
                || Ok(plan.clone()),
                &self.armed.prepared,
                self.deadline,
                Some((grant.clone(), receipt)),
                [
                    &self.runtime.stop,
                    &self.physical.lifetime,
                    &self.armed.stop,
                ],
            )
            .await?;
        self.armed.check_resumed(self.runtime, authority)?;
        current.selection_current()?;
        self.committing(&current)?;
        let streams = crate::canonical_media::reconciliation::selected_streams(plan.media())
            .map_err(|_| Error::forbidden())?;
        self.armed.answered(&streams)?;
        let outcome = prepared
            .activate_with_held(current.clone())
            .await
            .map_err(refused)?;
        self.formats = current.pending_formats();
        Ok(outcome)
    }
}
