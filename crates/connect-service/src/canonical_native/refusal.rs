//! One dormant refusal crosses from the original Read to a fresh Store Writer.
use super::*;
use rvoip_uctp::v2::auth_dispatch::DispatchError;

fn refusal_authority_error(error: DispatchError) -> Error {
    match error {
        DispatchError::AuthorityBusy => {
            Error::new("authority-busy", "Native refusal policy is busy")
        }
        DispatchError::AuthorityUnavailable => Error::new(
            "authority-unavailable",
            "Native refusal authority is unavailable",
        ),
        DispatchError::StorageUnavailable => Error::storage(),
        DispatchError::Capacity => Error::new(
            "capacity-exceeded",
            "Native refusal policy capacity exhausted",
        ),
        _ => Error::forbidden(),
    }
}

impl Runtime {
    pub(super) async fn refuse_native_offer(
        &self,
        authorized: Arc<AuthorizedEnvelope>,
        physical: &Physical,
        credential: &str,
        reason: NativeOfferPreflightRefusal,
    ) -> Result<Reply> {
        let plan = self.media.store.plan_native_offer_preflight_refusal(
            credential,
            proof(&authorized)?,
            reason,
        )?;
        // Both the application's Read and the dispatcher's reply alias end in
        // this unique handoff. The original invocation itself remains alive.
        let authorized = Arc::try_unwrap(authorized).map_err(denied)?;
        let (authorized, deadline) = authorized
            .into_native_offer_refusal_wait(Instant::now() + Duration::from_secs(2))
            .map_err(denied)?;
        let cancellation = authorized.invocation_cancellation();
        let wait =
            connect_store::AuthorityWait::new(deadline.saturating_duration_since(Instant::now()));
        let _cancel_wait = wait.cancel_on_drop();
        let store = self.media.store.clone();
        let original_wait = wait.clone();
        let write = self.owned_store_call(move || {
            store.record_native_offer_preflight_refusal(&plan, &original_wait)
        });
        tokio::pin!(write);
        let record = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                wait.cancel();
                let _ = write.await;
                return Err(Error::forbidden());
            }
            _ = physical.lifetime.cancelled() => {
                wait.cancel();
                let _ = write.await;
                return Err(Error::forbidden());
            }
            _ = self.stop.cancelled() => {
                wait.cancel();
                let _ = write.await;
                return Err(Error::forbidden());
            }
            _ = tokio::time::sleep_until(deadline) => {
                wait.cancel();
                let _ = write.await;
                return Err(Error::forbidden());
            }
            result = &mut write => result?,
        };
        if cancellation.is_cancelled()
            || physical.lifetime.is_cancelled()
            || self.stop.is_cancelled()
            || Instant::now() >= deadline
        {
            return Err(Error::forbidden());
        }
        // A retained failure is evidence, not reply permission. Recheck the
        // same signed original only after its Writer has fully returned.
        let fresh = authorized
            .reauthorize_resource_preparation()
            .await
            .map_err(refusal_authority_error)?;
        if cancellation.is_cancelled()
            || physical.lifetime.is_cancelled()
            || self.stop.is_cancelled()
            || Instant::now() >= deadline
        {
            return Err(Error::forbidden());
        }
        authorized
            .install_native_offer_refusal_reply_authority(&fresh, &record.record_id)
            .map_err(denied)?;
        Ok(Reply {
            record,
            answered: false,
        })
    }
}
