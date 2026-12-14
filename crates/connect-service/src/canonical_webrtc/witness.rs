//! A signaling worker can identify its original preparation. The journal
//! lease and all rights to commit or retire it stay with the service.
use super::{Error, NativeMediaOrigin, OfferAttempt, Result, WebRtcPhysicalBinding};
use std::sync::{Arc, Weak};

pub struct OfferWitness {
    origin: Weak<NativeMediaOrigin>,
    binding: Weak<WebRtcPhysicalBinding>,
    operation: String,
    expires_at: i64,
}

impl OfferWitness {
    pub(super) fn issue(
        origin: &Arc<NativeMediaOrigin>,
        binding: &Arc<WebRtcPhysicalBinding>,
        lease: &OfferAttempt,
    ) -> Result<Self> {
        if !lease.matches_origin(origin) {
            return Err(Error::forbidden());
        }
        Ok(Self::seal(
            origin,
            binding,
            lease.operation_id(),
            lease.expires_at(),
        ))
    }

    fn seal(
        origin: &Arc<NativeMediaOrigin>,
        binding: &Arc<WebRtcPhysicalBinding>,
        operation: &str,
        expires_at: i64,
    ) -> Self {
        Self {
            origin: Arc::downgrade(origin),
            binding: Arc::downgrade(binding),
            operation: operation.into(),
            expires_at,
        }
    }

    /// Fixtures use the same issued lease and physical reservation checks.
    #[cfg(feature = "test-support")]
    pub fn for_test(
        origin: &Arc<NativeMediaOrigin>,
        binding: &Arc<WebRtcPhysicalBinding>,
        lease: &connect_store::NativeOfferLease,
    ) -> Result<Self> {
        if !origin.matches_original_offer(lease) {
            return Err(Error::forbidden());
        }
        Ok(Self::seal(
            origin,
            binding,
            lease.operation_id(),
            lease.expires_at(),
        ))
    }

    pub fn matches(
        &self,
        origin: &Arc<NativeMediaOrigin>,
        binding: &Arc<WebRtcPhysicalBinding>,
    ) -> bool {
        Weak::ptr_eq(&self.origin, &Arc::downgrade(origin))
            && Weak::ptr_eq(&self.binding, &Arc::downgrade(binding))
    }

    pub fn operation_id(&self) -> &str {
        &self.operation
    }

    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }
}
