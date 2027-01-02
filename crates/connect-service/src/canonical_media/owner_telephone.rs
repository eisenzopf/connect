//! A native pair moving to an installed SIP route. The route account and
//! public endpoint are resolved by the host, never provided by the caller.
pub(crate) mod audio;
pub(in crate::canonical_media) mod commit;
pub(crate) mod control;
pub(crate) mod dialog;
mod invite;
pub(crate) mod line;
mod permit;
pub(crate) mod preparation;
mod private;
pub(crate) mod publication;
mod reservation;
#[cfg(feature = "test-support")]
mod signal_hold;
pub(in crate::canonical_media) mod roles;
mod turn;
pub(crate) use super::owner_turn::Outcome;
pub(in crate::canonical_media) mod scene;
use super::owner_move::NativeMove;
use crate::canonical_runtime::Runtime;
use crate::telephone_replacement::account::Account;
use connect_media::replace::live::LiveRoute;
use connect_protocol::{
    provisioning::EndpointTransport, transitions::TransitionIntent, Error, Result,
};
use connect_store::{RuntimeControllerMembership, VerifiedEndpoint};
use rvoip_sip::SipAdapter;
use std::sync::Arc;

pub(super) struct Destination {
    pub(super) account: Arc<Account>,
    adapter: Arc<SipAdapter>,
    route: LiveRoute,
    membership: Arc<RuntimeControllerMembership>,
}

impl Destination {
    pub(super) fn resolve(
        runtime: &Runtime,
        endpoint: &VerifiedEndpoint,
        intent: &TransitionIntent,
        retained: &str,
        membership: Option<Arc<RuntimeControllerMembership>>,
    ) -> Result<Option<Self>> {
        if endpoint.transport != EndpointTransport::Telephone {
            return Ok(None);
        }
        if !matches!(intent,TransitionIntent::Replace{endpoint_id: Some(id),candidate_connid:None,video:None,..} if id==&endpoint.id)
        {
            return Err(Error::forbidden());
        }
        let membership = membership
            .filter(|m| m.current())
            .ok_or_else(Error::forbidden)?;
        let reference = endpoint
            .secret_ref
            .as_deref()
            .ok_or_else(Error::forbidden)?;
        let (adapter, account) = runtime.telephone_account(reference)?;
        let route = account.bind(&runtime.media.store, endpoint, retained)?;
        Ok(Some(Self {
            adapter,
            account,
            route,
            membership,
        }))
    }

    pub(super) fn attach(self, pair: Arc<NativeMove>) -> Result<Arc<TelephoneMove>> {
        let leg = Arc::new(TelephoneMove {
            pair,
            adapter: self.adapter,
            account: self.account,
            route: self.route,
            membership: self.membership,
        });
        leg.current()?;
        Ok(leg)
    }
}

pub(crate) struct TelephoneMove {
    pub(crate) pair: Arc<NativeMove>,
    pub(crate) account: Arc<Account>,
    pub(crate) adapter: Arc<SipAdapter>,
    pub(crate) route: LiveRoute,
    membership: Arc<RuntimeControllerMembership>,
}
impl std::fmt::Debug for TelephoneMove {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TelephoneMove(redacted)")
    }
}
impl TelephoneMove {
    pub(crate) fn retirement_failed(&self) {
        if let Some(runtime) = self.pair.runtime.upgrade() {
            runtime
                .retirement_failed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn current(&self) -> Result<Arc<Runtime>> {
        let runtime = self.pair.current()?;
        if !self.membership.current()
            || !self.account.witness.current_in(&runtime.media.store)
            || self.pair.provisional.is_some()
            || self.pair.endpoint.withdrawn()
            || !self
                .route
                .authorizes_transfer_at(chrono::Utc::now().timestamp())
        {
            return Err(Error::forbidden());
        }
        Ok(runtime)
    }
}
