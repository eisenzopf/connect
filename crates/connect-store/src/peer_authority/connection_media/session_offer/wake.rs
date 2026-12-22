//! One physical offer's negative wake subscription. No read guard, SQL
//! connection, writer ticket, Session admission or media grant is retained.
use super::{Active, PENDING, RETIRED};
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::Poll;

impl Active {
    pub(in crate::peer_authority::connection_media) fn lifetime_signal(
        &self,
    ) -> (i64, impl Future<Output = ()> + Send + 'static) {
        // Register before sampling the phase. Generation and credential
        // listeners carry their own latches against first-poll races.
        let changed = self.phase_changed.listen();
        let phase = self.phase.load(super::Ordering::Acquire);
        let until = if phase == PENDING {
            self.until.min(self.credentials.deadline())
        } else {
            self.credentials.deadline()
        };
        // Pending work is tied to the entire admitted generation. An
        // active port survives unrelated role changes in its Session.
        let membership = if phase == PENDING {
            self.admission.clone()
        } else {
            self.generation.clone()
        };
        let role = self.presence.role_generation();
        let credential = self.custody_credential(phase).clone();
        let controller = if phase == PENDING {
            self.pending_controller.clone()
        } else {
            None
        };
        let endpoint = self.endpoint.clone();
        let wake = async move {
            if phase == RETIRED {
                return;
            }
            let mut phase = pin!(changed);
            let mut member = pin!(membership.invalidated());
            let mut grants = pin!(role.invalidated());
            let mut admission = pin!(credential.invalidated());
            let mut device = pin!(endpoint.invalidated());
            let mut issuer = pin!(async {
                match controller {
                    Some(pin) => pin.invalidated().await,
                    None => std::future::pending::<()>().await,
                }
            });
            poll_fn(|cx| {
                if phase.as_mut().poll(cx).is_ready()
                    || member.as_mut().poll(cx).is_ready()
                    || grants.as_mut().poll(cx).is_ready()
                    || admission.as_mut().poll(cx).is_ready()
                    || issuer.as_mut().poll(cx).is_ready()
                    || device.as_mut().poll(cx).is_ready()
                {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        };
        (until, wake)
    }
}
