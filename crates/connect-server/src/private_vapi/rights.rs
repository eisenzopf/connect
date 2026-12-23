//! The right to carry this private call's audio. The Store installs it once and
//! ends it when a change takes it away. The audio loop only reads it.
use super::*;
use connect_store::{AuthorityWait, CancelAuthorityWait, PrivateProviderMediaRoute};
/// Renew this long before a deadline, so that audio does not stop at it.
const EARLY: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(5);
type Route = Arc<PrivateProviderMediaRoute>;

pub(super) struct Rights {
    store: Arc<Store>,
    context: PrivateProviderContext,
    receipt: Arc<PrivateProviderApplied>,
    route: Option<Route>,
    next: Option<(JoinHandle<Result<Route>>, CancelAuthorityWait)>,
    /// Renewal before this deadline was already tried and gave nothing later.
    last: bool,
}

impl Rights {
    pub(super) fn new(
        store: &Arc<Store>,
        context: &PrivateProviderContext,
        receipt: &Arc<PrivateProviderApplied>,
    ) -> Self {
        let mut rights = Self {
            store: store.clone(),
            context: context.clone(),
            receipt: receipt.clone(),
            route: None,
            next: None,
            last: false,
        };
        rights.keep();
        rights
    }

    /// The route for audio that arrives or leaves now.
    pub(super) fn route(&self) -> Option<&Route> {
        self.route.as_ref().filter(|route| route.current())
    }

    /// Ask for a new route when this one ended or is about to. The audio loop
    /// does not wait for the answer.
    pub(super) fn keep(&mut self) {
        let due = match &self.route {
            None => true,
            Some(route) if route.ended() => true,
            Some(route) => !self.last && remaining(route.expires_at()) < EARLY,
        };
        if !due || self.next.is_some() {
            return;
        }
        let wait = AuthorityWait::new(WAIT);
        let cancel = wait.cancel_on_drop();
        let (store, context, receipt) = (
            self.store.clone(),
            self.context.clone(),
            self.receipt.clone(),
        );
        let work = tokio::task::spawn_blocking(move || {
            store
                .install_private_provider_media_route(&context, &receipt, &wait)
                .map(Arc::new)
        });
        self.next = Some((work, cancel));
    }

    /// Resolves when an asked route is answered. An error means that the
    /// rights are gone and this call must stop.
    pub(super) async fn answered(&mut self) -> Result<()> {
        let Some((work, _)) = self.next.as_mut() else {
            return std::future::pending().await;
        };
        let answer = work.await.map_err(|_| Error::storage()).flatten();
        self.next = None;
        let ended = self.route.as_ref().is_none_or(|route| route.ended());
        match answer {
            Ok(route) => {
                let old = self.route.as_ref().filter(|_| !ended);
                if old.is_some_and(|old| old.expires_at() >= route.expires_at()) {
                    self.last = true;
                } else {
                    self.route = Some(route);
                    self.last = false;
                }
                Ok(())
            }
            // Audio continues on the installed route while the Store is busy.
            Err(error) if error.code == "authority-busy" => Ok(()),
            Err(_) if !ended => {
                self.last = true;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}
