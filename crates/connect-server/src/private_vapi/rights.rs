//! The right to carry one AI call's audio. The Store installs it once and ends
//! it when a change takes it away. The audio loop only reads it.
use super::*;
use connect_store::{AuthorityWait, CancelAuthorityWait, PrivateProviderMediaRoute};
/// Renew this long before a deadline, so that audio does not stop at it.
const EARLY: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(5);

pub(crate) trait AudioRoute: Send + Sync + 'static {
    fn current(&self) -> bool;
    /// It never becomes current again. Until then a pause keeps queued audio.
    fn ended(&self) -> bool;
    fn expires_at(&self) -> i64;
}
macro_rules! audio_route {
    ($($route:ty),*) => {$(
        impl AudioRoute for $route {
            fn current(&self) -> bool {
                <$route>::current(self)
            }
            fn ended(&self) -> bool {
                <$route>::ended(self)
            }
            fn expires_at(&self) -> i64 {
                <$route>::expires_at(self)
            }
        }
    )*};
}
audio_route!(
    PrivateProviderMediaRoute,
    connect_service::AssistantAudioRoute
);

type Install<R> = Arc<dyn Fn(&AuthorityWait) -> Result<R> + Send + Sync>;

pub(crate) struct Rights<R> {
    install: Install<R>,
    route: Option<Arc<R>>,
    next: Option<(JoinHandle<Result<Arc<R>>>, CancelAuthorityWait)>,
    /// Renewal before this deadline was already tried and gave nothing later.
    last: bool,
}

impl<R: AudioRoute> Rights<R> {
    pub(crate) fn new(
        install: impl Fn(&AuthorityWait) -> Result<R> + Send + Sync + 'static,
    ) -> Self {
        let mut rights = Self {
            install: Arc::new(install),
            route: None,
            next: None,
            last: false,
        };
        rights.keep();
        rights
    }

    /// The route for audio that arrives or leaves now.
    pub(crate) fn route(&self) -> Option<&Arc<R>> {
        self.route.as_ref().filter(|route| route.current())
    }

    /// Ask for a new route when this one ended or is about to. The audio loop
    /// does not wait for the answer.
    pub(crate) fn keep(&mut self) {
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
        let install = self.install.clone();
        let work = tokio::task::spawn_blocking(move || install(&wait).map(Arc::new));
        self.next = Some((work, cancel));
    }

    /// Resolves when an asked route is answered. An error means that the
    /// rights are gone and this call must stop.
    pub(crate) async fn answered(&mut self) -> Result<()> {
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
