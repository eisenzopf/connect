//! A co-ready physical reply cannot replace a committed decision. Resolve
//! the exact original on withdrawal and let only a live reply reach commit.
use super::*;
use std::future::Future;
use tokio_util::sync::CancellationToken;

pub(super) enum Reply<
    T = (VerifiedRouteReply, connect_store::SessionInvitationWatch),
    D = Box<connect_store::SessionInvitationDecisionOutcome>,
> {
    Physical(T),
    Saved(D),
}

pub(super) async fn receive<T, E, D>(
    stop: CancellationToken,
    change: impl Future<Output = ()>,
    physical: impl Future<Output = std::result::Result<T, E>>,
    resolve: impl Future<Output = Result<D>>,
) -> Result<Reply<T, D>> {
    tokio::select! {
        biased;
        _ = stop.cancelled() => Err(Error::forbidden()),
        _ = change => resolve.await.map(Reply::Saved),
        reply = physical => reply.map(Reply::Physical).map_err(|_| Error::forbidden()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};

    #[tokio::test]
    async fn simultaneous_reply_and_withdrawal_require_the_exact_committed_decision() {
        let response = || ready(Ok::<_, ()>("observed"));
        let stop = CancellationToken::new();
        let known = || ready(Ok("original decision"));
        assert!(matches!(
            receive(stop.clone(), ready(()), response(), known()).await,
            Ok(Reply::Saved("original decision"))
        ));
        assert!(receive(
            stop.clone(),
            ready(()),
            response(),
            ready(Err::<(), _>(Error::forbidden()))
        )
        .await
        .is_err());
        let read = std::cell::Cell::new(false);
        assert!(matches!(
            receive(stop.clone(), pending(), response(), async {
                read.set(true);
                Ok(())
            })
            .await,
            Ok(Reply::Physical("observed"))
        ));
        assert!(!read.get());
        stop.cancel();
        assert!(receive(stop, ready(()), response(), known()).await.is_err());
    }
}
