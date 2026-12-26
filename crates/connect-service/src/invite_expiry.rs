//! How long an outgoing call may ring before the far end gives up by itself.
//!
//! The limit itself is [`connect_store::ringing::LONGEST_RING`].
//!
//! Every initial INVITE carries `Expires` (RFC 3261 §13.2.1): the time left to
//! the operation's deadline, but never more than that limit. A server
//! that dies while a phone rings cannot cancel the call; the far end then
//! refuses it with 487 when this time has passed (§13.3.1).
use connect_store::ringing::ring_limit;
use rvoip_sip::SipOriginateContext;
use rvoip_sip_core::{Message, Method};
use rvoip_sip_dialog::transaction::egress::{
    ClientRequestWriteAuthority, ClientRequestWriteFuture, ClientRequestWriteScope,
};
use std::{
    sync::{Arc, OnceLock},
    task::Poll,
    time::Duration,
};
use tokio::time::Instant;

/// The ringing time of one call. The number for its first INVITE is fixed when
/// this is made, before anything is sent. A retry after a 401 or 407 continues
/// the time and never starts it again.
pub(crate) struct Ringing {
    deadline: Instant,
    limit: u32,
    first: OnceLock<Instant>,
}

impl Ringing {
    /// A call that must be answered by `deadline`.
    pub(crate) fn new(deadline: Instant) -> Self {
        let left = deadline.saturating_duration_since(Instant::now());
        Self::stating(ring_limit(left), deadline)
    }
    /// A call for which `limit` seconds are already on record.
    pub(crate) fn stating(limit: u32, deadline: Instant) -> Self {
        Self {
            deadline,
            limit,
            first: OnceLock::new(),
        }
    }
    /// What the first INVITE states. It can be read before that INVITE is sent.
    #[cfg(test)]
    pub(crate) fn limit(&self) -> u32 {
        self.limit
    }
    /// What an INVITE built now states: the limit in the first one, and the
    /// whole seconds still left in every later one.
    pub(crate) fn stated(&self) -> u32 {
        let now = Instant::now();
        if self.first.set(now).is_ok() {
            return self.limit;
        }
        let first = self.first.get().copied().unwrap_or(now);
        (first + Duration::from_secs(u64::from(self.limit)))
            .min(self.deadline)
            .saturating_duration_since(now)
            .as_secs() as u32
    }
}

/// States the time left on each new INVITE of a call whose permission is
/// watched elsewhere. It refuses only the call's initial INVITE, once the
/// deadline has passed: a send that the process held up must not ring a phone
/// for a call that is over.
struct UntilDeadline(Ringing);

fn starts_a_call(message: &Message) -> bool {
    matches!(message, Message::Request(request) if request.method() == Method::Invite
        && request.to().is_some_and(|to| to.tag().is_none()))
}

#[async_trait::async_trait]
impl ClientRequestWriteAuthority for UntilDeadline {
    async fn write(
        &self,
        scope: &ClientRequestWriteScope<'_>,
        mut io: ClientRequestWriteFuture<'_>,
    ) -> rvoip_sip_transport::Result<rvoip_sip_transport::TransportRoute> {
        if !starts_a_call(scope.message) {
            return io.await;
        }
        let over = || {
            Err(rvoip_sip_transport::Error::InvalidState(
                "the call's ringing time is over".into(),
            ))
        };
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(self.0.deadline) => over(),
            // Right after a standstill the timer above is due but has not
            // fired yet. Only the clock shows that the time is over.
            route = std::future::poll_fn(|cx| if Instant::now() >= self.0.deadline {
                Poll::Ready(over())
            } else {
                io.as_mut().poll(cx)
            }) => route,
        }
    }
    fn initial_invite_expires(&self) -> Option<u32> {
        Some(self.0.stated())
    }
}

/// SIP options for a Session's own telephone leg, which must be answered by
/// `deadline`.
pub fn ringing_until(deadline: Instant) -> SipOriginateContext {
    SipOriginateContext::new()
        .with_request_write_authority(Arc::new(UntilDeadline(Ringing::new(deadline))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_call_rings_until_its_deadline_and_never_longer_than_the_limit() {
        let longest = connect_store::ringing::LONGEST_RING.as_secs() as u32;
        let short = Ringing::new(Instant::now() + Duration::from_secs(20));
        let long = Ringing::new(Instant::now() + Duration::from_secs(86_400));
        assert_eq!((short.limit(), long.limit()), (20, longest));
        // The first INVITE states the number that could be read before it.
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!((short.stated(), long.stated()), (20, longest));
        // A retry states what is left, and never more than the deadline allows.
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!((short.stated(), long.stated()), (13, longest - 5));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(short.stated(), 0, "a passed deadline leaves no time");
        assert_eq!(long.stated(), longest - 65);
    }

    /// Whether `authority` lets this INVITE through to the network.
    async fn writes_invite(authority: &UntilDeadline, tag: &str) -> bool {
        let transaction = rvoip_sip_dialog::transaction::TransactionKey::new(
            "z9hG4bK-local".into(),
            Method::Invite,
            false,
        );
        let route = rvoip_sip_transport::TransportRoute::new("127.0.0.1:5060".parse().unwrap());
        let message = rvoip_sip_core::parser::parse_message(
            format!(
                "INVITE sip:101@example.invalid SIP/2.0\r\n\
                 Via: SIP/2.0/UDP local.invalid;branch=z9hG4bK-local\r\n\
                 Max-Forwards: 70\r\n\
                 From: <sip:caller@local.invalid>;tag=local\r\n\
                 To: <sip:101@example.invalid>{tag}\r\n\
                 Call-ID: local\r\n\
                 CSeq: 1 INVITE\r\n\
                 Content-Length: 0\r\n\r\n"
            )
            .as_bytes(),
        )
        .unwrap();
        let scope = ClientRequestWriteScope {
            transaction: &transaction,
            message: &message,
            route: &route,
        };
        let mut wrote = false;
        let io = Box::pin(async {
            wrote = true;
            Ok(route.clone())
        });
        let allowed = authority.write(&scope, io).await.is_ok();
        assert_eq!(allowed, wrote);
        wrote
    }

    #[tokio::test(start_paused = true)]
    async fn an_initial_invite_is_not_sent_after_the_deadline() {
        let authority = UntilDeadline(Ringing::new(Instant::now() + Duration::from_secs(20)));
        for (passed, sent) in [(0, true), (19, true), (1, false), (40, false)] {
            tokio::time::advance(Duration::from_secs(passed)).await;
            assert_eq!(writes_invite(&authority, "").await, sent, "{passed}");
        }
        // Inside the call an INVITE may follow long after the ringing time.
        assert!(writes_invite(&authority, ";tag=remote").await);
    }

    #[tokio::test]
    async fn an_initial_invite_held_up_by_a_standstill_is_not_sent() {
        let authority = UntilDeadline(Ringing::new(Instant::now() + Duration::from_millis(50)));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!writes_invite(&authority, "").await);
    }
}
