//! Only one recorded dial may use the exact route. Retransmissions keep
//! the original SIP From tag, Call-ID and parsed destination.
use super::permit::Permit;
use rvoip_sip_core::{Message, Method, Uri};
use rvoip_sip_dialog::transaction::egress::{
    ClientRequestWriteAuthority, ClientRequestWriteFuture, ClientRequestWriteScope,
};
use rvoip_sip_transport::{Error, Result, TransportRoute};
use std::sync::{Arc, OnceLock, Weak};

pub(super) struct Invite {
    permit: Weak<Permit>,
    destination: Uri,
    recorded: OnceLock<String>,
    from: OnceLock<String>,
}

fn denied() -> Error {
    Error::InvalidState("SIP replacement request is no longer current".into())
}

impl Invite {
    pub(super) fn new(permit: &Arc<Permit>, destination: &str) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            permit: Arc::downgrade(permit),
            destination: destination.parse::<Uri>().map_err(|_| denied())?,
            recorded: OnceLock::new(),
            from: OnceLock::new(),
        }))
    }
    pub(super) fn authorize(&self, call_id: &str) -> Result<()> {
        if call_id.is_empty() {
            return Err(denied());
        }
        self.recorded.set(call_id.to_owned()).map_err(|_| denied())
    }

    // Matching a request is necessary, but confers no permission to write.
    // The transport also checks the live permit on every poll.
    fn headers(&self, message: &Message) -> Result<()> {
        let Message::Request(request) = message else {
            return Err(denied());
        };
        let expected = self.recorded.get().ok_or_else(denied)?;
        let call_id = request.call_id().map(|id| id.value());
        if request.method() != Method::Invite
            || request.uri != self.destination
            || call_id.as_deref() != Some(expected.as_str())
            || request.to().is_none_or(|to| to.tag().is_some())
        {
            return Err(denied());
        }
        let from = request
            .from()
            .and_then(|f| f.tag())
            .ok_or_else(denied)?
            .to_owned();
        if self.from.get_or_init(|| from.clone()) != &from {
            return Err(denied());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ClientRequestWriteAuthority for Invite {
    async fn write(
        &self,
        scope: &ClientRequestWriteScope<'_>,
        mut io: ClientRequestWriteFuture<'_>,
    ) -> Result<TransportRoute> {
        self.headers(scope.message)?;
        let permit = self.permit.upgrade().ok_or_else(denied)?;
        let pair = &permit.leg.pair;
        // The adapter can queue a send. Recheck at the actual transport poll
        // and wake a pending send on withdrawal, expiry or cancellation.
        tokio::select! {
            biased;
            _ = pair.cancel.cancelled() => Err(denied()),
            _ = permit.stop.cancelled() => Err(denied()),
            _ = permit.invalidated() => Err(denied()),
            _ = tokio::time::sleep_until(pair.deadline) => Err(denied()),
            result = std::future::poll_fn(|cx| {
                let lost = pair.prepared.get().is_none_or(|handle| {
                    handle.is_committed() || handle.cancellation().is_cancelled()
                });
                if lost || permit.current().is_err() {
                    return std::task::Poll::Ready(Err(denied()));
                }
                io.as_mut().poll(cx)
            }) => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_sip_core::parser::parse_message;

    fn request(method: &str, target: &str, call_id: &str, from: &str, to: &str) -> Message {
        // Parsed locally with the same SIP parser as the adapter.
        let raw = format!(
            "{method} sip:{target}@example.invalid SIP/2.0\r\n\
             Via: SIP/2.0/UDP local.invalid;branch=z9hG4bK-local\r\n\
             Max-Forwards: 70\r\n\
             From: <sip:caller@local.invalid>;tag={from}\r\n\
             To: <sip:{target}@example.invalid>{to}\r\n\
             Call-ID: {call_id}\r\n\
             CSeq: 1 {method}\r\n\
             Content-Length: 0\r\n\r\n"
        );
        parse_message(raw.as_bytes()).unwrap()
    }

    #[test]
    fn first_dial_and_retransmissions_keep_the_same_recorded_call_and_initial_tag() {
        let writer = Invite {
            permit: Weak::new(),
            destination: "sip:101@example.invalid".parse().unwrap(),
            recorded: OnceLock::new(),
            from: OnceLock::new(),
        };
        let initial = request("INVITE", "101", "local", "alpha", "");
        assert!(writer.headers(&initial).is_err());
        assert!(writer.authorize("").is_err());
        writer.authorize("local").unwrap();
        assert!(writer.authorize("second").is_err());
        assert!(writer
            .headers(&request("INVITE", "102", "local", "wrong", ""))
            .is_err());
        writer.headers(&initial).unwrap();
        for changed in [
            request("INVITE", "101", "local", "beta", ""),
            request("INVITE", "101", "local", "alpha", ";tag=remote"),
            request("INVITE", "101", "other", "alpha", ""),
            request("CANCEL", "101", "local", "alpha", ""),
            request("BYE", "101", "local", "alpha", ""),
        ] {
            assert!(writer.headers(&changed).is_err());
        }
        writer.headers(&initial).unwrap();
    }
}
