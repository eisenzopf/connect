//! Only one recorded dial may use the exact route. Retransmissions keep
//! the original SIP From tag, Call-ID and parsed destination.
use super::{line::Line, permit::Permit};
use rvoip_sip::adapter::SipReplacementDialog;
use rvoip_sip_core::{Message, Method, Uri};
use rvoip_sip_dialog::transaction::egress::{
    ClientRequestWriteAuthority, ClientRequestWriteFuture, ClientRequestWriteScope, InviteFinal,
};
use rvoip_sip_transport::{Error, Result, TransportRoute};
use std::sync::{Arc, OnceLock, Weak};

pub(super) struct Invite {
    permit: Weak<Permit>,
    ringing: crate::invite_expiry::Ringing,
    destination: Uri,
    recorded: OnceLock<String>,
    from: OnceLock<String>,
    wire: std::sync::Mutex<Wire>,
    confirmed: OnceLock<SipReplacementDialog>,
    established: OnceLock<crate::back_reference::BackRef<Line>>,
}

/// Only the actual initial INVITE send observes a transaction. A generated
/// ACK is handled by the SIP stack. A CANCEL has its own distinct result.
#[derive(Default)]
enum Wire {
    #[default]
    Dormant,
    Issued {
        current: InviteFinal,
        earlier: Vec<InviteFinal>,
    },
    Uncertain,
    Closed,
}

impl Wire {
    fn sending(&mut self, attempt: Option<InviteFinal>) -> Result<()> {
        match (&mut *self, attempt) {
            (Self::Closed, _) => return Err(denied()),
            (Self::Dormant, Some(current)) => {
                *self = Self::Issued {
                    current,
                    earlier: Vec::new(),
                }
            }
            (Self::Issued { current, .. }, Some(next)) if current.same_attempt(&next) => {}
            // A challenge, redirect or negotiation can only resolve its own
            // attempt. Keep those witnesses until close in case a fork answers
            // late. Bound retained evidence without changing SIP retry policy.
            (Self::Issued { current, earlier }, Some(next))
                if matches!(current.status(), Some(300..=699)) && earlier.len() < 16 =>
            {
                earlier.push(std::mem::replace(current, next));
            }
            _ => *self = Self::Uncertain,
        }
        Ok(())
    }

    fn close(&mut self, confirmed_bye: bool) -> bool {
        match std::mem::replace(self, Self::Closed) {
            Self::Dormant => true,
            Self::Issued { current, earlier } => {
                Self::resolved(current.status(), confirmed_bye)
                    && earlier
                        .iter()
                        .all(|old| matches!(old.status(), Some(300..=699)))
            }
            Self::Uncertain | Self::Closed => false,
        }
    }

    fn resolved(status: Option<u16>, confirmed_bye: bool) -> bool {
        match status {
            Some(300..=699) => true, // the refusal ACK completed
            Some(200..=299) => confirmed_bye,
            _ => false,
        }
    }
}

fn denied() -> Error {
    Error::InvalidState("SIP replacement request is no longer current".into())
}

impl Invite {
    pub(super) fn new(permit: &Arc<Permit>, destination: &str) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            permit: Arc::downgrade(permit),
            ringing: crate::invite_expiry::Ringing::new(permit.leg.pair.deadline),
            destination: destination.parse::<Uri>().map_err(|_| denied())?,
            recorded: OnceLock::new(),
            from: OnceLock::new(),
            wire: Default::default(),
            confirmed: OnceLock::new(),
            established: OnceLock::new(),
        }))
    }
    pub(super) fn close(&self, confirmed_bye: bool) -> bool {
        self.wire
            .lock()
            .is_ok_and(|mut wire| wire.close(confirmed_bye))
    }

    pub(super) fn authorize(&self, call_id: &str) -> Result<()> {
        if call_id.is_empty() {
            return Err(denied());
        }
        self.recorded.set(call_id.to_owned()).map_err(|_| denied())
    }

    pub(super) async fn capture(&self, line: &Line) -> Result<()> {
        let call = self.recorded.get().ok_or_else(denied)?;
        let from = self.from.get().ok_or_else(denied)?;
        let confirmed = line
            .context
            .confirmed_dialog(&line.connection, line.generation, call, from)
            .await
            .map_err(|_| denied())?;
        self.confirmed.set(confirmed).map_err(|_| denied())
    }

    pub(super) fn establish(&self, line: &Arc<Line>, call_id: &str) -> Result<()> {
        let permit = self.permit.upgrade().ok_or_else(denied)?;
        let root = &permit.leg.pair;
        if root.slot != line.slot
            || root.candidate != line.connection
            || permit.generation != line.issued
            || !line.current()
            || self.recorded.get().map(String::as_str) != Some(call_id)
            || self.from.get().is_none_or(String::is_empty)
            || self.confirmed.get().is_none()
            || root.prepared.get().is_none_or(|p| {
                !p.is_committed() || p.prepared_binding().generation() != line.generation
            })
        {
            return Err(denied());
        }
        self.established
            .set(Arc::downgrade(line).into())
            .map_err(|_| denied())
    }

    // The dialog may follow its Contact, which the SIP stack holds to the
    // route's networks, but cannot start another initial request or use a
    // different Call-ID or either dialog tag.
    fn in_dialog(
        &self,
        message: &Message,
        matches_remote: impl FnOnce(&str) -> bool,
    ) -> Result<()> {
        let Message::Request(request) = message else {
            return Err(denied());
        };
        let expected = self.recorded.get().ok_or_else(denied)?;
        let from = self.from.get().ok_or_else(denied)?;
        if request.method() != Method::Invite
            || request.call_id().map(|id| id.value()).as_deref() != Some(expected.as_str())
            || request
                .to()
                .and_then(|to| to.tag())
                .is_none_or(|tag| tag.is_empty() || !matches_remote(tag))
            || request.from().and_then(|from| from.tag()) != Some(from.as_str())
            || !crate::telephone_target::admits(request, &self.destination)
        {
            return Err(denied());
        }
        Ok(())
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
        if let Some(established) = self.established.get() {
            let line = established.upgrade().ok_or_else(denied)?;
            let proof = self.confirmed.get().ok_or_else(denied)?;
            self.in_dialog(scope.message, |remote| {
                proof.matches(&line.context, &line.connection, line.generation, remote)
            })?;
            return tokio::select! {
                biased;
                _=line.withdrawn()=>Err(denied()),
                result=std::future::poll_fn(|cx|{
                    if !line.active(){
                        return std::task::Poll::Ready(Err(denied()));
                    }
                    io.as_mut().poll(cx)
                })=>result,
            };
        }
        self.headers(scope.message)?;
        let permit = self.permit.upgrade().ok_or_else(denied)?;
        let pair = &permit.leg.pair;
        let mut issued = false;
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
                if lost || permit.before_invite().is_err() {
                    return std::task::Poll::Ready(Err(denied()));
                }
                if !issued {
                    self.wire.lock().map_err(|_| denied())?.sending(scope.invite_final())?;
                    issued = true;
                }
                io.as_mut().poll(cx)
            }) => result,
        }
    }
    fn initial_invite_expires(&self) -> Option<u32> {
        Some(self.ringing.stated())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_sip_core::parser::parse_message;

    #[test]
    fn closing_an_unsent_invite_is_definitive_but_a_lost_observer_is_not() {
        let mut dormant = Wire::default();
        assert!(dormant.close(false));
        assert!(dormant.sending(None).is_err());
        let mut lost = Wire::default();
        lost.sending(None).unwrap();
        assert!(!lost.close(true));
    }

    #[test]
    fn an_answer_crossing_cancel_needs_its_confirmed_bye() {
        assert!(!Wire::resolved(Some(200), false));
        assert!(Wire::resolved(Some(200), true));
        assert!(Wire::resolved(Some(487), false));
        // Neither a missing final nor a conflicting fork can be resolved
        // by a confirmed BYE on just one dialog.
        assert!(!Wire::resolved(None, false));
        assert!(!Wire::resolved(None, true));
    }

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
    fn only_the_original_established_dialog_can_update_its_contact() {
        let writer = Invite {
            permit: Weak::new(),
            ringing: crate::invite_expiry::Ringing::stating(1, tokio::time::Instant::now()),
            destination: "sip:101@example.invalid".parse().unwrap(),
            recorded: OnceLock::new(),
            from: OnceLock::new(),
            wire: Default::default(),
            confirmed: OnceLock::new(),
            established: OnceLock::new(),
        };
        let bound = |message: &Message| writer.in_dialog(message, |tag| tag == "remote");
        let update = request("INVITE", "102", "local", "alpha", ";tag=remote");
        writer.authorize("local").unwrap();
        assert!(bound(&update).is_err());
        writer
            .headers(&request("INVITE", "101", "local", "alpha", ""))
            .unwrap();
        bound(&update).unwrap();
        for changed in [
            request("INVITE", "102", "local", "alpha", ";tag=other"),
            request("INVITE", "101", "local", "beta", ";tag=remote"),
            request("INVITE", "101", "other", "alpha", ";tag=remote"),
            request("INVITE", "101", "local", "alpha", ""),
            request("CANCEL", "101", "local", "alpha", ";tag=remote"),
            request("BYE", "101", "local", "alpha", ";tag=remote"),
        ] {
            assert!(bound(&changed).is_err());
        }
        // Inside the call the answered Contact decides, on another machine too.
        let mut moved = update.clone();
        let Message::Request(ref mut inside) = moved else {
            unreachable!()
        };
        inside.uri = "sip:101@other.example.invalid:5090".parse().unwrap();
        bound(&moved).unwrap();
        // The dial itself goes nowhere else.
        let mut strayed = request("INVITE", "101", "local", "alpha", "");
        let Message::Request(ref mut dial) = strayed else {
            unreachable!()
        };
        dial.uri = "sip:101@other.example.invalid:5090".parse().unwrap();
        assert!(writer.headers(&strayed).is_err());
    }
    #[test]
    fn first_dial_and_retransmissions_keep_the_same_recorded_call_and_initial_tag() {
        let writer = Invite {
            permit: Weak::new(),
            ringing: crate::invite_expiry::Ringing::stating(1, tokio::time::Instant::now()),
            destination: "sip:101@example.invalid".parse().unwrap(),
            recorded: OnceLock::new(),
            from: OnceLock::new(),
            wire: Default::default(),
            confirmed: OnceLock::new(),
            established: OnceLock::new(),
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
