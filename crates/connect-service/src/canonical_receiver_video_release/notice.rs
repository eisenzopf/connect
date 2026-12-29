//! Operation.notice belongs to the original physical publication. It cannot
//! settle a cut, select a route or retire the previous receiver.
use super::{next_retry, DispatchError, Duration, Instant, DELIVERY_LIFETIME, RETRY_OFFSETS_MS};
use connect_orchestration::{
    typed::connection_selection::{step, Event, GuardValues, OperationNotice, State},
    Effect,
};
use std::sync::Arc;

/// The expiry is armed once for this origin. A notification never renews it.
pub(super) struct Notice<T> {
    origin: Arc<T>,
    published: Instant,
    until: Instant,
    state: OperationNotice,
}

pub(super) enum Input {
    Retry,
    Received { binding: bool },
    Expiry(Instant),
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Action {
    Repeat,
    Acknowledged,
    Expired,
}

impl<T> Notice<T> {
    pub(super) fn published(origin: &Arc<T>, published: Instant, deadline: Instant) -> Self {
        Self {
            origin: origin.clone(),
            published,
            until: deadline.min(published + DELIVERY_LIFETIME),
            state: OperationNotice::Pending,
        }
    }

    #[cfg(test)]
    pub(super) fn deadline(&self) -> Instant {
        self.until
    }

    pub(super) fn due(&self, attempt: usize) -> Instant {
        RETRY_OFFSETS_MS
            .get(attempt)
            .map_or(self.until, |&ms| self.published + Duration::from_millis(ms))
            .min(self.until)
    }

    pub(super) fn advance(&self, attempt: &mut usize, now: Instant, negotiated: bool) -> bool {
        // Keep the single expiry wake after the last negotiated send.
        // An unnegotiated receiver cannot acknowledge, so release it now.
        *attempt =
            next_retry(self.published, *attempt, now, self.until).unwrap_or(RETRY_OFFSETS_MS.len());
        *attempt < RETRY_OFFSETS_MS.len() || negotiated
    }

    /// The verification instant decides the deadline race, even if the
    /// reader does not run until the timer is also ready.
    pub(super) fn terminal(
        &mut self,
        origin: &Arc<T>,
        now: Instant,
        received: Option<Instant>,
        validate: impl FnOnce() -> (bool, bool),
    ) -> Result<Option<Action>, DispatchError> {
        if let Some(at) = received.filter(|&at| at >= self.published && at < self.until) {
            let (binding, authorized) = validate();
            return self
                .decide(origin, Input::Received { binding }, at, authorized)
                .map(Some);
        }
        if now >= self.until {
            return self
                .decide(origin, Input::Expiry(self.until), now, false)
                .map(Some);
        }
        Ok(None)
    }

    pub(super) fn decide(
        &mut self,
        origin: &Arc<T>,
        input: Input,
        now: Instant,
        authorized: bool,
    ) -> Result<Action, DispatchError> {
        // The release origin is sealed from the authenticated B-ready offer,
        // bound to one effect, cut, target generation, track set and writer.
        // A timer or receipt from a different original cannot cross slots.
        let same = Arc::ptr_eq(origin, &self.origin);
        let event = match input {
            Input::Retry => Event::NoticeRetry,
            Input::Received { .. } => Event::PublicationReceipt,
            Input::Expiry(_) => Event::NotificationExpiry,
        };
        let elapsed = |at: Instant| {
            at.saturating_duration_since(self.published)
                .as_nanos()
                .min(u64::MAX as u128) as u64
        };
        let guards = GuardValues {
            event_custody_matches_fact_custody: same,
            event_publication_matches_fact_publication: same,
            event_binding_matches_fact_binding: matches!(input, Input::Received { binding: true }),
            fact_target_authorized: authorized,
            event_timer_matches_fact_notice_timer: same
                && matches!(input, Input::Expiry(at) if at == self.until),
            event_now: Some(elapsed(now)),
            fact_notice_deadline: Some(elapsed(self.until)),
            ..Default::default()
        };
        let (next, row) = step(
            State {
                operation_notice: self.state,
                ..Default::default()
            },
            event,
            &guards,
        )
        .map_err(|_| DispatchError::Authority)?;
        let action = match (row.id, next.operation_notice, row.effects) {
            (
                "ORCH-NOTIFY/repeat-notice",
                OperationNotice::Pending,
                [Effect::NotifyOriginalPublication],
            ) => Action::Repeat,
            ("ORCH-NOTIFY/ack", OperationNotice::Acknowledged, []) => Action::Acknowledged,
            ("ORCH-NOTIFY/expire", OperationNotice::Expired, []) => Action::Expired,
            _ => return Err(DispatchError::Authority),
        };
        self.state = next.operation_notice;
        Ok(action)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_is_bound_to_one_publication_and_never_dispatches_again() {
        let (origin, other) = (Arc::new(1), Arc::new(1));
        let now = Instant::now();
        let until = now + Duration::from_millis(200);
        let mut notice = Notice::published(&origin, now, until);
        let wrong = until + Duration::from_nanos(1);
        assert!(notice
            .decide(&other, Input::Expiry(until), until, false)
            .is_err());
        assert!(notice
            .decide(&origin, Input::Expiry(wrong), wrong, false)
            .is_err());
        assert!(notice
            .decide(&origin, Input::Expiry(until), now, false)
            .is_err());
        assert!(notice.decide(&origin, Input::Retry, until, true).is_err());
        assert!(notice
            .decide(&origin, Input::Received { binding: true }, until, true)
            .is_err());
        assert_eq!(
            notice.decide(&origin, Input::Expiry(until), until, false),
            Ok(Action::Expired)
        );
        assert!(notice.decide(&origin, Input::Retry, now, true).is_err());
        assert!(notice
            .decide(&origin, Input::Expiry(until), until, false)
            .is_err());
    }

    #[test]
    fn a_receipt_cannot_cross_publications_or_outlive_authority() {
        let (origin, other) = (Arc::new(1), Arc::new(1));
        let now = Instant::now();
        let mut notice = Notice::published(&origin, now, now + Duration::from_secs(10));
        assert_eq!(notice.deadline(), now + DELIVERY_LIFETIME);
        for (peer, authorized) in [(&other, true), (&origin, false)] {
            assert!(notice.decide(peer, Input::Retry, now, authorized).is_err());
            assert!(notice
                .decide(peer, Input::Received { binding: true }, now, authorized)
                .is_err());
        }
        assert!(notice
            .decide(&origin, Input::Received { binding: false }, now, true)
            .is_err());
        assert_eq!(
            notice.decide(&origin, Input::Retry, now, true),
            Ok(Action::Repeat)
        );
        assert_eq!(
            notice.decide(&origin, Input::Received { binding: true }, now, true),
            Ok(Action::Acknowledged)
        );
        assert!(notice
            .decide(&origin, Input::Received { binding: true }, now, true)
            .is_err());
        assert!(notice.decide(&origin, Input::Retry, now, true).is_err());
    }

    #[test]
    fn a_delayed_reader_uses_the_verified_receipt_instant_and_rechecks_authority() {
        let origin = Arc::new(1);
        let now = Instant::now();
        let until = now + Duration::from_secs(1);
        let before = until - Duration::from_nanos(1);
        let late = until + Duration::from_nanos(1);
        for (receipt, expected) in [
            (Some(before), Action::Acknowledged),
            (Some(until), Action::Expired),
            (Some(late), Action::Expired),
            (None, Action::Expired),
        ] {
            let mut notice = Notice::published(&origin, now, until);
            assert_eq!(
                notice.terminal(&origin, late, receipt, || (true, true)),
                Ok(Some(expected))
            );
        }
        let mut revoked = Notice::published(&origin, now, until);
        assert!(revoked
            .terminal(&origin, late, Some(before), || (true, false))
            .is_err());
    }

    #[test]
    fn a_short_lease_ends_retries_without_extending_the_cutoff() {
        let now = Instant::now();
        let until = now + Duration::from_millis(100);
        let notice = Notice::published(&Arc::new(1), now, until);
        let mut attempt = 0;
        assert!(notice.advance(&mut attempt, now, true));
        assert_eq!(notice.due(attempt), until);
        assert_eq!(attempt, RETRY_OFFSETS_MS.len());
        let mut stock = 0;
        assert!(!notice.advance(&mut stock, now, false));
    }
}
