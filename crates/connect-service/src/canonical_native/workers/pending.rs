//! The provisional ordinary offer is selectable only during its quarantined
//! exchange. Ordinary activation and retirement race under the same lane lock.
//! Losing either race cannot affect a later offer reusing the public ID.
use super::*;
use crate::canonical_runtime::Physical;
use connect_store::RuntimeCandidate;
use std::sync::Weak;

pub(crate) struct Pending {
    pub(crate) offer: Arc<RuntimeCandidate>,
    physical: crate::back_reference::BackRef<Physical>,
}

impl Pending {
    pub(crate) fn current(&self) -> bool {
        self.offer.current()
            && self
                .physical
                .upgrade()
                .is_some_and(|p| !p.lifetime.is_cancelled())
    }
}

/// Selection is a read. Only the exact durable replacement or this original
/// worker may consume the published invocation.
pub(super) struct Provisional<T> {
    invocation: u64,
    pending: Arc<T>,
}

impl<T> Provisional<T> {
    fn withdraw(
        slot: &mut Option<Self>,
        expected: &Arc<T>,
        invocation: Option<u64>,
    ) -> Result<u64> {
        if !slot.as_ref().is_some_and(|live| {
            invocation.is_none_or(|id| id == live.invocation)
                && Arc::ptr_eq(&live.pending, expected)
        }) {
            return Err(Error::forbidden());
        }
        Ok(slot.take().ok_or_else(Error::forbidden)?.invocation)
    }
}

/// Dropped on ordinary failure. Successful negotiation must consume this
/// token before asking the Store or Core for an activation.
pub(in crate::canonical_native) struct Negotiating<'a> {
    registration: &'a Registration,
    pending: Arc<Pending>,
    released: bool,
}
impl Registration {
    pub(in crate::canonical_native) fn claimed_for_move(&self) -> bool {
        self.workers.0.lock().is_ok_and(|state| {
            state.lanes.get(&self.connection).is_some_and(|lane| {
                lane.session
                    && lane.closed
                    && lane.claimed_invocation == Some(self.invocation)
                    && lane.active.contains(&self.invocation)
            })
        })
    }

    pub(in crate::canonical_native) fn publish<'a>(
        &'a self,
        offer: Arc<RuntimeCandidate>,
        physical: &Arc<Physical>,
    ) -> Result<Negotiating<'a>> {
        let pending = Arc::new(Pending {
            offer,
            physical: Arc::downgrade(physical).into(),
        });
        let mut state = self.workers.0.lock().map_err(|_| Error::storage())?;
        let lane = state
            .lanes
            .get_mut(&self.connection)
            .ok_or_else(Error::forbidden)?;
        if lane.closed
            || lane.failed
            || lane.cancellation.is_cancelled()
            || !lane.active.contains(&self.invocation)
            || lane.provisional.is_some()
            || self.connection != pending.offer.origin().connection_id()
            || !pending.current()
        {
            return Err(Error::forbidden());
        }
        lane.provisional = Some(Provisional {
            invocation: self.invocation,
            pending: pending.clone(),
        });
        Ok(Negotiating {
            registration: self,
            pending,
            released: false,
        })
    }
}
impl Negotiating<'_> {
    fn clear(&mut self) -> Result<()> {
        let registration = self.registration;
        let mut state = registration
            .workers
            .0
            .lock()
            .map_err(|_| Error::storage())?;
        let lane = state
            .lanes
            .get_mut(&registration.connection)
            .ok_or_else(Error::forbidden)?;
        Provisional::withdraw(
            &mut lane.provisional,
            &self.pending,
            Some(registration.invocation),
        )?;
        self.released = true;
        if lane.closed || lane.failed || lane.cancellation.is_cancelled() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    pub(in crate::canonical_native) fn activate(mut self) -> Result<()> {
        self.clear()
    }
}
impl Drop for Negotiating<'_> {
    fn drop(&mut self) {
        if !self.released {
            let _ = self.clear();
        }
    }
}

impl Workers {
    pub(crate) fn pending(&self, connection: &str) -> Result<Arc<Pending>> {
        let state = self.0.lock().map_err(|_| Error::storage())?;
        let lane = state.lanes.get(connection).ok_or_else(Error::forbidden)?;
        let offer = lane.provisional.as_ref().ok_or_else(Error::forbidden)?;
        if lane.closed
            || lane.failed
            || lane.cancellation.is_cancelled()
            || !lane.active.contains(&offer.invocation)
            || !offer.pending.current()
        {
            return Err(Error::forbidden());
        }
        Ok(offer.pending.clone())
    }

    /// Synchronously consume the provisional lane in the Session read turn.
    /// Notify the original worker and join its cleanup after leaving the turn.
    pub(crate) fn claim_pending<'a>(
        &'a self,
        exact: &'a Arc<Pending>,
        withdrawn: &CancellationToken,
        stop: &'a CancellationToken,
        deadline: Instant,
    ) -> Result<impl std::future::Future<Output = Result<Retirement>> + 'a> {
        let connection = exact.offer.origin().connection_id();
        let (changed, cancel) = {
            let mut state = self.0.lock().map_err(|_| Error::storage())?;
            let lane = state
                .lanes
                .get_mut(connection)
                .ok_or_else(Error::forbidden)?;
            if lane.closed
                || lane.failed
                || lane.cancellation.is_cancelled()
                || stop.is_cancelled()
                || withdrawn.is_cancelled()
                || Instant::now() >= deadline
                || !exact.current()
                || !lane
                    .provisional
                    .as_ref()
                    .is_some_and(|p| lane.active.contains(&p.invocation))
            {
                return Err(Error::forbidden());
            }
            lane.claimed_invocation =
                Some(Provisional::withdraw(&mut lane.provisional, exact, None)?);
            lane.closed = true;
            (lane.changed.clone(), lane.cancellation.clone())
        };
        Ok(async move {
            cancel.cancel();
            self.join(connection, changed, stop, deadline).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_observed_invocation_can_win_activation_or_retirement() {
        let generation = Arc::new("candidate");
        let prior = Arc::new("candidate");
        for activation in [true, false] {
            let mut slot = Some(Provisional {
                invocation: 2,
                pending: generation.clone(),
            });
            assert!(Provisional::withdraw(&mut slot, &prior, None).is_err());
            assert!(Provisional::withdraw(&mut slot, &generation, Some(1)).is_err());
            let activate = Some(2);
            let retire = None;
            let (first, second) = if activation {
                (activate, retire)
            } else {
                (retire, activate)
            };
            assert_eq!(
                Provisional::withdraw(&mut slot, &generation, first).unwrap(),
                2
            );
            assert!(Provisional::withdraw(&mut slot, &generation, second).is_err());
        }
    }

    #[test]
    fn only_the_exact_replacement_claim_owes_a_terminal_provisional_reply() {
        let workers = Workers::default();
        let stop = CancellationToken::new();
        let registration = workers
            .register_session("provisional", 4, &stop)
            .unwrap()
            .unwrap();
        let sibling = workers
            .register_session("sibling", 4, &stop)
            .unwrap()
            .unwrap();
        let mark = |claim| {
            let mut state = workers.0.lock().unwrap();
            let lane = state.lanes.get_mut("provisional").unwrap();
            lane.closed = true;
            lane.claimed_invocation = claim;
        };
        registration.cancellation().cancel();
        assert!(!registration.claimed_for_move());
        mark(None);
        assert!(!registration.claimed_for_move());
        mark(Some(sibling.invocation));
        assert!(!registration.claimed_for_move());
        mark(Some(registration.invocation));
        assert!(registration.claimed_for_move());
        assert!(!sibling.claimed_for_move());
        registration.complete();
        sibling.complete();
    }
}
