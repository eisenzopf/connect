//! What the new device carries when the person who stays is on a called phone.
//! The phone has no programme of its own: both directions with it, and the
//! device's right to send to it, are the installed SIP rights of this cut.
//! Everybody else on a device comes along as in an ordinary move.
use super::*;

pub(super) struct BesidePhone {
    replaced: ConnectionId,
    others: Vec<Arc<Carried>>,
    sip: super::super::sip_installed::RetainedProgramme,
    publication: PeerCutPublication,
    view: Arc<RouteView>,
    attempt: CutAttempt,
    turn: Turn,
}

/// Whose turn it is to decide about the sound with the phone.
#[derive(Default)]
struct Turn {
    saved: Arc<std::sync::atomic::AtomicBool>,
    /// The ordinary route has taken over what the phone hears, and what the
    /// device hears of the phone. Neither direction ever comes back here.
    released: [std::sync::atomic::AtomicBool; 2],
}

impl Turn {
    /// The switch gave both directions to the exact devices and sign-in of that
    /// moment. Once the move is saved and the ordinary route carries a
    /// direction, that route decides alone, also about a later sign-in. A
    /// refusal by the switch never leads to the ordinary route.
    fn decide<T>(
        &self,
        speaks: bool,
        ordinary: impl Fn() -> Option<ControlResult<T>>,
        switch: impl FnOnce() -> Option<ControlResult<T>>,
    ) -> Option<ControlResult<T>> {
        let released = &self.released[usize::from(speaks)];
        if released.load(Ordering::Acquire) {
            return ordinary();
        }
        if self.saved.load(Ordering::Acquire) {
            if let Some(Ok(lease)) = ordinary() {
                released.store(true, Ordering::Release);
                return Some(Ok(lease));
            }
        }
        switch()
    }
}

/// The ordinary answer for the same packet.
pub(in crate::canonical_media) type Ordinary<'a> =
    &'a dyn Fn() -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>>;

impl BesidePhone {
    pub(super) fn published(&self) -> bool {
        self.publication.is_published()
    }

    pub(super) fn pending(&self) -> bool {
        !self.published() && self.view.cut_pending(&self.attempt)
    }

    pub(super) fn others(&self) -> &[Arc<Carried>] {
        &self.others
    }

    pub(super) fn with_phone(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        ordinary: Ordinary<'_>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let speaks = self.sip.concerns(scope)?;
        self.turn.decide(speaks, ordinary, || {
            self.sip.admit(scope, transport, binding)
        })
    }

    /// No answer means that the ordinary route decides.
    pub(super) fn admit(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        match &scope.purpose {
            MediaPurpose::Publish => match self.sip.publish(scope, transport, binding) {
                Ok(lease) => Some(Ok(lease)),
                // The phone may be gone while others in the call remain.
                Err(_) if self.turn.saved.load(Ordering::Acquire) => None,
                Err(error) => Some(Err(error)),
            },
            MediaPurpose::Receive { source } if source.connection == self.replaced => {
                Some(Err(StreamControlError::Authority))
            }
            MediaPurpose::Receive { source } => {
                carried(&self.others, scope, source, transport, binding)
            }
            MediaPurpose::Control => None,
        }
    }
}

impl Pair {
    pub(super) fn stage_beside_phone(
        root: &owner_move::NativeMove,
        attempt: &CutAttempt,
        successor: &Successor,
        line: sip_installed::Successor<'_>,
        principal: &AuthenticatedPrincipal,
        routes: &Arc<Routes>,
        (edges, others): (&[SelectedRtpEdge], &[SelectedRtpEdge]),
        ports: &[SelectedRtpPort],
        owner_of: impl Fn(&ConnectionId) -> ControlResult<MediaOwner>,
        entry_of: impl Fn(&ConnectionId) -> ControlResult<Arc<Connection>>,
    ) -> ControlResult<Self> {
        let denied = || StreamControlError::Authority;
        let phone = root.sip.as_ref().ok_or_else(denied)?;
        let sends = |edge: &&SelectedRtpEdge| edge.source.connection == root.candidate;
        // One direction each way, and Core names the device's port itself.
        if edges.len() != 2
            || edges.iter().filter(sends).count() != 1
            || !edges.iter().filter(sends).all(|edge| {
                ports.iter().any(|port| {
                    port.connection == root.candidate
                        && port.matches(edge.source.transport, &edge.source.binding)
                })
            })
        {
            return Err(denied());
        }
        let publication = PeerCutPublication::default();
        let view = root.source.owner_view.get().ok_or_else(denied)?.clone();
        let mut owner = owner_of(&root.candidate)?;
        owner.may_route_source = true;
        let programme = Arc::new(BesidePhone {
            replaced: ConnectionId::from_string(root.source.origin.runtime_connection_id()),
            others: Self::carry(
                root,
                attempt,
                successor,
                &publication,
                principal,
                others,
                ports,
                &owner_of,
                &entry_of,
            )?,
            sip: phone.stage(&root.source, line, &owner, edges, publication.clone())?,
            publication: publication.clone(),
            view,
            attempt: attempt.clone(),
            turn: Turn {
                saved: root.edges.others().saved(),
                ..Turn::default()
            },
        });
        routes.prepare_beside_phone(programme.clone())?;
        Ok(Self {
            publication,
            private: None,
            programs: Vec::new(),
            beside_phone: Some((routes.clone(), programme)),
        })
    }
}

impl Routes {
    fn prepare_beside_phone(&self, programme: Arc<BesidePhone>) -> ControlResult<()> {
        let mut slots = self.0.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => StreamControlError::MetadataBusy,
            std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
        })?;
        // This device is new. Only a refused earlier attempt may be here.
        if slots.active.is_some()
            || slots.prepared.is_some()
            || slots.beside_phone.as_ref().is_some_and(|p| p.published())
        {
            return Err(StreamControlError::Authority);
        }
        slots.beside_phone = Some(programme);
        Ok(())
    }

    pub(super) fn withdraw_beside_phone(&self, programme: &Arc<BesidePhone>) {
        if let Ok(mut slots) = self.0.lock() {
            if slots
                .beside_phone
                .as_ref()
                .is_some_and(|p| Arc::ptr_eq(p, programme))
            {
                slots.beside_phone = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[derive(Debug, PartialEq)]
    enum By {
        Ordinary,
        Switch,
    }

    /// Who answers, when the ordinary route and the switch would (true) or
    /// would not (false) let the packet through.
    fn answer(turn: &Turn, speaks: bool, ordinary: bool, switch: bool) -> (Option<By>, bool) {
        let asked = Cell::new(false);
        let gives = |by, yes: bool| Some(yes.then_some(by).ok_or(StreamControlError::Authority));
        let answer = turn.decide(
            speaks,
            || {
                asked.set(true);
                gives(By::Ordinary, ordinary)
            },
            || gives(By::Switch, switch),
        );
        (answer.and_then(Result::ok), asked.get())
    }

    #[test]
    fn the_ordinary_route_is_not_asked_before_the_move_is_saved() {
        let turn = Turn::default();
        for speaks in [false, true] {
            assert_eq!(answer(&turn, speaks, true, true), (Some(By::Switch), false));
            // A refusal by the switch stays one.
            assert_eq!(answer(&turn, speaks, true, false), (None, false));
        }
    }

    #[test]
    fn each_direction_goes_over_once_when_the_ordinary_route_carries_it() {
        let turn = Turn::default();
        turn.saved.store(true, Ordering::Release);
        // Saved, but the ordinary route does not carry it yet.
        assert_eq!(answer(&turn, true, false, true), (Some(By::Switch), true));
        assert_eq!(answer(&turn, true, true, true), (Some(By::Ordinary), true));
        // It never comes back, also when the ordinary route refuses later.
        assert_eq!(answer(&turn, true, false, true), (None, true));
        // The other direction goes over by itself.
        assert_eq!(answer(&turn, false, false, true), (Some(By::Switch), true));
    }
}
