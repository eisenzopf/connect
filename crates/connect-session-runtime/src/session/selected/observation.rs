//! One serial role projection may be checking a physical selection outside
//! the owner. A direction can be absent after demotion. Checking just its
//! absence twice would miss an intervening add followed by withdrawal.
use super::*;

/// A scoped observation, never a subscription or a packet grant. Its weak
/// registration expires on drop without a timer, owner callback or tombstone.
pub struct DirectionObservation {
    edge: Arc<Edge>,
    version: Option<u64>,
}

impl Session {
    /// Called under the host's per-Session role coordinator. A second
    /// observer cannot displace one still awaiting its physical selection.
    pub fn observe_direction(&mut self, edge: Edge) -> Result<DirectionObservation, MoveError> {
        if self.observing.strong_count() != 0 {
            return Err(MoveError::Busy);
        }
        let version = self.edges.get(&edge).map(|v| v.number);
        let edge = Arc::new(edge);
        self.observing = Arc::downgrade(&edge);
        Ok(DirectionObservation { edge, version })
    }

    /// Confirm one external selection in the same owner turn as publication.
    /// The final check may veto the tentative subscription. Only a new edge
    /// from this turn is removed. A pre-existing edge keeps its exact lease.
    pub fn confirm_direction(
        &mut self,
        read: &DirectionObservation,
        selected: impl FnOnce(&DirectedEdgeWitness) -> bool,
    ) -> Option<DirectedEdgeWitness> {
        let edge = &*read.edge;
        if !self.direction_unchanged(read, edge) {
            return None;
        }
        let added = self.subscribe(edge.clone()).ok()?;
        let witness = self
            .directed_witness(&edge.source, &edge.receiver, &edge.track)
            .filter(selected);
        if added && witness.is_none() {
            self.remove_edge(edge);
            // No withdrawal occurred. Preserve this observation for its
            // caller until drop, exactly as before the tentative insertion.
            self.observing = Arc::downgrade(&read.edge);
        }
        witness
    }

    /// A replacement, removal and restoration, or an explicit withdrawal
    /// even while absent must invalidate the observation. Unrelated routes
    /// can change without preventing this direction from being reconsidered.
    pub fn direction_unchanged(&self, read: &DirectionObservation, edge: &Edge) -> bool {
        self.observing.ptr_eq(&Arc::downgrade(&read.edge))
            && &*read.edge == edge
            && self.edges.get(edge).map(|v| v.number) == read.version
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Session, Edge) {
        let mut s = Session::new(4);
        let mut attach = |id| {
            let participant = ParticipantId::new(id).unwrap();
            let connection = ConnectionId::new(id).unwrap();
            s.permit(
                &participant,
                Some(crate::Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
            s.attach(connection.clone(), participant).unwrap();
            connection
        };
        let edge = Edge {
            source: attach("a"),
            receiver: attach("b"),
            track: TrackId::new("audio").unwrap(),
        };
        (s, edge)
    }

    #[test]
    fn a_pending_direction_allows_other_routes_but_never_another_session_or_observer() {
        let (mut s, edge) = fixture();
        let (foreign, _) = fixture();
        let reverse = Edge {
            source: edge.receiver.clone(),
            receiver: edge.source.clone(),
            track: edge.track.clone(),
        };
        for present in [false, true] {
            if present {
                s.subscribe(edge.clone()).unwrap();
            }
            let observation = s.observe_direction(edge.clone()).unwrap();
            assert!(!foreign.direction_unchanged(&observation, &edge));
            assert!(!s.direction_unchanged(&observation, &reverse));
            assert!(matches!(
                s.observe_direction(reverse.clone()),
                Err(MoveError::Busy)
            ));
            let before = s.route_generation();
            s.subscribe(reverse.clone()).unwrap();
            s.set_programme(&reverse.receiver, &[]).unwrap();
            assert_ne!(s.route_generation(), before);
            assert!(s.direction_unchanged(&observation, &edge));
        }
    }

    #[test]
    fn failed_confirmation_restores_absence_or_keeps_the_prior_generation() {
        for existing in [false, true] {
            let (mut s, edge) = fixture();
            if existing {
                s.subscribe(edge.clone()).unwrap();
            }
            let current = |s: &Session| s.directed_audio_witness(&edge.source, &edge.receiver);
            let before = current(&s);
            let read = s.observe_direction(edge.clone()).unwrap();
            let mut checked = false;
            assert!(s
                .confirm_direction(&read, |_| {
                    checked = true;
                    false
                })
                .is_none());
            assert!(checked);
            assert_eq!(
                current(&s).map(|w| w.generation()),
                before.as_ref().map(|w| w.generation())
            );
            assert!(before.is_none_or(|w| w.current()));
            assert!(s.direction_unchanged(&read, &edge));
            drop(read);
            let next = s.observe_direction(edge.clone()).unwrap();
            let grant = s.confirm_direction(&next, |_| true).unwrap();
            assert!(grant.current());
            assert_eq!(current(&s).unwrap().generation(), grant.generation());
        }
    }

    #[test]
    fn removal_and_restoration_defeat_an_earlier_selection_even_when_initially_absent() {
        let (mut s, edge) = fixture();
        let absent = s.observe_direction(edge.clone()).unwrap();
        assert!(s.direction_unchanged(&absent, &edge));
        s.set_programme(&edge.receiver, &[]).unwrap();
        assert!(!s.direction_unchanged(&absent, &edge));
        let absent = s.observe_direction(edge.clone()).unwrap();
        s.subscribe(edge.clone()).unwrap();
        s.restrict_observer(&ParticipantId::new("a").unwrap())
            .unwrap();
        assert!(s
            .directed_audio_generation(&edge.source, &edge.receiver)
            .is_none());
        assert!(!s.direction_unchanged(&absent, &edge));
        s.subscribe(edge.clone()).unwrap();
        let present = s.observe_direction(edge.clone()).unwrap();
        s.set_programme(&edge.receiver, &[]).unwrap();
        s.subscribe(edge.clone()).unwrap();
        assert!(!s.direction_unchanged(&present, &edge));
        let restored = s.observe_direction(edge.clone()).unwrap();
        assert!(s.direction_unchanged(&restored, &edge));
    }
}
