//! The Session can reissue one exact selected direction. Neither a role nor
//! an endpoint name can restore a detached, fenced or unrelated attachment.
use connect_session_runtime::{
    AttachmentState, ConnectionId, DirectedEdgeWitness, DirectionObservation, Edge, Session,
    TrackId,
};

#[derive(Clone, Copy)]
pub(super) struct End<'a> {
    pub id: &'a ConnectionId,
    pub generation: u64,
    pub participant: &'a str,
    pub epoch: u64,
}

impl End<'_> {
    fn exact(self, session: &Session) -> bool {
        session.attachment(self.id).is_some_and(|a| {
            a.state == AttachmentState::Active
                && a.generation == self.generation
                && a.participant.as_str() == self.participant
                && a.membership_epoch == self.epoch
        })
    }
}

pub(super) fn issue(
    session: &mut Session,
    [source, receiver]: [End<'_>; 2],
    track: &TrackId,
    topology: u64,
    observed: &DirectionObservation,
    role: &str,
    selected: impl FnOnce() -> bool,
) -> Option<DirectedEdgeWitness> {
    let edge = Edge {
        source: source.id.clone(),
        receiver: receiver.id.clone(),
        track: track.clone(),
    };
    if !connect_protocol::session_control::role_permits_rtp_source(role)
        || track.as_str() != "audio"
        || session.topology_revision() != topology
        || !session.direction_unchanged(observed, &edge)
        || !source.exact(session)
        || !receiver.exact(session)
        || !selected()
    {
        return None;
    }
    session.subscribe(edge).ok()?;
    session.directed_witness(source.id, receiver.id, track)
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_session_runtime::ParticipantId;

    #[test]
    fn demotion_keeps_the_return_direction_and_reissue_cannot_revive_old_packets() {
        let mut session = Session::new(4);
        let phone = ConnectionId::new("phone").unwrap();
        let retained = ConnectionId::new("retained").unwrap();
        let track = TrackId::new("audio").unwrap();
        let member = ParticipantId::new("alice").unwrap();
        let other = ParticipantId::new("bob").unwrap();
        for (id, epoch) in [(&member, 4), (&other, 7)] {
            session.permit_for_test(
                id,
                Some(connect_session_runtime::Permit {
                    epoch,
                    may_send: true,
                    may_receive: true,
                }),
            );
        }
        let a = End {
            id: &phone,
            generation: session.attach(phone.clone(), member.clone()).unwrap(),
            participant: "alice",
            epoch: 4,
        };
        let b = End {
            id: &retained,
            generation: session.attach(retained.clone(), other).unwrap(),
            participant: "bob",
            epoch: 7,
        };
        let observe = |session: &mut Session, from: End<'_>, to: End<'_>| {
            session
                .observe_direction(Edge {
                    source: from.id.clone(),
                    receiver: to.id.clone(),
                    track: track.clone(),
                })
                .unwrap()
        };
        session.project_topology("conversation", 10).unwrap();
        let routes = observe(&mut session, a, b);
        let old = issue(&mut session, [a, b], &track, 10, &routes, "speaker", || {
            true
        })
        .unwrap();
        drop(routes);
        let routes = observe(&mut session, b, a);
        let receive = issue(&mut session, [b, a], &track, 10, &routes, "speaker", || {
            true
        })
        .unwrap();
        drop(routes);
        let routes = observe(&mut session, b, a);
        session.restrict_observer(&member).unwrap();
        assert!(!old.current() && receive.current());
        session.project_topology("conversation", 11).unwrap();
        assert!(session.direction_unchanged(
            &routes,
            &Edge {
                source: retained.clone(),
                receiver: phone.clone(),
                track: track.clone()
            }
        ));
        drop(routes);
        let routes = observe(&mut session, a, b);
        assert!(issue(
            &mut session,
            [a, b],
            &track,
            11,
            &routes,
            "observer",
            || { true }
        )
        .is_none());
        assert!(
            issue(&mut session, [a, b], &track, 10, &routes, "speaker", || {
                true
            })
            .is_none()
        );
        assert!(
            issue(&mut session, [a, b], &track, 11, &routes, "speaker", || {
                false
            })
            .is_none()
        );
        for index in [0, 1] {
            for field in [0, 1, 2] {
                let mut ends = [a, b];
                match field {
                    0 => ends[index].generation += 1,
                    1 => ends[index].participant = "foreign",
                    _ => ends[index].epoch += 1,
                }
                assert!(
                    issue(&mut session, ends, &track, 11, &routes, "speaker", || true).is_none()
                );
            }
        }
        assert!(session.directed_audio_witness(&phone, &retained).is_none());
        let fresh = issue(&mut session, [a, b], &track, 11, &routes, "speaker", || {
            true
        })
        .unwrap();
        assert!(fresh.current() && !old.current() && receive.current());
        assert_ne!(fresh.generation(), old.generation());
        session.restrict_observer(&member).unwrap();
        assert!(!fresh.current() && receive.current());
        // A concurrent removal of the reverse programme must also
        // defeat a selection read before that withdrawal.
        drop(routes);
        let routes = observe(&mut session, b, a);
        session.set_programme(&phone, &[]).unwrap();
        assert!(!receive.current());
        assert!(
            issue(&mut session, [b, a], &track, 11, &routes, "speaker", || {
                true
            })
            .is_none()
        );
        assert!(session.directed_audio_witness(&retained, &phone).is_none());
        drop(routes);
        let routes = observe(&mut session, b, a);
        let receive = issue(&mut session, [b, a], &track, 11, &routes, "speaker", || {
            true
        })
        .unwrap();
        assert!(receive.current());
        // While preparing the forward direction an unrelated reverse
        // withdrawal must neither strand it nor bring back a former grant.
        drop(routes);
        let routes = observe(&mut session, a, b);
        let scene = session.route_generation();
        session.set_programme(&phone, &[]).unwrap();
        assert_ne!(scene, session.route_generation());
        let promoted = issue(&mut session, [a, b], &track, 11, &routes, "speaker", || {
            true
        })
        .unwrap();
        assert!(promoted.current() && !fresh.current() && !old.current() && !receive.current());
        // Model the instant between the final current() check and installing
        // a pointer. Withdrawal must veto even a subsequent late read of it.
        session.set_programme(&retained, &[]).unwrap();
        let late = arc_swap::ArcSwapOption::empty();
        late.store(Some(std::sync::Arc::new(promoted)));
        assert!(!late.load_full().unwrap().current());
        drop(routes);
        let routes = observe(&mut session, b, a);
        let receive = issue(&mut session, [b, a], &track, 11, &routes, "speaker", || {
            true
        })
        .unwrap();
        assert!(receive.current());
        session.fence_connection(&retained);
        drop(routes);
        let routes = observe(&mut session, a, b);
        assert!(
            issue(&mut session, [a, b], &track, 11, &routes, "speaker", || {
                true
            })
            .is_none()
        );
        assert!(!receive.current());
    }
}
