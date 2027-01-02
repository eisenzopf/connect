//! Who decides about a packet after a move: the switch refuses it, or its
//! ordinary route does. Each exit of `admit_installed` that needs no live
//! device has its rows here. No direction in this file is current, so nothing
//! is ever admitted. The directions that a switch does admit are heard, and
//! end, in the server's calls.
use super::*;
use crate::canonical_media::test_owner::{owner, principal};
use rvoip_core::{
    ids::{ConversationId, StreamId},
    staged_streams::{
        MediaPortCleanup, PortPreparation, StagedMediaAdapter, StreamController,
        StreamHandleAllocator,
    },
    stream_lifecycle::{DesiredStream, StreamDirection},
};
use tokio_util::sync::CancellationToken;

/// One person moved from the old device to the new one, beside the kept one.
/// The third is somebody else in the call.
const OLD: &str = "old";
const NEW: &str = "new";
const KEPT: &str = "kept";
const THIRD: &str = "third";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    Refused,
    /// No answer here: the ordinary route decides with all its own checks.
    Ordinary,
    /// The live selection of the camera decides.
    Camera,
}
use Answer::{Camera, Ordinary as Route, Refused};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Asks {
    ToSend,
    ToHear(&'static str),
}
use Asks::{ToHear, ToSend};

struct Allows(MediaOwner);
impl MediaAuthorityLease for Allows {
    fn authority(&self) -> &MediaOwner {
        &self.0
    }
}
struct Always(MediaOwner);
impl MediaPolicy for Always {
    fn current(&self, _: &MediaScope<'_>) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        Ok(Box::new(Allows(self.0.clone())))
    }
}
struct Nothing;
#[async_trait::async_trait]
impl MediaPortCleanup for Nothing {
    async fn close(&self) -> ControlResult<()> {
        Ok(())
    }
}
#[async_trait::async_trait]
impl StagedMediaAdapter for Nothing {
    async fn prepare(
        &self,
        ports: Vec<PortPreparation>,
        _: tokio::time::Instant,
        _: CancellationToken,
    ) -> ControlResult<()> {
        for p in ports.into_iter().filter(|p| p.is_new) {
            p.port.install_cleanup(Arc::new(Nothing))?;
            let format = p.port.binding().negotiated.format.clone();
            p.port.observe_ready(&format, true, true, Some(0))?;
        }
        Ok(())
    }
}

fn member(name: &str) -> MediaOwner {
    owner(
        name,
        &ConversationId::from_string("room"),
        &SessionId::from_string("call"),
        &ConnectionId::from_string(name),
    )
}

/// The voice of one device, as Core names it.
async fn voice(name: &str) -> (Arc<StreamController>, SelectedRtpPort) {
    let controller = StreamController::new(
        ConversationId::from_string("room"),
        SessionId::from_string("call"),
        ConnectionId::from_string(name),
        principal(name),
        Arc::new(Always(member(name))),
        Arc::new(Nothing),
        Arc::new(StreamHandleAllocator::default()),
        2,
    )
    .unwrap();
    let voice = DesiredStream {
        logical_id: StreamId::from_string("audio"),
        medium: Medium::Audio,
        direction: StreamDirection::Both,
    };
    controller
        .change(
            controller.revision(),
            &[voice],
            &BTreeSet::new(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let port = controller.try_selected_rtp_publishers().unwrap().remove(0);
    (controller, port)
}

/// A direction that was selected and is no longer current.
fn direction(session: &Session, from: &str, to: &str) -> Arc<Direction> {
    let successor = Successor::Telephone(Default::default());
    Arc::new(Direction {
        credential: credential::Binding::for_route(&successor),
        private: None,
        publication: PeerCutPublication::default(),
        attempt: CutAttempt {
            original: connect_session_runtime::OriginalId::new("move").unwrap(),
            route_generation: 7,
            sequence: 1,
        },
        view: session.route_view(),
        from: AttachmentId::new(from).unwrap(),
        to: AttachmentId::new(to).unwrap(),
        track: TrackId::new("audio").unwrap(),
        granted: OnceLock::new(),
        source_role: None,
        telephone_role: None,
        retained: Default::default(),
        successor,
        expires: chrono::Utc::now() + chrono::Duration::minutes(5),
        next: Default::default(),
    })
}

/// What has happened since the switch.
#[derive(Clone, Copy, Debug, Default)]
struct Since {
    saved: bool,
    /// One of the two signed in anew.
    renewed: bool,
    /// The device at the other end is gone for good.
    ended: bool,
    /// The kept person never chose the sound and the picture of the mover.
    unchosen: bool,
    /// This kind of move takes nobody else along.
    alone: bool,
}

struct Call {
    session: Session,
    voices: Vec<(&'static str, Arc<StreamController>, SelectedRtpPort)>,
}

impl Call {
    async fn new() -> Self {
        let mut voices = Vec::new();
        for name in [OLD, NEW, KEPT, THIRD] {
            let (controller, port) = voice(name).await;
            voices.push((name, controller, port));
        }
        let session = Session::new(4);
        Self { session, voices }
    }

    fn port(&self, of: &str) -> &SelectedRtpPort {
        &self.voices.iter().find(|(name, ..)| *name == of).unwrap().2
    }

    /// The programme that the switch installed on the new or the kept device.
    fn programme(&self, on: &str, since: Since) -> Program {
        let other = if on == NEW { KEPT } else { NEW };
        let saved = Arc::new(std::sync::atomic::AtomicBool::new(since.saved));
        let gone = Arc::new(PhysicalRetirement::default());
        if since.ended {
            gone.detach();
        }
        let carried = |from: &str, to: &str| {
            Arc::new(Carried {
                principal: principal(to),
                receiver: member(to),
                source: member(from),
                edge: SelectedRtpEdge {
                    target: self.port(to).clone(),
                    source: self.port(from).clone(),
                },
                epoch: direction(&self.session, from, to),
                saved: saved.clone(),
            })
        };
        Program {
            replaced: (!since.alone).then(|| ConnectionId::from_string(OLD)),
            ending: Some(Ending {
                peer: Peer::Native(gone),
                before: ConnectionId::from_string(OLD),
                saved: saved.clone(),
            }),
            unchosen: if since.unchosen && on == KEPT {
                vec![Medium::Audio, Medium::Video]
            } else {
                Vec::new()
            },
            others: if on == NEW && !since.alone {
                vec![carried(NEW, THIRD), carried(THIRD, NEW)]
            } else {
                Vec::new()
            },
            sip: None,
            principal: principal(on),
            owner: member(on),
            peer: member(other),
            incoming: vec![SelectedRtpEdge {
                target: self.port(on).clone(),
                source: self.port(other).clone(),
            }],
            outgoing: vec![self.port(on).clone()],
            epoch: Tracks {
                audio: direction(&self.session, other, on),
                renewed: None,
                video: None,
            },
            send: if since.unchosen && on == NEW {
                OnceLock::new()
            } else {
                OnceLock::from(Tracks {
                    audio: direction(&self.session, on, other),
                    renewed: None,
                    video: None,
                })
            },
            signed: Some(Signed {
                replaced: ConnectionId::from_string(OLD),
                renewed: [Arc::new(since.renewed.into()), Default::default()],
                saved,
            }),
        }
    }

    fn ask(&self, routes: &Routes, on: &str, medium: Medium, asks: Asks) -> Answer {
        let port = self.port(on);
        let mut binding = port.binding.clone();
        binding.negotiated.requested.medium = medium;
        let source = match asks {
            ToSend => None,
            ToHear(from) => {
                let (from, port) = (member(from), self.port(from));
                Some(MediaSource {
                    conversation: from.member.conversation().clone(),
                    session: from.presence.session().clone(),
                    connection: from.connection.connection().clone(),
                    participant: from.member.participant().clone(),
                    membership_epoch: from.member.epoch(),
                    connection_generation: from.connection.generation(),
                    logical_id: port.binding.negotiated.requested.logical_id.clone(),
                    transport_id: port.binding.transport_id.clone(),
                    stream_generation: port.binding.generation,
                })
            }
        };
        let (me, credential) = (member(on), principal(on));
        let scope = MediaScope {
            conversation: me.member.conversation(),
            session: me.presence.session(),
            connection: me.connection.connection(),
            principal: &credential,
            purpose: match &source {
                None => MediaPurpose::Publish,
                Some(source) => MediaPurpose::Receive { source },
            },
            paused: None,
        };
        let camera = std::cell::Cell::new(false);
        let answer = routes.admit_installed(&scope, port.transport, &binding, &|| None, || {
            camera.set(true);
            Err(StreamControlError::Authority)
        });
        match answer {
            _ if camera.get() => Camera,
            None => Route,
            Some(Err(_)) => Refused,
            Some(Ok(_)) => panic!("no direction here is current"),
        }
    }
}

const NOW: Since = Since {
    saved: false,
    renewed: false,
    ended: false,
    unchosen: false,
    alone: false,
};
const SAVED: Since = Since { saved: true, ..NOW };
const RENEWED: Since = Since {
    renewed: true,
    ..NOW
};
const BOTH: Since = Since {
    renewed: true,
    ..SAVED
};
const ENDED: Since = Since {
    ended: true,
    ..SAVED
};

/// (since the switch, on this device, asked about, the answers for sending, for
/// the other person of the switch, and for somebody else). The old device is
/// not in the table: every row refuses it.
type Row = (Since, &'static str, Medium, [Answer; 3]);

#[tokio::test]
async fn every_exit_after_a_move_keeps_the_devices_from_the_past_out() {
    use Medium::{Audio, Video};
    let call = Call::new().await;
    let unchosen = |since| Since {
        unchosen: true,
        ..since
    };
    let alone = |since| Since {
        alone: true,
        ..since
    };
    let rows: Vec<Row> = vec![
        // The switch decides between its two people. A lost direction, and a
        // renewed sign-in before the move is saved, are refusals.
        (NOW, KEPT, Audio, [Refused, Refused, Route]),
        (NOW, NEW, Audio, [Refused, Refused, Route]),
        (SAVED, KEPT, Audio, [Refused, Refused, Route]),
        (SAVED, NEW, Audio, [Refused, Refused, Route]),
        (RENEWED, KEPT, Audio, [Refused, Refused, Route]),
        (RENEWED, NEW, Audio, [Refused, Refused, Route]),
        (RENEWED, KEPT, Video, [Refused, Refused, Route]),
        (RENEWED, NEW, Video, [Refused, Refused, Route]),
        // Saved and signed in anew: over to the ordinary route.
        (BOTH, KEPT, Audio, [Route, Route, Route]),
        (BOTH, NEW, Audio, [Route, Route, Route]),
        (BOTH, KEPT, Video, [Camera, Camera, Route]),
        (BOTH, NEW, Video, [Camera, Camera, Route]),
        // The kept person never chose the mover. A later choice of theirs is
        // their own. The new device sends to those who came along, and to
        // nobody while none of them has a current direction.
        (unchosen(NOW), KEPT, Audio, [Refused, Route, Route]),
        (unchosen(RENEWED), KEPT, Audio, [Refused, Route, Route]),
        (unchosen(BOTH), KEPT, Audio, [Route, Route, Route]),
        (unchosen(BOTH), KEPT, Video, [Camera, Route, Route]),
        (unchosen(NOW), NEW, Audio, [Refused, Refused, Route]),
        (unchosen(RENEWED), NEW, Audio, [Refused, Refused, Route]),
        (unchosen(SAVED), NEW, Audio, [Route, Refused, Route]),
        (unchosen(BOTH), NEW, Audio, [Route, Route, Route]),
        // The other device ended. It is from the past as well now.
        (ENDED, KEPT, Audio, [Route, Refused, Route]),
        (ENDED, NEW, Audio, [Route, Refused, Route]),
        (ENDED, KEPT, Video, [Route, Refused, Route]),
        (unchosen(ENDED), KEPT, Audio, [Route, Refused, Route]),
        (
            Since {
                ended: true,
                ..BOTH
            },
            KEPT,
            Audio,
            [Route, Refused, Route],
        ),
        // A move that takes nobody along decides about everybody.
        (alone(NOW), KEPT, Audio, [Refused, Refused, Refused]),
        (alone(RENEWED), KEPT, Audio, [Refused, Refused, Refused]),
        (alone(BOTH), KEPT, Audio, [Route, Route, Route]),
        (alone(ENDED), KEPT, Audio, [Route, Refused, Route]),
    ];
    for (since, on, medium, expected) in rows {
        let other = if on == NEW { KEPT } else { NEW };
        let routes = Routes(Published::new(Slots {
            active: Some(Arc::new(call.programme(on, since))),
            ..Slots::default()
        }));
        let asked = [ToSend, ToHear(other), ToHear(THIRD)];
        let answers = asked.map(|asks| call.ask(&routes, on, medium, asks));
        assert_eq!(answers, expected, "{since:?} on {on}, {medium:?}");
        let old = call.ask(&routes, on, medium, ToHear(OLD));
        assert_eq!(
            old, Refused,
            "{since:?} on {on}, {medium:?}: the old device"
        );
    }
    // Without a switch nothing here answers.
    let answer = call.ask(&Routes::default(), KEPT, Audio, ToHear(OLD));
    assert_eq!(answer, Route);
}

#[tokio::test]
async fn only_the_staged_public_video_edge_can_wait_for_the_peer_cut() {
    use rvoip_core_traits::peer_switch::PeerRouteGuardSet;

    // Exercise classification only. Reuse the exact selected binding IDs,
    // distinguishing WebRTC's public B from its private preview A.
    let call = Call::new().await;
    let mut program = call.programme(NEW, NOW);
    let mut video = direction(&call.session, KEPT, NEW);
    let epoch = Arc::get_mut(&mut video).unwrap();
    epoch.track = TrackId::new("video").unwrap();
    epoch.publication = program.epoch.audio.publication.clone();
    let publication = epoch.publication.clone();
    program.epoch.video = Some(video);
    let edge = &mut program.incoming[0];
    edge.target.transport = Transport::WebRtc;
    for (port, id) in [(&mut edge.target, "public-b"), (&mut edge.source, "camera")] {
        port.binding.negotiated.requested.medium = Medium::Video;
        port.binding.negotiated.requested.logical_id = StreamId::from_string(id);
    }
    let binding = edge.target.binding.clone();
    let source = MediaSource {
        conversation: program.peer.member.conversation().clone(),
        session: program.peer.presence.session().clone(),
        connection: program.peer.connection.connection().clone(),
        participant: program.peer.member.participant().clone(),
        membership_epoch: program.peer.member.epoch(),
        connection_generation: program.peer.connection.generation(),
        logical_id: edge.source.binding.negotiated.requested.logical_id.clone(),
        transport_id: edge.source.binding.transport_id.clone(),
        stream_generation: edge.source.binding.generation,
    };
    let program = Arc::new(program);
    let scope = MediaScope {
        conversation: program.owner.member.conversation(),
        session: program.owner.presence.session(),
        connection: program.owner.connection.connection(),
        principal: &program.principal,
        purpose: MediaPurpose::Receive { source: &source },
        paused: None,
    };
    let rtc = Transport::WebRtc;
    let classify = |scope: &MediaScope<'_>, transport, binding: &ReadyMediaBinding| {
        program.pending_video_refusal(scope, transport, binding, |_| true)
    };
    assert!(matches!(
        classify(&scope, rtc, &binding),
        Some(StreamControlError::NotReady)
    ));
    let mut preview = binding.clone();
    preview.negotiated.requested.logical_id = StreamId::from_string("private-a");
    assert!(classify(&scope, rtc, &preview).is_none());
    let mut stale = binding.clone();
    stale.generation += 1;
    assert!(classify(&scope, rtc, &stale).is_none());
    assert!(classify(&scope, Transport::WebTransport, &binding).is_none());
    let mut old = source.clone();
    old.connection_generation += 1;
    for other in [
        MediaScope {
            purpose: MediaPurpose::Receive { source: &old },
            ..scope
        },
        MediaScope {
            purpose: MediaPurpose::Publish,
            ..scope
        },
        MediaScope {
            principal: &principal(THIRD),
            purpose: MediaPurpose::Receive { source: &source },
            ..scope
        },
    ] {
        assert!(classify(&other, rtc, &binding).is_none());
    }

    // The simulated edge has no live physical authority. Real staged
    // admission may not defer or grant it. Installed lookup is unaffected.
    let routes = Routes::default();
    routes.prepare(program.clone()).unwrap();
    assert!(matches!(
        routes.admit(&scope, rtc, &binding),
        Some(Err(StreamControlError::Authority))
    ));
    assert!(routes.admit(&scope, rtc, &preview).is_none());
    assert!(routes
        .admit_installed(&scope, rtc, &binding, &|| None, || unreachable!())
        .is_none());

    // A publication between classification and the final check hands this
    // packet back to the installed programme, which still refuses a dead leg.
    let decision = program.pending_video_refusal(&scope, rtc, &binding, |_| {
        PeerRouteGuardSet::try_acquire(&[])
            .unwrap()
            .publish_on_drop(publication.clone());
        true
    });
    assert!(decision.is_none());
    assert!(publication.is_published());
    assert!(classify(&scope, rtc, &binding).is_none());
    assert!(matches!(
        routes.admit(&scope, rtc, &binding),
        Some(Err(StreamControlError::Authority))
    ));
}
