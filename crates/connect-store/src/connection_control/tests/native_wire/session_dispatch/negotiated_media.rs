//! What each person may send and receive is what their own connection
//! negotiated, even when the Session and both people allow more.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use crate::{EstablishedRtpFootprint, EstablishedRtpFormat, NativeEstablishedMedia};
use connect_protocol::native_streams::{CodecBinding, Command, Intent, SelectionObservation};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::Duration;

struct Call {
    f: Fixture,
    people: [(crate::SessionOfferLease, crate::PeerAuthorityRequest); 2],
    writer: Arc<durable::Durable>,
    _watcher: crate::MediaAuthorizationWatcher,
}

fn stream(kind: &str, direction: &str) -> Value {
    let codec = if kind == "audio" { "opus" } else { "vp8" };
    json!({"id":kind,"kind":kind,"direction":direction,"codec_preferences":[codec]})
}

/// A Session with audio and video that both people accepted. Each connection
/// is signed with its own streams.
async fn call(offers: [Vec<Value>; 2]) -> Call {
    let formats = json!({"audio":["opus"],"video":["vp8"]});
    let mut f = Fixture::with_session(
        vec!["audio".into(), "video".into()],
        "voice+video",
        formats.clone(),
        formats,
    );
    for key in &mut f.keys[..2] {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
        *key = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let writer = open(&f);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let mut people = Vec::new();
    for (idx, streams) in offers.into_iter().enumerate() {
        let principal = f.durable_principal(&writer, idx).await;
        people.push(role_wake::activate_offering(&f, &writer, principal, idx, streams).await);
    }
    assert_eq!(f.runtime_session().session.media, ["audio", "video"]);
    Call {
        _watcher: f.store.start_media_authorization_watcher().unwrap(),
        f,
        people: people.try_into().ok().unwrap(),
        writer,
    }
}

impl Call {
    /// One person sends to the server, or receives from the other person.
    fn route(&self, person: usize, receives: bool, kind: &str) -> crate::Result<Route> {
        let source = receives.then(|| &**self.people[1 - person].0.origin());
        self.f.store.try_install_native_selected_rtp(
            self.people[person].0.origin(),
            source,
            &footprint(receives, kind),
            |_| Ok(()),
        )
    }
    /// The first person receives the other's camera, with a read taken earlier.
    fn camera_from(&self, read: &crate::NativeMediaRead) -> crate::Result<Route> {
        self.f.store.try_install_native_selected_rtp_with_read(
            self.people[0].0.origin(),
            Some(self.people[1].0.origin()),
            read,
            &footprint(true, "video"),
            |_| Ok(()),
        )
    }
    /// Whether this person may send, and may receive from the other.
    fn may(&self, person: usize, kind: &str) -> [bool; 2] {
        [false, true].map(|receives| match self.route(person, receives, kind) {
            Ok(route) => {
                assert!(route.admit().is_ok());
                true
            }
            Err(error) => {
                assert_eq!(error.code, "forbidden");
                false
            }
        })
    }
    async fn select(&mut self, command: Command, revision: u64) -> Selecting {
        let (lease, signed) = &mut self.people[0];
        let origin = lease.origin();
        signed.command = crate::PeerCommand::NativeStream(Intent {
            command,
            operation_id: format!("{}-{revision}", command.name()),
            payload: if command == Command::Subscribe {
                json!({"subscriptions":[{"strm_id":"camera"}]})
            } else {
                json!({"strm_ids":["camera"]})
            },
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            by_participant: None,
            expected_revision: Some(revision),
        });
        let grant = self
            .f
            .store
            .admit_session_control_peer(
                signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let plan = self.f.store.prepare_session_control(&grant).unwrap();
        let sources = plan.selection_reads(&self.f.store, &grant, None).unwrap().1;
        let mut slot = plan.reserve(&self.f.store, &grant).unwrap();
        let attempt = Attempt::begin(&self.writer, &plan).await;
        assert!(
            slot.offer(&plan, &server_streams("sendonly")).is_err(),
            "an offer the server has not dispatched"
        );
        attempt.dispatch(&mut slot, &plan).unwrap();
        Selecting {
            plan,
            slot,
            attempt,
            planned: sources.into_iter().next().unwrap().1,
        }
    }
}

type Route = NativeEstablishedMedia<()>;

fn footprint(receives: bool, kind: &str) -> EstablishedRtpFootprint {
    let codec = if kind == "audio" { "opus" } else { "vp8" };
    let formats = BTreeSet::from([EstablishedRtpFormat::new(kind, codec).unwrap()]);
    EstablishedRtpFootprint {
        source: receives.then(|| formats.clone()),
        target: formats,
    }
}

struct Selecting {
    plan: crate::PreparedControl,
    slot: crate::ControlSlot,
    attempt: Attempt,
    /// The other person, as read when the change was planned.
    planned: crate::NativeMediaRead,
}

impl Selecting {
    async fn complete(mut self, bindings: Vec<CodecBinding>) {
        let intent = self.plan.intent();
        let expected_revision = intent.expected_revision.unwrap();
        let observed = SelectionObservation {
            command_type: intent.command,
            connection_id: intent.connection_id.clone(),
            connection_generation: self.plan.origin().generation(),
            expected_revision,
            stream_revision: expected_revision + 1,
            resources_changed: true,
            stream_bindings: Some(bindings),
        };
        let (row, mut proof) = self.attempt.finish(&observed, false).await;
        self.slot.publish(&self.plan, &mut proof, &row).unwrap();
    }
}

/// The new offer's streams with the server's own directions: what it sends,
/// the person receives.
fn server_streams(video: &str) -> [Value; 2] {
    [stream("audio", "sendrecv"), stream("video", video)]
}

fn binding(generation: u64, id: u16, medium: &str, direction: &str) -> CodecBinding {
    let codec = if medium == "audio" {
        json!({"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}})
    } else {
        json!({"name":"vp8","params":{"sample_rate":90000,"payload_type":96}})
    };
    CodecBinding {
        stream_id: medium.into(),
        medium: medium.into(),
        direction: direction.into(),
        codec,
        stream_local_id: id,
        stream_generation: 1,
        connection_generation: generation,
    }
}

#[tokio::test]
async fn a_call_with_video_gives_each_connection_only_what_it_offered() {
    let full = || vec![stream("audio", "sendrecv"), stream("video", "sendrecv")];
    for (own, may) in [
        (None, [false, false]),
        (Some("sendonly"), [true, false]),
        (Some("recvonly"), [false, true]),
        (Some("sendrecv"), [true, true]),
    ] {
        let mut offer = vec![stream("audio", "sendrecv")];
        offer.extend(own.map(|direction| stream("video", direction)));
        let call = call([offer, full()]).await;
        assert_eq!(call.may(0, "video"), may, "{own:?}");
        // The other person offered both, and receives only what is sent.
        assert_eq!(call.may(1, "video"), [true, may[0]], "from {own:?}");
        assert_eq!(call.may(0, "audio"), [true; 2], "{own:?}");
        assert_eq!(call.may(1, "audio"), [true; 2], "{own:?}");
    }
    // Direction limits every medium in the same way.
    let call = call([vec![stream("audio", "recvonly")], full()]).await;
    assert_eq!(call.may(0, "audio"), [false, true]);
    assert_eq!(call.may(1, "audio"), [true, false]);
}

#[tokio::test]
async fn a_later_offer_lets_its_person_receive_from_their_signed_answer() {
    let audio = || vec![stream("audio", "sendrecv")];
    let camera = || vec![stream("audio", "sendrecv"), stream("video", "sendrecv")];
    let mut call = call([audio(), camera()]).await;
    let heard = call.route(0, true, "audio").unwrap();
    let generation = call.people[0].0.origin().generation();
    let bound = |video: bool| {
        let mut all = vec![binding(generation, 1, "audio", "sendrecv")];
        all.extend(video.then(|| binding(generation, 2, "video", "sendonly")));
        all
    };

    let change = call.select(Command::Subscribe, 1).await;
    let offer = change
        .slot
        .offer(&change.plan, &server_streams("sendonly"))
        .unwrap();
    assert_eq!(call.may(0, "video"), [false; 2], "offered, not answered");
    // The server reads its permissions once for the whole change. The answer
    // arrives after that read and before the route is installed.
    assert!(call.camera_from(&change.planned).is_err());
    offer.confirm().unwrap();
    let planned = call.camera_from(&change.planned).unwrap();
    assert!(planned.admit().is_ok());
    assert_eq!(call.may(0, "video"), [false, true], "answered");
    let seen = call.route(0, true, "video").unwrap();
    change.complete(bound(true)).await;
    assert_eq!(call.may(0, "video"), [false, true], "recorded");
    assert!(planned.packet_epoch().current() && seen.packet_epoch().current());
    assert!(heard.packet_epoch().current());
    assert_eq!(
        offer.confirm().unwrap_err().code,
        "forbidden",
        "one answer cannot serve a later change"
    );

    // The recorded result after an unsubscribe no longer names the camera.
    let change = call.select(Command::Unsubscribe, 2).await;
    change.complete(bound(false)).await;
    assert_eq!(call.may(0, "video"), [false; 2], "unsubscribed");
    assert!(heard.packet_epoch().current());

    // A stream the server receives gives this person nothing to receive.
    let change = call.select(Command::Subscribe, 3).await;
    let offer = change
        .slot
        .offer(&change.plan, &server_streams("recvonly"))
        .unwrap();
    offer.confirm().unwrap();
    assert_eq!(call.may(0, "video"), [false; 2], "the wrong direction");
    // An answer whose result was never recorded leaves nothing behind.
    let offer = change
        .slot
        .offer(&change.plan, &server_streams("sendonly"))
        .unwrap();
    offer.confirm().unwrap();
    assert_eq!(call.may(0, "video"), [false, true]);
    drop(change);
    assert_eq!(call.may(0, "video"), [false; 2], "the change was lost");
    assert!(heard.packet_epoch().current());
}
