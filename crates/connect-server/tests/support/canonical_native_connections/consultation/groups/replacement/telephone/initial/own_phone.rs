//! Somebody goes on with a phone of their own while the other person is on a
//! phone that the server called. The two phones hear each other because of
//! this move alone.
use super::*;

const DIGITS: [&str; 3] = ["5", "5", "#"];
pub(super) const PCMA: &str = "own-phone-pcma";
/// What happens after the move.
const ITS_ACCOUNT: &str = "own-phone-loses-its-account";
const LISTENERS: &str = "own-phone-then-listeners";
const LOSES_A_PACKET: &str = "own-phone-then-loses-a-packet";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_moves_to_their_phone_while_the_other_one_is_on_a_phone() {
    case("own-phone-pcmu").await;
}

/// The two phones speak different codecs, and the media core converts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_moves_to_a_phone_with_another_codec_beside_a_phone() {
    case(PCMA).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_on_their_phone_is_cut_off_with_that_phones_own_account() {
    case(ITS_ACCOUNT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_listener_is_not_heard_from_one_phone_on_the_other() {
    case(LISTENERS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_sound_between_two_phones_stays_in_time_after_one_lost_packet() {
    case(LOSES_A_PACKET).await;
}

async fn case(signal: &str) {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(signal),
    )
    .await;
}

pub(super) struct OwnPhone {
    pub(super) phone: PeerSip,
    payload: u8,
    account: String,
    then: Option<&'static str>,
}

/// Give the caller a phone of their own, with its own configured account.
pub(super) async fn provide(
    mut configured: ConfiguredInitial,
    signal: Option<&str>,
) -> (ConfiguredInitial, Option<OwnPhone>) {
    let payload = match signal {
        Some("own-phone-pcmu" | ITS_ACCOUNT | LISTENERS | LOSES_A_PACKET) => 0,
        Some(PCMA) => 8,
        // The full order: an assistant asks a person in private, hands them the
        // phone caller and leaves, and the person goes on with their own phone.
        Some(
            handoff::THEN_OWN_PHONE | handoff::THEN_MISSED_PHONE | handoff::OVERTAKEN_BY_THE_PHONE,
        ) => 0,
        _ => return (configured, None),
    };
    let phone = PeerSip::with_audio_for_user(Some(payload), "+14155550125").await;
    *phone.ledger.lock().unwrap() = Some(configured.f.config.database.clone());
    // The same owner of both routes, with one credential for each.
    let store = &configured.f.server.store;
    let admin = store.authenticate(&configured.f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: owner, ..
    } = store
        .execute_provisioning(
            &admin.credential_id,
            // The very command that made this owner, so it answers with them.
            ProvisioningCommand::Identity {
                operation_id: "initial-route-owner".into(),
                alias: "initial-route-owner".into(),
                kind: IdentityKind::System,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let expires = chrono::Utc::now().timestamp() + 600;
    let account = store.issue(&owner, Scope::operator(), expires).unwrap().id;
    let telephone = configured.f.config.telephone.as_mut().unwrap();
    telephone.routes.push(
        connect_server::canonical_telephone::CanonicalTelephoneRoute {
            credential_id: account.clone(),
            policy: TelephoneReplacementPolicy {
                route_reference: "config_own_phone".into(),
                sip_authority: phone.address.to_string(),
                confirmation_digits: DIGITS.concat(),
                // Nobody waits for calls that come to nothing.
                timeout_seconds: if signal == Some(handoff::THEN_MISSED_PHONE) {
                    8
                } else {
                    30
                },
            },
        },
    );
    configured.f.server.shutdown().await.unwrap();
    configured.f.server = RunningCanonicalServer::start(configured.f.config.clone())
        .await
        .unwrap();
    configured.f.client.endpoint = configured.f.server.address;
    let own = OwnPhone {
        phone,
        payload,
        account,
        then: [ITS_ACCOUNT, LISTENERS, LOSES_A_PACKET]
            .into_iter()
            .find(|then| signal == Some(then)),
    };
    (configured, Some(own))
}

impl OwnPhone {
    /// The phone belongs to this person.
    fn belongs_to(&self, f: &Fixture, identity: &str) -> String {
        let store = &f.server.store;
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &self.account,
                ProvisioningCommand::Endpoint {
                    operation_id: "own-phone-endpoint".into(),
                    identity_id: identity.into(),
                    device: DeviceSpec {
                        id: "own-phone-device".into(),
                        kind: "telephone".into(),
                        platform: "isolated-canonical-fixture".into(),
                    },
                    transport: EndpointTransport::Telephone,
                    address: "+14155550125".into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: Some("config_own_phone".into()),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        store
            .execute_provisioning(
                &self.account,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "own-phone-verified".into(),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "isolated-fixture".into(),
                },
            )
            .unwrap();
        endpoint_id
    }
}

fn drain(phone: &PeerSip) {
    let mut bytes = [0; 4096];
    while phone.media.try_recv_from(&mut bytes).is_ok() {}
}

/// Marked packets that arrive on one phone while the other one speaks.
async fn carries(from: (&PeerSip, u8), to: (&PeerSip, u8)) -> usize {
    drain(to.0);
    let hears = sip_audio(to.0, to.1, Duration::from_millis(1000));
    tokio::join!(from.0.rtp(from.1), hears).1
}

pub(super) async fn hear_each_other(other: &PeerSip, own: &OwnPhone, when: &str) {
    let there = carries((other, 0), (&own.phone, own.payload)).await;
    let back = carries((&own.phone, own.payload), (other, 0)).await;
    eprintln!("two phones {when}: there={there} back={back}");
    assert!(
        there > 10 && back > 10,
        "{when}: {there} there, {back} back"
    );
}

pub(super) async fn exercise(
    f: Fixture,
    phone: PeerSip,
    own: OwnPhone,
    mut old: Peer,
    cid: &str,
    kept: &str,
) {
    use futures_util::FutureExt;
    let outcome = std::panic::AssertUnwindSafe(moves(&f, &phone, &own, &mut old, cid, kept))
        .catch_unwind()
        .await;
    old.client.close();
    // Both phones answer their BYE until the server is gone.
    let drained = tokio::time::timeout(Duration::from_secs(30), f.server.shutdown()).await;
    if let Err(failure) = outcome {
        std::panic::resume_unwind(failure);
    }
    drained.expect("the server drains").unwrap();
    for phone in [&phone, &own.phone] {
        assert!(phone.methods.lock().unwrap().contains(&Method::Bye));
    }
}

async fn moves(
    f: &Fixture,
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    cid: &str,
    kept: &str,
) {
    move_to(f, phone, own, old, cid).await;
    hear_each_other(phone, own, "after the move").await;
    the_old_device_is_silent(phone, own, old).await;
    called_once(&[phone, &own.phone]);
    keys_stay_where_they_are(phone, own).await;
    let there = || carries((phone, 0), (&own.phone, own.payload));
    let back = || carries((&own.phone, own.payload), (phone, 0));
    match own.then {
        Some(LOSES_A_PACKET) => {
            lost_packet::between((phone, 0), (&own.phone, own.payload)).await;
            return;
        }
        Some(LISTENERS) => {
            listens_only(f, cid, &old.participant).await;
            assert_eq!(back().await, 0, "a listener is heard");
            assert!(there().await > 10, "a listener hears nothing more");
            listens_only(f, cid, kept).await;
            assert_eq!(there().await, 0, "the other listener is heard");
            assert_eq!(back().await, 0, "a listener is heard again");
            return;
        }
        Some(_) => {
            let store = f.server.store.clone();
            let admin = store.authenticate(&f.admin).unwrap();
            let account = own.account.clone();
            tokio::task::spawn_blocking(move || store.revoke(&admin, &account))
                .await
                .unwrap()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(there().await, 0);
            assert_eq!(back().await, 0);
            return;
        }
        None => {}
    }
    // The other person's account ends, and with it the sound in both directions.
    let account = handoff::stopped::What::EndpointCredential;
    handoff::stopped::happens(f, phone, &[], account).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(there().await, 0);
    assert_eq!(back().await, 0);
}

/// The device that was left is heard on neither phone.
async fn the_old_device_is_silent(phone: &PeerSip, own: &OwnPhone, old: &mut Peer) {
    handoff::the_phone_does_not_hear(phone, 0, old).await;
    handoff::the_phone_does_not_hear(&own.phone, own.payload, old).await;
}

/// One of the two may from now on only listen.
async fn listens_only(f: &Fixture, cid: &str, participant: &str) {
    let mut config = canonical_http_config(f);
    config.credential = f.client.credential.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let change =
        json!({"kind":"role-change","details":{"participant_id":participant,"role":"observer"}});
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        operation_id: Some(format!("only-listens-{participant}")),
        expected_revision: Some(revision(f)),
        ..Default::default()
    };
    controller
        .request_value("session.update", change, scope)
        .await
        .unwrap()
        .ack()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
}

/// A key pressed on one phone is no sound and no signal on the other one.
async fn keys_stay_where_they_are(phone: &PeerSip, own: &OwnPhone) {
    let ends = [(phone, 0), (&own.phone, own.payload)];
    for (pressed, other) in [(ends[0], ends[1]), (ends[1], ends[0])] {
        drain(other.0);
        let signals = other.0.info.lock().unwrap().len();
        let press = pressed.0.digit("7");
        // A telephone event among the audio would fail the count of packets.
        let (_, heard) = tokio::join!(
            press,
            sip_audio(other.0, other.1, Duration::from_millis(600))
        );
        assert_eq!(heard, 0, "the other phone hears the key");
        assert_eq!(other.0.info.lock().unwrap().len(), signals);
    }
}

pub(super) fn called_once(phones: &[&PeerSip]) {
    for phone in phones {
        assert_eq!(phone.unique(), 1, "each phone is called once");
        assert_eq!(phone.count(Method::Invite), 1, "nobody is invited again");
        assert_eq!(phone.count(Method::Bye), 0);
    }
}

/// Both phones speak without a pause while the server can save nothing.
pub(super) async fn talk_for_seventy_seconds(f: &Fixture, phone: &PeerSip, own: &OwnPhone) {
    let writer = rusqlite::Connection::open(&f.config.database).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    drain(phone);
    drain(&own.phone);
    let begun = tokio::time::Instant::now();
    let (other, mine) = ((phone, 0), (&own.phone, own.payload));
    let (_, _, there, back) = tokio::join!(
        speaks(other, begun),
        speaks(mine, begun),
        hears(mine, begun),
        hears(other, begun),
    );
    writer.execute_batch("ROLLBACK").unwrap();
    // Both spoke until the last moment, and their last packets are still on the
    // way. Whoever listens next must not take them for somebody else's sound.
    tokio::time::sleep(Duration::from_millis(300)).await;
    eprintln!("70 seconds, packets a second: there={there:?} back={back:?}");
    for (way, (seconds, longest)) in [("there", there), ("back", back)] {
        assert!(longest < SHORT, "{way}: silent for {longest:?}");
        // 50 packets are sent a second. The first second fills the buffers.
        let quiet: Vec<_> = seconds
            .iter()
            .enumerate()
            .skip(1)
            .filter(|(_, n)| **n < 40)
            .collect();
        assert!(quiet.is_empty(), "{way}: gaps in the sound {quiet:?}");
    }
}

type PhoneLine<'a> = (&'a PeerSip, u8);
const SECONDS: usize = 70;

async fn speaks((phone, payload): PhoneLine<'_>, begun: tokio::time::Instant) {
    let until = begun + Duration::from_secs(SECONDS as u64);
    let mut next = begun;
    while next < until {
        phone.send_rtp_marker(payload, 16).await;
        next += Duration::from_millis(20);
        tokio::time::sleep_until(next).await;
    }
}

/// How many marked packets arrive in each second, and the longest silence.
async fn hears(
    (phone, payload): PhoneLine<'_>,
    begun: tokio::time::Instant,
) -> ([usize; SECONDS], Duration) {
    let until = begun + Duration::from_secs(SECONDS as u64);
    let silence: [u8; 2] = if payload == 0 {
        [0xff, 0x7f]
    } else {
        [0xd5, 0x55]
    };
    let mut seconds = [0; SECONDS];
    let mut hearing = Hearing::default();
    let mut bytes = [0; 4096];
    while let Ok(Ok((n, _))) =
        tokio::time::timeout_at(until, phone.media.recv_from(&mut bytes)).await
    {
        let marked = sip_rtp_payload(&bytes[..n], payload)
            .is_some_and(|data| data.iter().any(|b| !silence.contains(b)));
        if marked {
            hearing.packet();
            seconds[(begun.elapsed().as_secs() as usize).min(SECONDS - 1)] += 1;
        }
    }
    (seconds, hearing.longest_until(until))
}

/// The move itself, with every save held over the switch.
pub(super) async fn move_to(
    f: &Fixture,
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    cid: &str,
) {
    move_to_and(f, phone, own, old, cid, async {}).await;
}

/// The same, and something happens between Core's switch and the installation
/// of the phone.
pub(super) async fn move_to_and(
    f: &Fixture,
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    cid: &str,
    switched: impl std::future::Future<Output = ()>,
) {
    let endpoint = own.belongs_to(f, &old.identity);
    let kept: String = live_row(
        f,
        "SELECT o.connection_id FROM issued_initial_telephone_answers a JOIN private_execution_operations o ON o.record_id=a.operation_record_id",
        [],
        |r| r.get(0),
    );
    let mut change =
        native_cut::ChangeOfDevice::to_phone(f, old, &kept, cid, "move-to-my-phone", &endpoint)
            .await;
    let cut = f
        .server
        .service
        .pause_canonical_sip_cut_for_test("move-to-my-phone")
        .unwrap();
    let answered = f
        .server
        .service
        .pause_canonical_telephone_muted_activation_for_test("move-to-my-phone")
        .unwrap();
    change.ask().await.expect("the move is accepted");
    tokio::time::timeout(Duration::from_secs(8), answered.entered())
        .await
        .expect("their phone is called and answered");
    own.phone.wait_method(Method::Ack).await;
    answered.release();
    tokio::time::timeout(Duration::from_secs(1), answered.left())
        .await
        .unwrap();
    // From here only the confirmation is missing.
    // Until the switch the two phones are strangers, and the old device talks.
    assert_eq!(carries((&own.phone, own.payload), (phone, 0)).await, 0);
    assert_eq!(carries((phone, 0), (&own.phone, own.payload)).await, 0);
    first_sip_markers(phone, old, 8, 32).await;
    drain(phone);
    let digits = async {
        for digit in DIGITS {
            own.phone.digit(digit).await;
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        tokio::time::timeout(Duration::from_secs(4), cut.entered())
            .await
            .expect("the confirmed phone takes over");
    };
    let (_, heard) = tokio::join!(digits, sip_audio(phone, 0, Duration::from_millis(600)));
    assert_eq!(heard, 0, "the other person hears the confirmation");
    switched.await;
    // The switch is done. The sound waits for no save.
    let writer = rusqlite::Connection::open(&f.config.database).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    cut.release();
    use futures_util::FutureExt;
    let observed = std::panic::AssertUnwindSafe(async {
        hear_each_other(phone, own, "while saves are held").await;
        the_old_device_is_silent(phone, own, old).await;
    })
    .catch_unwind()
    .await;
    writer.execute_batch("ROLLBACK").unwrap();
    drop(writer);
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
    change.completed(f).await;
}

/// When one phone or device last heard a marked packet, and the longest wait
/// for the next one.
#[derive(Default)]
struct Hearing(Option<(tokio::time::Instant, Duration)>);

impl Hearing {
    fn packet(&mut self) {
        let now = tokio::time::Instant::now();
        let longest = self.longest_until(now);
        self.0 = Some((now, longest));
    }
    fn longest_until(&self, now: tokio::time::Instant) -> Duration {
        self.0
            .map_or(Duration::ZERO, |(last, longest)| longest.max(now - last))
    }
}

fn marked(data: &[u8]) -> bool {
    data.iter().any(|b| !matches!(*b, 0xff | 0x7f))
}

/// Everybody speaks and listens all the time while `story` happens. Returns
/// the longest silence that the other person hears, and that this person hears
/// on whichever line they are on.
async fn with_sound<T>(
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    story: impl std::future::Future<Output = T>,
) -> (T, [Duration; 2]) {
    let hearing = [
        Mutex::new(Hearing::default()),
        Mutex::new(Hearing::default()),
    ];
    let mut reader = old.client.claim_native_datagrams().unwrap();
    drain(phone);
    drain(&own.phone);
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        loop {
            tick.tick().await;
            phone.send_rtp_marker(0, 16).await;
            if own.phone.media_target.lock().unwrap().is_some() {
                own.phone.send_rtp_marker(own.payload, 16).await;
            }
            old.sequence += 1;
            let packet =
                rvoip_uctp::substrate::pack_rtp_datagram(&rvoip_uctp::substrate::RtpDatagram {
                    flags: 0,
                    stream_local_id: old.handle,
                    seq: old.sequence,
                    rtp: rvoip_uctp::substrate::RtpMediaPayload {
                        payload: [[0x80; 8], [0x00; 8]].concat().repeat(10).into(),
                        payload_type: 0,
                        sequence_number: old.sequence as u16,
                        timestamp: (old.clock.elapsed().as_micros() * 8 / 1000) as u32,
                        ssrc: audio_probe_ssrc(0),
                    },
                })
                .unwrap();
            // Its line may be closed already.
            let _ = old.client.send_native_media_datagram(&packet);
        }
    };
    let there = phone_hears(phone, &hearing[0]);
    let back = phone_hears(&own.phone, &hearing[1]);
    let device = async {
        while let Ok(bytes) = reader.receive().await {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
            if marked(&packet.rtp.payload) {
                hearing[1].lock().unwrap().packet();
            }
        }
        std::future::pending::<()>().await
    };
    let told = tokio::select! {
        told = story => told,
        () = speaking => unreachable!(),
        () = there => unreachable!(),
        () = back => unreachable!(),
        () = device => unreachable!(),
    };
    let now = tokio::time::Instant::now();
    let longest = hearing.map(|h| {
        let h = h.into_inner().unwrap();
        assert!(h.0.is_some(), "somebody heard nothing at all");
        h.longest_until(now)
    });
    (told, longest)
}

async fn phone_hears(phone: &PeerSip, hearing: &Mutex<Hearing>) {
    let mut bytes = [0; 4096];
    loop {
        let (n, _) = phone.media.recv_from(&mut bytes).await.unwrap();
        if sip_rtp_payload(&bytes[..n], 0).is_some_and(|data| marked(&data)) {
            hearing.lock().unwrap().packet();
        }
    }
}

const SHORT: Duration = Duration::from_millis(400);

/// Five calls to the person's own phone come to nothing: the phone caller
/// stays on the line with the device each time, is never called again and
/// keeps their connection. The sixth call takes over.
pub(super) async fn misses(
    f: &Fixture,
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    kept: &str,
    cid: &str,
) {
    let endpoint = own.belongs_to(f, &old.identity);
    for (calls, operation) in TO_THEIR_PHONE.into_iter().enumerate() {
        let unattended = operation == "my-phone-no-answer";
        let calls = calls + 1;
        own.phone
            .unattended
            .store(unattended, std::sync::atomic::Ordering::Release);
        *own.phone.media_target.lock().unwrap() = None;
        let goodbyes = |phone: &PeerSip| phone.count(Method::Bye) + phone.count(Method::Cancel);
        let ended = goodbyes(&own.phone);
        let mut change =
            native_cut::ChangeOfDevice::to_phone(f, old, kept, cid, operation, &endpoint).await;
        let story = async {
            change.ask().await.expect("the move is accepted");
            own.phone.wait_calls(calls).await;
            // Long enough for a call that is answered to stand.
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let digits: &[&str] = match operation {
                "my-phone-wrong-key" => &["5", "6", "#"],
                "move-to-my-phone" => &DIGITS,
                _ => &[],
            };
            for digit in digits {
                own.phone.digit(digit).await;
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            let state = match operation {
                "move-to-my-phone" => OperationState::Completed,
                "my-phone-cancelled" => {
                    change.cancel().await;
                    OperationState::Cancelled
                }
                _ => OperationState::Failed,
            };
            let record = change.ends_as(f, state).await;
            let why = record.problem.as_ref().map(|problem| &problem["code"]);
            eprintln!("{operation}: {:?} {why:?}", record.state);
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        let ((), longest) = with_sound(phone, own, old, story).await;
        eprintln!("{operation}: longest silence there and back {longest:?}");
        assert!(
            longest.iter().all(|gap| *gap < SHORT),
            "{operation}: {longest:?}"
        );
        called_once(&[phone]);
        assert_eq!(own.phone.unique(), calls, "each move calls once");
        // Each next move names the same connection of the other person, so it
        // is still theirs and still in the call.
        if operation == "move-to-my-phone" {
            hear_each_other(phone, own, "after five missed calls").await;
            the_old_device_is_silent(phone, own, old).await;
            return;
        }
        assert_eq!(
            goodbyes(&own.phone),
            ended + 1,
            "{operation}: that call has ended"
        );
        // Nothing of it stays behind that anybody could hear. What the device
        // said last may still be on its way.
        tokio::time::sleep(Duration::from_millis(200)).await;
        if !unattended {
            assert_eq!(carries((&own.phone, own.payload), (phone, 0)).await, 0);
        }
    }
}
