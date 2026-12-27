//! Somebody goes on with a phone of their own while the other person is on a
//! phone that the server called. The two phones hear each other because of
//! this move alone.
use super::*;

const DIGITS: [&str; 3] = ["5", "5", "#"];
pub(super) const PCMA: &str = "own-phone-pcma";
/// What happens after the move.
const ITS_ACCOUNT: &str = "own-phone-loses-its-account";
const LISTENERS: &str = "own-phone-then-listeners";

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
        Some("own-phone-pcmu" | ITS_ACCOUNT | LISTENERS) => 0,
        Some(PCMA) => 8,
        _ => return (configured, None),
    };
    let phone = PeerSip::with_audio_for_user(Some(payload), "+14155550125").await;
    *phone.ledger.lock().unwrap() = Some(configured.f.config.database.clone());
    let shared = configured.f.config.telephone.as_ref().unwrap().initial[0]
        .route_credential_id
        .clone();
    // The same owner of both routes, with one credential for each.
    let store = &configured.f.server.store;
    let owner: String = live_row(
        &configured.f,
        "SELECT identity_id FROM credentials WHERE id=?1",
        [&shared],
        |r| r.get(0),
    );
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
                timeout_seconds: 30,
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
        then: [ITS_ACCOUNT, LISTENERS]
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

async fn hear_each_other(other: &PeerSip, own: &OwnPhone, when: &str) {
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
    handoff::the_phone_does_not_hear(phone, old).await;
    called_once(&[phone, &own.phone]);
    keys_stay_where_they_are(phone, own).await;
    let there = || carries((phone, 0), (&own.phone, own.payload));
    let back = || carries((&own.phone, own.payload), (phone, 0));
    match own.then {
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

/// The move itself, with every save held over the switch.
pub(super) async fn move_to(
    f: &Fixture,
    phone: &PeerSip,
    own: &OwnPhone,
    old: &mut Peer,
    cid: &str,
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
    // The switch is done. The sound waits for no save.
    let writer = rusqlite::Connection::open(&f.config.database).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    cut.release();
    use futures_util::FutureExt;
    let observed = std::panic::AssertUnwindSafe(async {
        hear_each_other(phone, own, "while saves are held").await;
        handoff::the_phone_does_not_hear(phone, old).await;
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
