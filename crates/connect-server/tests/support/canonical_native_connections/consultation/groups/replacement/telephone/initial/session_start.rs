//! The start of a Session with a called phone, at the server: a real phone
//! over UDP, a signed inviter, and the journal the installation keeps.
//!
//! These stand for three tests of the Store library whose state can no longer
//! be made there: the Session owner in memory starts a Session now.
use super::*;
use connect_protocol::events::{JournalData, SessionActiveConnection, SessionStarted};
use connect_protocol::session_control::{Action, Request};

const SESSION: &str = "native-session";

/// A Session whose called phone has answered and is connected, while the
/// person who invited it has no connection yet.
struct Called {
    f: Fixture,
    peer: PeerSip,
    phone_credential: String,
    client: CanonicalClient,
    room: String,
    /// The phone's participant and the inviter's.
    phone: String,
    inviter: String,
    db: rusqlite::Connection,
    admission: Arc<journal::Admission>,
    connected: journal::Connected,
}

async fn called(name: &str) -> Called {
    let ConfiguredInitial {
        f,
        peer,
        phone_credential,
        ..
    } = configured_initial(Some(0), 30).await;
    ready_endpoint(&f).await;
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client.create_conversation(name, input).await.unwrap();
    let participant = |identity: &str| {
        let found = room.participants.iter().find(|p| p.identity_id == identity);
        found.unwrap().participant_id.clone()
    };
    let phone = participant(&f.peer.identity_id);
    let inviter = participant(&f.client.identity_id);
    let request = Request {
        operation_id: "start-invite".into(),
        conversation_id: room.id.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![phone.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    let admission = journal::Admission::arm(&f, &room.id, SESSION);
    let invited = signed_invite(&mut client, &request).await;
    let connected = admission.wait(&db, false).await;
    assert_eq!(connected.participant, phone);
    acceptance_relay(
        &mut client,
        &request,
        &phone,
        &json!({"audio":["g.711-mu"]}),
        vec![invited.request],
    )
    .await;
    peer.wait_method(Method::Ack).await;
    Called {
        f,
        peer,
        phone_credential,
        client,
        room: room.id,
        phone,
        inviter,
        db,
        admission,
        connected,
    }
}

fn lifecycle(db: &rusqlite::Connection, room: &str) -> (Vec<SessionStarted>, Vec<String>) {
    let mut starts = Vec::new();
    let mut joins = Vec::new();
    for event in crate::canonical_native_connections::participants::observed_lifecycle(db, room) {
        match event {
            JournalData::SessionStarted(start) => starts.push(start),
            JournalData::SessionParticipantJoined(join) => {
                joins.push(join.participant.participant_id)
            }
            _ => {}
        }
    }
    (starts, joins)
}

/// How often the journal says that this person left the Session.
fn departures(db: &rusqlite::Connection, room: &str, person: &str) -> usize {
    crate::canonical_native_connections::participants::observed_lifecycle(db, room)
        .into_iter()
        .filter(|event| {
            matches!(event, JournalData::SessionParticipantLeft(left)
                if left.participant_id == person)
        })
        .count()
}

/// No start of this Session names the phone or a telephone connection.
fn assert_no_start_with(db: &rusqlite::Connection, room: &str, phone: &str, loss: Loss) {
    for start in lifecycle(db, room).0 {
        assert!(
            !start.participants_present.iter().any(|p| p == phone)
                && start
                    .active_connections
                    .iter()
                    .all(|c| c.transport != "sip-interop" && c.participant_id != phone),
            "{loss:?}: the Session started with a phone that had lost its rights: {start:?}"
        );
    }
}

impl Called {
    /// What the Session owner has recorded, once at least this many
    /// connections are in its record. No clock: the owner's own notice.
    async fn recorded(
        &self,
        connections: usize,
    ) -> (
        connect_protocol::events::SessionSnapshot,
        Vec<SessionActiveConnection>,
        Option<SessionStarted>,
    ) {
        let service = &self.f.server.service;
        let seen = service.session_activation_for_test(&self.room, SESSION, connections);
        tokio::time::timeout(Duration::from_secs(8), seen)
            .await
            .unwrap_or_else(|_| panic!("the Session owner recorded fewer than {connections}"))
            .expect("installed Session owner")
    }

    fn phone_connection(&self) -> SessionActiveConnection {
        SessionActiveConnection {
            connid: self.connected.connection.clone(),
            participant_id: self.phone.clone(),
            transport: "sip-interop".into(),
        }
    }

    /// Every start and every join of this Session in the journal.
    fn journal(&self) -> (Vec<SessionStarted>, Vec<String>) {
        lifecycle(&self.db, &self.room)
    }

    /// The inviter's own device connects and sends sound. Returns its handle.
    async fn inviter_connects(&mut self, name: &str) -> u16 {
        let offer = format!("{name}-offer");
        let answer = crate::canonical_native_connections::negotiate_av(
            &mut self.client,
            &self.room,
            &offer,
            name,
            json!([{"id":format!("{name}-voice"),"kind":"audio","direction":"sendonly",
                "codec_preferences":["g.711-mu"]}]),
        )
        .await;
        wait_native_operation(&self.f, &self.f.client.credential, &self.room, &offer).await;
        answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
            .as_u64()
            .unwrap() as u16
    }

    async fn inviter_sends(&mut self, name: &str) {
        let handle = self.inviter_connects(name).await;
        crate::canonical_native_connections::participants::flow(&self.client, handle, 1).await;
    }

    async fn finish(self) {
        self.client.close();
        self.f.server.shutdown().await.unwrap();
        assert!(self.peer.methods.lock().unwrap().contains(&Method::Bye));
        assert_eq!(self.peer.unique(), 1, "the phone was dialled once");
    }
}

/// Old Store test: initial_ready_phone_waits_for_other_accepted_participants…
///
/// A called phone that is connected does not start the Session while the
/// person who invited it is accepted and has no connection. The owner has
/// recorded the phone's connection and its join by then, so the missing
/// start is a decision and not a turn that has not run yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connected_called_phone_alone_does_not_start_the_session_and_its_inviter_completes_it_once(
) {
    let mut call = called("start-alone-room").await;
    let (view, connections, start) = call.recorded(1).await;
    assert_eq!(view.state, "accepted");
    assert_eq!(connections, vec![call.phone_connection()]);
    assert!(start.is_none(), "the phone alone started the Session");
    let (starts, joins) = call.journal();
    assert!(starts.is_empty(), "the phone alone started the Session");
    assert_eq!(joins, vec![call.phone.clone()]);
    // Negotiating is not sound: still nothing starts.
    let handle = call.inviter_connects("start-inviter").await;
    let (view, _, start) = call.recorded(1).await;
    assert_eq!(view.state, "accepted");
    assert!(start.is_none() && call.journal().0.is_empty());
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    let (view, connections, start) = call.recorded(2).await;
    assert_eq!(view.state, "active");
    let start = start.expect("everybody accepted is connected");
    assert_eq!(start.active_connections, connections);
    assert!(connections.contains(&call.phone_connection()));
    let present = |start: &SessionStarted| {
        let mut present = start.participants_present.clone();
        present.sort();
        present
    };
    let mut everybody = vec![call.inviter.clone(), call.phone.clone()];
    everybody.sort();
    assert_eq!(present(&start), everybody);
    assert_eq!(
        start.negotiated_capabilities["audio_codecs"][0]["name"],
        "g.711-mu"
    );
    // More sound starts nothing again.
    crate::canonical_native_connections::participants::flow(&call.client, handle, 101).await;
    let (starts, mut joins) = call.journal();
    assert_eq!(starts, vec![start]);
    joins.sort();
    assert_eq!(joins, everybody);
    call.finish().await;
}

/// Old Store test: initial_ready_activation_storage_failure_retries_metadata…
///
/// The journal refuses the start. Nothing is announced, the phone stays in
/// its call, and nothing is dialled or signalled again. When the journal
/// writes again the same start is recorded once, without another packet
/// from anybody.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_with_a_called_phone_that_the_journal_refused_is_recorded_once_later_without_a_second_effect(
) {
    let mut call = called("start-fault-room").await;
    let (_, connections, _) = call.recorded(1).await;
    assert_eq!(connections, vec![call.phone_connection()]);
    let dialled = journal::attempt(&call.db).unwrap();
    assert!(dialled.ready && dialled.retired.is_none());
    let handle = call.inviter_connects("fault-inviter").await;
    // Subject 8 holds the joins and the start of a Session.
    call.db
        .execute_batch(
            "CREATE TRIGGER refuse_start BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind=8
             BEGIN SELECT RAISE(ABORT,'isolated start storage failure'); END;",
        )
        .unwrap();
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    // Everything the server had to say after that sound is before this reply.
    let barrier = call.client.keepalive().await.unwrap();
    loop {
        let event = call.client.receive().await.unwrap();
        match event.kind() {
            "ack" if event.original()["in_reply_to"] == barrier => break,
            "connection.ready" | "stream.opened" | "connection.quality" => {}
            early => panic!("announced before it was stored: {early}"),
        }
    }
    let (starts, joins) = call.journal();
    assert!(starts.is_empty());
    assert_eq!(joins, vec![call.phone.clone()]);
    assert_eq!(session_beside(&call.f).await.state, "accepted");
    // The phone is still in its call, and nothing new was done to it.
    assert_eq!(
        call.admission.read(&call.db).as_ref(),
        Some(&call.connected)
    );
    assert_eq!(journal::attempt(&call.db).as_ref(), Some(&dialled));
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    assert_eq!(call.peer.unique(), 1);
    call.db.execute_batch("DROP TRIGGER refuse_start").unwrap();
    // The next commit of anybody shows that the journal writes again.
    let mut other = CanonicalClient::open(call.f.client.clone()).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![]);
    input.tenant_id = Some("tnt_default".into());
    let unrelated = other
        .create_conversation("start-fault-unrelated", input)
        .await
        .unwrap();
    other
        .session_command(Request {
            operation_id: "unrelated-create".into(),
            conversation_id: unrelated.id,
            session_id: "unrelated-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    // No more sound: the start that was owed is recorded from what is there.
    let (view, connections, start) = call.recorded(2).await;
    assert_eq!(view.state, "active");
    let start = start.expect("the owed start");
    assert_eq!(start.active_connections, connections);
    assert!(connections.contains(&call.phone_connection()));
    assert_eq!(start.participants_present.len(), 2);
    let (starts, mut joins) = call.journal();
    assert_eq!(starts, vec![start]);
    joins.sort();
    let mut everybody = vec![call.inviter.clone(), call.phone.clone()];
    everybody.sort();
    assert_eq!(joins, everybody, "one join each");
    // Still the one call, the one signalling attempt and the one answer.
    assert_eq!(journal::attempt(&call.db).as_ref(), Some(&dialled));
    assert_eq!(
        call.admission.read(&call.db).as_ref(),
        Some(&call.connected)
    );
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    other.close();
    call.finish().await;
}

/// What a called phone can lose between its answer and the Session's start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loss {
    /// The credential the phone's endpoint acts under is revoked.
    EndpointCredential,
    /// The credential of the account that owns the route is revoked.
    RouteCredential,
    /// The identity of the account that owns the route is revoked.
    RouteOwner,
    /// The phone's endpoint is withdrawn.
    Endpoint,
    /// The phone's person is removed from the conversation.
    Membership,
}

impl Called {
    async fn lose(&mut self, loss: Loss) {
        let policy = self.f.config.telephone.as_ref().unwrap().initial[0].clone();
        let store = self.f.server.store.clone();
        let admin = store.authenticate(&self.f.admin).unwrap();
        match loss {
            Loss::EndpointCredential | Loss::RouteCredential => {
                let id = if loss == Loss::EndpointCredential {
                    assert_eq!(policy.endpoint_credential_id, self.phone_credential);
                    policy.endpoint_credential_id
                } else {
                    policy.route_credential_id
                };
                tokio::task::spawn_blocking(move || store.revoke(&admin, &id).unwrap())
                    .await
                    .unwrap();
            }
            Loss::RouteOwner => {
                let route = store.revalidate(&policy.route_credential_id).unwrap();
                let owner = route.identity_id;
                tokio::task::spawn_blocking(move || {
                    // The fixture does not keep the identity's revision.
                    let revoked = (0..4).any(|revision| {
                        store
                            .execute_provisioning(
                                &admin.credential_id,
                                ProvisioningCommand::RevokeIdentity {
                                    operation_id: format!("revoke-the-route-owner-{revision}"),
                                    identity_id: owner.clone(),
                                    expected_revision: revision,
                                },
                            )
                            .is_ok()
                    });
                    assert!(revoked, "the route owner was not revoked");
                })
                .await
                .unwrap();
            }
            Loss::Endpoint => {
                tokio::task::spawn_blocking(move || {
                    store
                        .execute_provisioning(
                            &admin.credential_id,
                            ProvisioningCommand::RevokeEndpoint {
                                operation_id: "withdraw-the-called-phone".into(),
                                endpoint_id: policy.endpoint_id,
                                expected_revision: 1,
                            },
                        )
                        .unwrap()
                })
                .await
                .unwrap();
            }
            Loss::Membership => {
                let rooms = self.client.list_conversations(Default::default()).await;
                let rooms = rooms.unwrap().conversations;
                let revision = rooms.iter().find(|r| r.id == self.room).unwrap().revision;
                let remove = json!({"type":"conversation.participant.remove",
                    "payload":{"participant_id":self.phone,"reason":"removed before the start"}});
                self.client
                    .participant_change(
                        &self.room,
                        "remove-the-called-phone",
                        Some(revision),
                        serde_json::from_value(remove).unwrap(),
                    )
                    .await
                    .unwrap();
            }
        }
    }

    /// Whether the conversation still counts this person among its members.
    async fn is_a_member(&mut self, person: &str) -> bool {
        let rooms = self.client.list_conversations(Default::default()).await;
        let rooms = rooms.unwrap().conversations;
        let room = rooms.iter().find(|r| r.id == self.room).unwrap();
        room.participants.iter().any(|p| p.participant_id == person)
    }

    fn assert_no_start_with_the_phone(&self, loss: Loss) {
        assert_no_start_with(&self.db, &self.room, &self.phone, loss);
    }
}

/// Old Store test: initial_ready_activation_rechecks_endpoint_route…
///
/// The phone has answered and is connected, the inviter is not yet. The
/// phone then loses one of the rights its connection stands on. Whatever the
/// inviter does next, the Session never starts with that phone in it.
async fn lost_before_the_start(loss: Loss) {
    let mut call = called("start-loss-room").await;
    let (_, connections, _) = call.recorded(1).await;
    assert_eq!(connections, vec![call.phone_connection()]);
    call.lose(loss).await;
    // The server hangs up, and records that the call is gone from it.
    call.peer.wait_method(Method::Bye).await;
    let gone = call.admission.wait(&call.db, true).await;
    assert_eq!(gone.connection, call.connected.connection);
    call.assert_no_start_with_the_phone(loss);
    // The inviter's own device now connects and sends sound.
    call.inviter_sends("loss-inviter").await;
    let (_, connections, _) = call.recorded(1).await;
    assert!(
        connections.iter().all(|c| c.transport == "quic"),
        "{loss:?}: {connections:?}"
    );
    call.assert_no_start_with_the_phone(loss);
    call.client.close();
    call.f.server.shutdown().await.unwrap();
    assert_no_start_with(&call.db, &call.room, &call.phone, loss);
    assert_eq!(call.peer.unique(), 1, "the phone was dialled once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_endpoint_credential_was_revoked_is_not_in_the_session_start() {
    lost_before_the_start(Loss::EndpointCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_route_credential_was_revoked_is_not_in_the_session_start() {
    lost_before_the_start(Loss::RouteCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_route_owner_was_revoked_is_not_in_the_session_start() {
    lost_before_the_start(Loss::RouteOwner).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_endpoint_was_withdrawn_is_not_in_the_session_start() {
    lost_before_the_start(Loss::Endpoint).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_person_was_removed_is_not_in_the_session_start() {
    lost_before_the_start(Loss::Membership).await;
}

/// The same while the phone does not confirm the hang-up: the inviter's
/// sound arrives while the server is still waiting for the phone.
async fn lost_while_the_hang_up_is_unconfirmed(loss: Loss) {
    lost_and_then_changed_while_the_hang_up_is_unconfirmed(loss, None).await;
}

/// The same, and between the decision to end the call and the inviter's
/// sound the membership changes once more. That change must neither bring
/// the phone back into the record nor save its departure a second time.
async fn lost_and_then_changed_while_the_hang_up_is_unconfirmed(loss: Loss, then: Option<Loss>) {
    let mut call = called("start-window-room").await;
    let (_, connections, _) = call.recorded(1).await;
    assert_eq!(connections, vec![call.phone_connection()]);
    // The inviter's device is connected, silent so far.
    let handle = call.inviter_connects("window-inviter").await;
    let unreachable = &call.peer.unreachable;
    unreachable.store(true, std::sync::atomic::Ordering::Release);
    call.lose(loss).await;
    // The server has acted on the loss: its BYE is on the wire, unanswered.
    call.peer.wait_method(Method::Bye).await;
    if let Some(then) = then {
        call.lose(then).await;
    }
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    let barrier = call.client.keepalive().await.unwrap();
    loop {
        let event = call.client.receive().await.unwrap();
        if event.kind() == "ack" && event.original()["in_reply_to"] == barrier {
            break;
        }
    }
    let (_, connections, _) = call.recorded(1).await;
    call.assert_no_start_with_the_phone(loss);
    // The decision to end the call took the phone's connection out of the
    // Session's record. The phone has confirmed nothing: its call's own
    // record is not retired, and what it holds on the server is still held.
    assert!(
        connections.iter().all(|c| c.transport != "sip-interop"),
        "{loss:?}: the Session still lists the phone: {connections:?}"
    );
    let own = call
        .admission
        .read(&call.db)
        .expect("the call's own record");
    assert!(
        !own.retired,
        "{loss:?}: the hang-up was confirmed too early"
    );
    if loss != Loss::Membership && then != Some(Loss::Membership) {
        assert!(call.is_a_member(&call.phone.clone()).await, "{loss:?}");
    }
    call.client.close();
    let _ = tokio::time::timeout(Duration::from_secs(40), call.f.server.shutdown()).await;
    assert_no_start_with(&call.db, &call.room, &call.phone, loss);
    let left = departures(&call.db, &call.room, &call.phone);
    assert_eq!(left, 1, "{loss:?}: the phone's departure is saved once");
}

/// The start asks the phone's rights itself. The watcher that ends the call
/// is kept from looking, so nothing has decided anything: the phone is still
/// in the Session's record, no BYE has left, and everybody accepted is
/// connected. The Session still does not start beside that phone.
async fn lost_while_nobody_has_noticed(loss: Loss) {
    let mut call = called("start-unnoticed-room").await;
    let (_, connections, _) = call.recorded(1).await;
    assert_eq!(connections, vec![call.phone_connection()]);
    let handle = call.inviter_connects("unnoticed-inviter").await;
    let service = call.f.server.service.clone();
    service
        .hold_initial_sip_watcher_for_test(&call.connected.runtime, true)
        .unwrap();
    // A turn that began before the hold is over before the loss is made.
    service
        .initial_sip_watcher_looking_for_test(&call.connected.runtime)
        .unwrap()
        .wait_for(|looking| !*looking)
        .await
        .unwrap();
    call.lose(loss).await;
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    let barrier = call.client.keepalive().await.unwrap();
    loop {
        let event = call.client.receive().await.unwrap();
        if event.kind() == "ack" && event.original()["in_reply_to"] == barrier {
            break;
        }
    }
    // A removed person's connection leaves the record by the roster itself.
    let listed = if loss == Loss::Membership { 1 } else { 2 };
    let (view, connections, start) = call.recorded(listed).await;
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    if loss != Loss::Membership {
        // Nobody has ended the call: the record holds both connections.
        assert!(connections.contains(&call.phone_connection()), "{loss:?}");
        assert_eq!(view.state, "accepted", "{loss:?}");
    }
    assert!(
        start.is_none_or(|start| !start.participants_present.contains(&call.phone)),
        "{loss:?}: started beside a phone without rights"
    );
    call.assert_no_start_with_the_phone(loss);
    // The watcher looks again, and the call ends as it does today.
    service
        .hold_initial_sip_watcher_for_test(&call.connected.runtime, false)
        .unwrap();
    call.peer.wait_method(Method::Bye).await;
    let gone = call.admission.wait(&call.db, true).await;
    assert_eq!(gone.connection, call.connected.connection);
    call.assert_no_start_with_the_phone(loss);
    call.client.close();
    call.f.server.shutdown().await.unwrap();
    assert_no_start_with(&call.db, &call.room, &call.phone, loss);
    assert_eq!(call.peer.unique(), 1, "the phone was dialled once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_asks_the_called_phones_endpoint_credential_itself_before_anybody_ends_the_call() {
    lost_while_nobody_has_noticed(Loss::EndpointCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_asks_the_called_phones_route_credential_itself_before_anybody_ends_the_call() {
    lost_while_nobody_has_noticed(Loss::RouteCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_asks_the_called_phones_route_owner_itself_before_anybody_ends_the_call() {
    lost_while_nobody_has_noticed(Loss::RouteOwner).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_asks_the_called_phones_endpoint_itself_before_anybody_ends_the_call() {
    lost_while_nobody_has_noticed(Loss::Endpoint).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_asks_the_called_phones_membership_itself_before_anybody_ends_the_call() {
    lost_while_nobody_has_noticed(Loss::Membership).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_that_lost_its_endpoint_credential_is_not_in_a_start_before_its_hang_up_is_confirmed(
) {
    lost_while_the_hang_up_is_unconfirmed(Loss::EndpointCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_that_lost_its_route_credential_is_not_in_a_start_before_its_hang_up_is_confirmed(
) {
    lost_while_the_hang_up_is_unconfirmed(Loss::RouteCredential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_that_lost_its_route_owner_is_not_in_a_start_before_its_hang_up_is_confirmed(
) {
    lost_while_the_hang_up_is_unconfirmed(Loss::RouteOwner).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_that_lost_its_endpoint_is_not_in_a_start_before_its_hang_up_is_confirmed() {
    lost_while_the_hang_up_is_unconfirmed(Loss::Endpoint).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_phone_whose_person_was_removed_is_not_in_a_start_before_its_hang_up_is_confirmed()
{
    lost_while_the_hang_up_is_unconfirmed(Loss::Membership).await;
}

/// Saves that take nothing from the phone still withdraw its published
/// rights for a moment: they are on the phone's person or the route's
/// account. Under a steady stream of them the Session still starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_with_a_called_phone_starts_under_a_steady_stream_of_unrelated_saves() {
    let mut call = called("start-stream-room").await;
    call.recorded(1).await;
    let policy = call.f.config.telephone.as_ref().unwrap().initial[0].clone();
    let phone = call.f.peer.identity_id.clone();
    let store = call.f.server.store.clone();
    let owner = store.revalidate(&policy.route_credential_id).unwrap();
    let owner = owner.identity_id;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = stop.clone();
    let stream = tokio::task::spawn_blocking(move || {
        let mut saves = 0usize;
        while !stopped.load(std::sync::atomic::Ordering::Acquire) {
            for identity in [&owner, &phone] {
                let until = chrono::Utc::now().timestamp() + 600;
                store.issue(identity, Scope::operator(), until).unwrap();
                saves += 1;
            }
            // About four hundred saves a second. Saves back to back, about
            // 1,400 a second here, leave the phone's rights unpublished for
            // as long as they last: no start then, and none of its sound.
            std::thread::sleep(Duration::from_millis(5));
        }
        saves
    });
    call.inviter_sends("stream-inviter").await;
    // The start is told to the inviter while the stream still runs.
    tokio::time::timeout(Duration::from_secs(8), async {
        while call.client.receive().await.unwrap().kind() != "session.started" {}
    })
    .await
    .expect("the stream of unrelated saves kept the Session from starting");
    stop.store(true, std::sync::atomic::Ordering::Release);
    let saves = stream.await.unwrap();
    let (view, connections, start) = call.recorded(2).await;
    assert!(
        saves >= 20,
        "no stream of unrelated saves ran beside the start"
    );
    assert_eq!(view.state, "active");
    let start = start.expect("the Session starts beside the stream");
    assert!(start.participants_present.contains(&call.phone));
    assert!(connections.contains(&call.phone_connection()));
    assert_eq!(call.journal().0, vec![start]);
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    call.finish().await;
}

/// A save on the phone's own endpoint that is refused took nothing away.
/// The phone's rights are published again and the Session starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_save_on_the_called_phones_endpoint_does_not_keep_the_session_from_starting() {
    let mut call = called("start-refused-save-room").await;
    call.recorded(1).await;
    let handle = call.inviter_connects("refused-save-inviter").await;
    let policy = call.f.config.telephone.as_ref().unwrap().initial[0].clone();
    let store = call.f.server.store.clone();
    let admin = store.authenticate(&call.f.admin).unwrap();
    let refused = tokio::task::spawn_blocking(move || {
        store.execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "withdraw-at-a-wrong-revision".into(),
                endpoint_id: policy.endpoint_id,
                expected_revision: 99,
            },
        )
    })
    .await
    .unwrap();
    assert!(refused.is_err(), "the endpoint was withdrawn: {refused:?}");
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    let (view, connections, start) = call.recorded(2).await;
    assert_eq!(view.state, "active");
    let start = start.expect("the Session starts after a refused save");
    assert!(start.participants_present.contains(&call.phone));
    assert!(connections.contains(&call.phone_connection()));
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    call.finish().await;
}

/// A writer that takes nothing from the phone holds the conversation for two
/// full seconds while the inviter's sound arrives. The phone's rights are not
/// published while it holds. No start comes in that time, nobody has less
/// than before, and when the writer lets go the start comes by itself: from
/// then on the test sends no packet, no command and no read.
///
/// What this shows: a start held back by such a writer always comes, by
/// itself. What it does not show: that the wait was for the phone's rights.
/// Under a held conversation nothing of a start can be saved, so the test
/// passes with or without the check of the phone's rights. A writer on the
/// phone's own identity cannot make the difference either: while it holds,
/// the inviter's connection is not saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_held_back_by_a_writer_on_the_conversation_comes_by_itself() {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    let mut call = called("start-held-writer-room").await;
    call.recorded(1).await;
    let handle = call.inviter_connects("held-writer-inviter").await;
    let store = call.f.server.store.clone();
    let scope = AuthorityScope::conversation(&call.room, AuthorityMode::Write).unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, retained) = tokio::sync::oneshot::channel::<()>();
    let writer = tokio::task::spawn_blocking(move || {
        let guard = store
            .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        entered.send(()).unwrap();
        let _ = retained.blocking_recv();
        drop(guard);
    });
    waiting.await.unwrap();
    crate::canonical_native_connections::participants::flow(&call.client, handle, 1).await;
    // The writer keeps the conversation for its full two seconds. This is
    // the length of the hold, not a wait for an answer.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (view, connections, start) = call.recorded(1).await;
    // Waiting takes nothing away: the phone is in the record and in its
    // call, and the Session is where it was.
    assert!(
        start.is_none(),
        "started beside rights that were not published"
    );
    assert_eq!(view.state, "accepted");
    assert!(connections.contains(&call.phone_connection()));
    assert_eq!(
        call.admission.read(&call.db).as_ref(),
        Some(&call.connected)
    );
    assert!(!call.peer.methods.lock().unwrap().contains(&Method::Bye));
    assert!(call.journal().0.is_empty());
    drop(release);
    writer.await.unwrap();
    // Only listening from here on.
    tokio::time::timeout(Duration::from_secs(4), async {
        while call.client.receive().await.unwrap().kind() != "session.started" {}
    })
    .await
    .expect("the waiting start did not come by itself");
    let (view, connections, start) = call.recorded(2).await;
    assert_eq!(view.state, "active");
    let start = start.expect("the start that waited");
    assert!(start.participants_present.contains(&call.phone));
    assert!(connections.contains(&call.phone_connection()));
    assert_eq!(call.journal().0, vec![start]);
    call.finish().await;
}

/// The phone lost its endpoint credential, its hang-up is unconfirmed, and
/// then its person is removed from the conversation before the inviter's
/// sound arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_membership_change_after_the_decision_to_end_the_call_does_not_bring_the_phone_into_a_start(
) {
    lost_and_then_changed_while_the_hang_up_is_unconfirmed(
        Loss::EndpointCredential,
        Some(Loss::Membership),
    )
    .await;
}
