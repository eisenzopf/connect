//! A private talk begins or ends within a few frames of somebody's removal,
//! which takes the Store a moment to settle. Until then nobody may be heard, so
//! sound waits on its way. It waits for the audience it was said to: nothing
//! said in private reaches the customer, nothing the customer was told or said
//! before goes to the consulted person. The customer is on a device or a phone.
use super::*;
use connect_protocol::membership::{MembershipAction, MembershipOutcome, MembershipRequest};
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};
use tokio::time::Instant;

/// Well below the 200 ms that a packet may live.
const SAVING: Duration = Duration::from_millis(80);
/// One more frame may be on its way already.
const ONE: Duration = Duration::from_millis(20);
/// Sound after this frame is no longer counted.
const LAST: usize = 127;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in super::super) enum Change {
    Begins,
    EndsByReturn,
    EndsByHandoff,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in super::super) enum Case {
    /// A private talk begins or ends right after the removal.
    Talk(Change),
    /// The agent is made a listener, and then a speaker again.
    ListenerForAMoment,
    /// The agent mutes, talks on, and unmutes right after a removal.
    MutedForAMoment,
}

/// Who says something, and who hears it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    Customer = 1,
    Agent = 2,
    Consulted = 3,
}
use Who::*;
const ALL: [Who; 3] = [Customer, Agent, Consulted];

/// A frame that carries its number, and who says it.
fn frame(who: Who, number: usize) -> Vec<u8> {
    let mut frame = numbered_frame(number);
    for (block, bit) in [(7, 1), (8, 2)] {
        let level = if who as usize & bit == bit {
            0x80
        } else {
            0x00
        };
        frame[MARK * block..MARK * (block + 1)].fill(level);
    }
    frame
}

#[derive(Clone, Copy, Debug)]
struct Heard {
    by: Who,
    /// `None` for sound that is no single frame of one person.
    what: Option<(Who, usize)>,
    at: Instant,
}
fn heard(by: Who, payload: &[u8]) -> Option<Heard> {
    if payload.iter().all(|b| matches!(*b, 0xff | 0x7f)) {
        return None;
    }
    let high = |block: usize, at: usize| payload[MARK * block + at] >= 0x80;
    let who = ALL.into_iter().find(|who| {
        (*who as usize & 1 == 1) == high(7, 8) && (*who as usize & 2 == 2) == high(8, 8)
    });
    let whole = high(9, 4) && !high(9, 12);
    Some(Heard {
        by,
        what: who
            .filter(|_| whole)
            .map(|who| (who, frame_number(payload))),
        at: Instant::now(),
    })
}

struct Talk<'a> {
    f: &'a Fixture,
    cid: &'a str,
    /// The customer's phone, or `None` for the first of `peers`.
    phone: Option<&'a PeerSip>,
    /// The customer if on a device, the agent, and the consulted person.
    peers: &'a mut [Peer],
    agent: usize,
    consulted: usize,
    /// The connection of the customer.
    retained: String,
    /// The agent's own login.
    token: String,
    /// What the agent's own device is to ask for while everybody talks.
    orders: Option<Orders>,
}

/// "mute" or "unmute", and where to say when it is done.
type Order = (&'static str, tokio::sync::oneshot::Sender<()>);
type Orders = tokio::sync::mpsc::UnboundedReceiver<Order>;

async fn next(orders: &mut Option<Orders>) -> Order {
    match orders {
        Some(orders) => match orders.recv().await {
            Some(order) => order,
            None => std::future::pending().await,
        },
        None => std::future::pending().await,
    }
}

struct Recording {
    said: Vec<Instant>,
    heard: Vec<Heard>,
}
impl Recording {
    /// The numbers of `from` that `by` heard.
    fn numbers(&self, by: Who, from: Who) -> Vec<usize> {
        let all = self.heard.iter().filter(|heard| heard.by == by);
        all.filter_map(|heard| heard.what)
            .filter(|(who, number)| *who == from && *number < LAST)
            .map(|(_, number)| number)
            .collect()
    }
    fn said_before(&self, moment: Instant) -> usize {
        self.said.iter().take_while(|at| **at < moment).count()
    }
    fn strange(&self, by: Who) -> usize {
        let all = self.heard.iter();
        all.filter(|heard| heard.by == by && heard.what.is_none())
            .count()
    }
}

/// The moments when a change was committed and when the Store settled it.
type Held = (Instant, Instant);

/// Ask until it is taken. While the other change is settled the answer may be
/// "authority-busy" or "not-ready", and neither has changed anything.
async fn asked(controller: &mut CanonicalHttpClient, command: &TransitionCommand) {
    loop {
        match controller.transition(command.clone()).await {
            Ok(_) => return,
            Err(connect_client::ClientError::Application(error))
                if ["authority-busy", "not-ready"].contains(&error.code.as_str()) => {}
            Err(error) => panic!("{error:?}"),
        }
    }
}

/// Commit `action`, by an administrator, keep the Store from settling it for `SAVING`, and do
/// `meanwhile` at the same time.
async fn held<T>(
    f: &Fixture,
    token: &str,
    cid: &str,
    name: &str,
    action: MembershipAction,
    meanwhile: impl std::future::Future<Output = T>,
) -> (Held, T) {
    let store = &f.server.store;
    let reader = store.authenticate(token).unwrap().credential_id;
    let manager = store.authenticate(&f.admin).unwrap().credential_id;
    let request = MembershipRequest {
        operation_id: name.into(),
        conversation_id: cid.into(),
        expected_revision: store.membership_snapshot(&reader, cid).unwrap().revision,
        change: action,
    };
    let service = f.server.service.clone();
    let (committed, release) = store.hold_committed_change_for_test(name);
    let change = tokio::spawn(async move { service.execute_membership(manager, request).await });
    tokio::time::timeout(Duration::from_secs(5), committed)
        .await
        .expect("the change was not saved")
        .unwrap();
    let saved = Instant::now();
    let settled = async {
        tokio::time::sleep(SAVING).await;
        let settled = Instant::now();
        release.send(()).unwrap();
        change.await.unwrap().unwrap();
        settled
    };
    let (settled, value) = tokio::join!(settled, meanwhile);
    ((saved, settled), value)
}

/// Somebody who belongs to the conversation and is not in the call.
async fn bystander(f: &Fixture, token: &str, cid: &str) -> String {
    let store = &f.server.store;
    let manager = store.authenticate(token).unwrap().credential_id;
    let identity_id = store.create_identity("kept-private-bystander").unwrap().id;
    let request = MembershipRequest {
        operation_id: "a-bystander-comes".into(),
        conversation_id: cid.into(),
        expected_revision: store.membership_snapshot(&manager, cid).unwrap().revision,
        change: MembershipAction::Add {
            identity_id,
            kind: IdentityKind::Human,
            role: "member".into(),
        },
    };
    let added = f.server.service.execute_membership(manager, request).await;
    let MembershipOutcome::Participant { participant, .. } = added.unwrap() else {
        panic!("nobody was added")
    };
    participant.participant_id
}

impl Talk<'_> {
    /// All three talk, a frame each every 20 ms, while `story` runs and for
    /// half a second more.
    async fn across<T>(&mut self, story: impl std::future::Future<Output = T>) -> (Recording, T) {
        let (agent, consulted, phone) = (self.agent, self.consulted, self.phone);
        let places: Vec<(usize, Who)> = match phone {
            Some(_) => vec![(agent, Agent), (consulted, Consulted)],
            None => vec![(RA, Customer), (agent, Agent), (consulted, Consulted)],
        };
        let mut result = Recording {
            said: Vec::new(),
            heard: Vec::new(),
        };
        let mut bytes = [0; 4096];
        let mut tick = tokio::time::interval(ONE);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let story = async {
            let value = story.await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            value
        };
        tokio::pin!(story);
        let mut orders = self.orders.take();
        loop {
            let mut order = None;
            let mut listeners: Vec<_> = self.peers.iter_mut().enumerate().collect();
            listeners.retain(|(at, peer)| {
                peer.live && peer.handle != 0 && places.iter().any(|p| p.0 == *at)
            });
            let reads: Vec<_> = listeners
                .into_iter()
                .map(|(at, peer)| {
                    Box::pin(async move { (at, peer.client.receive_native_media_datagram().await) })
                })
                .collect();
            let on_phone = async {
                match phone {
                    Some(phone) => phone.media.recv_from(&mut bytes).await.unwrap().0,
                    None => std::future::pending().await,
                }
            };
            let arrived = tokio::select! {
                value = &mut story => return (result, value),
                _ = tick.tick() => None,
                asked = next(&mut orders) => {
                    order = Some(asked);
                    None
                }
                (got, _, _) = select_all(reads) => Some(got),
                length = on_phone => {
                    let payload = sip_rtp_payload(&bytes[..length], 0);
                    result.heard.extend(payload.and_then(|payload| heard(Customer, payload)));
                    continue;
                }
            };
            if let Some((action, done)) = order {
                // The agent's device asks by itself, as a person would.
                let peer = &mut self.peers[agent];
                let id = peer.id.clone();
                // The names the two fixtures gave the agent's own voice.
                let voice = match id.as_str() {
                    "initial-native" => "initial-native-audio",
                    "codec-target" => "codec-monitor",
                    other => panic!("no voice is known for {other}"),
                };
                let scope = CommandScope {
                    conversation_id: Some(self.cid.into()),
                    session_id: Some("native-session".into()),
                    connection_id: Some(id.clone()),
                    operation_id: Some(action.into()),
                    expected_revision: Some(stream_revision(self.f, &id)),
                };
                let input = json!({"action":action,"streams":[voice]});
                let asked = peer.client.send_value("connection.update", input, scope);
                let asked = asked.await.unwrap();
                // Answers to what the fixture asked before are passed over.
                let settled = loop {
                    let frame = peer.client.receive_control().await.unwrap();
                    if frame.scope(rvoip_uctp::v2::Scope::Reply) == Some(asked.as_str()) {
                        let answer = &frame.original()["payload"];
                        assert_ne!(answer["state"], "failed", "{action}: {answer}");
                        assert!(answer["problem"].is_null(), "{action}: {answer}");
                        break answer["state"] == "completed";
                    }
                };
                if !settled {
                    wait_native_operation(self.f, &self.token, self.cid, action).await;
                }
                done.send(()).unwrap();
                continue;
            }
            if let Some((at, got)) = arrived {
                if let Ok(got) = got {
                    let by = places.iter().find(|place| place.0 == at).unwrap().1;
                    let got = unpack_rtp_datagram(&got).unwrap();
                    result.heard.extend(heard(by, &got.rtp.payload));
                } else {
                    // The server ended this person's line.
                    self.peers[at].live = false;
                }
                continue;
            }
            let number = result.said.len().min(LAST);
            result.said.push(Instant::now());
            for (at, who) in &places {
                let peer = &mut self.peers[*at];
                if peer.handle == 0 {
                    continue;
                }
                peer.sequence += 1;
                let sound = pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: peer.handle,
                    seq: peer.sequence,
                    rtp: RtpMediaPayload {
                        payload: frame(*who, number).into(),
                        payload_type: 0,
                        sequence_number: peer.sequence as u16,
                        timestamp: peer.sequence * FRAME as u32,
                        ssrc: audio_probe_ssrc(*at),
                    },
                });
                // A line that was closed takes nothing. That is as good.
                let _ = peer.client.send_native_media_datagram(&sound.unwrap());
            }
            if let Some(phone) = phone {
                let sound = frame(Customer, number);
                phone.send_rtp_frame(0, sound[..].try_into().unwrap()).await;
            }
        }
    }

    /// The change of audience is asked for while the removal is being settled,
    /// so it follows at once.
    async fn changes_beside_a_removal(&mut self, change: Change) {
        let (f, cid, token) = (self.f, self.cid, self.token.clone());
        let gone = bystander(f, &token, cid).await;
        let name = format!("talk-{change:?}").to_lowercase();
        let consultation = "asked-in-private";
        let agent = (
            self.peers[self.agent].identity.clone(),
            self.peers[self.agent].participant.clone(),
            self.peers[self.agent].id.clone(),
        );
        let mut ready = prepare_connection_request(
            f,
            self.peers,
            cid,
            consultation,
            &agent.0,
            &agent.1,
            &agent.2,
            &self.retained,
            self.consulted,
        )
        .await;
        let mut operation = consultation.to_owned();
        if change != Change::Begins {
            ready
                .controller
                .transition(ready.command.clone())
                .await
                .unwrap();
            wait_state(f, &ready.key.id, consultation, false).await;
            let pair: Vec<_> = vec![(self.agent, self.consulted), (self.consulted, self.agent)];
            for (from, to) in pair {
                probe(self.peers, from, &[to], "private-opening").await;
            }
            wait_state(f, &ready.key.id, consultation, true).await;
            operation.clone_from(&name);
            let mut payload_extensions = std::collections::BTreeMap::new();
            let intent = if change == Change::EndsByReturn {
                TransitionIntent::ConsultReturn {
                    consultation_record_id: ready.record.clone(),
                    retained_connid: self.retained.clone(),
                }
            } else {
                let may = scope();
                let until = chrono::Utc::now().timestamp() + 600;
                ready.key = f.server.store.issue(&agent.0, may, until).unwrap();
                let mut config = canonical_http_config(f);
                config.credential = ready.key.token.clone();
                ready.controller = CanonicalHttpClient::open(config).await.unwrap();
                let taker = &mut self.peers[self.consulted];
                let of = CommandScope {
                    conversation_id: Some(cid.into()),
                    ..Default::default()
                };
                let offer = format!("offer-{}", taker.id);
                let policy = taker.client.operation_get(&offer, of).await.unwrap();
                let policy = serde_json::to_value(policy).unwrap()["record_id"].clone();
                payload_extensions.insert("policy_ref".to_owned(), policy);
                payload_extensions.insert(
                    "consultation_record_id".to_owned(),
                    json!(ready.record.clone()),
                );
                TransitionIntent::Handoff {
                    source_participant: agent.1.clone(),
                    target_participant: taker.participant.clone(),
                    retained_connid: self.retained.clone(),
                    candidate_connid: Some(taker.id.clone()),
                    outgoing: OutgoingDisposition::Observe,
                    role_scope: RoleScope::Session,
                    expected_conversation_revision: None,
                }
            };
            ready.command = TransitionCommand {
                operation_id: name.clone(),
                expected_revision: revision(f),
                intent,
                payload_extensions,
                ..ready.command
            };
        }
        let story = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let removal = MembershipAction::Remove {
                participant_id: gone,
                reason: None,
            };
            let change = asked(&mut ready.controller, &ready.command);
            let (held, ()) = held(f, &token, cid, "a-bystander-goes", removal, change).await;
            wait_state(f, &ready.key.id, &operation, true).await;
            held
        };
        let (talk, (saved, settled)) = self.across(story).await;
        let (before, after) = (talk.said_before(saved), talk.said_before(settled));
        println!("{change:?}, phone {}: frames {before} to {after} were said while the removal was settled", self.phone.is_some());
        for by in ALL {
            for from in ALL.into_iter().filter(|from| *from != by) {
                let numbers = talk.numbers(by, from);
                let kept = (before..after).filter(|n| numbers.contains(n)).count();
                println!(
                    "  {by:?} heard {} frames of {from:?}, {:?} to {:?}, {kept} of them from that time",
                    numbers.len(),
                    numbers.iter().min(),
                    numbers.iter().max()
                );
            }
            println!("  {by:?} heard {} frames of nobody alone", talk.strange(by));
        }
        // Else nothing waited, and the rest says nothing.
        let early: Vec<_> = talk
            .heard
            .iter()
            .filter(|heard| heard.at > saved + ONE && heard.at < settled)
            .collect();
        assert!(early.is_empty(), "heard while it was settled: {early:?}");
        assert_eq!(talk.strange(Customer), 0, "the customer heard a mixture");

        // Who may hear whom before and after, and nothing of the other time.
        let public = [(Customer, Agent), (Agent, Customer)];
        let private = [(Consulted, Agent), (Agent, Consulted)];
        let handed = [
            (Customer, Consulted),
            (Consulted, Customer),
            (Agent, Customer),
        ];
        let (first, then): (&[_], &[_]) = match change {
            Change::Begins => (&public, &private),
            Change::EndsByReturn => (&private, &public),
            Change::EndsByHandoff => (&private, &handed),
        };
        for by in ALL {
            for from in ALL.into_iter().filter(|from| *from != by) {
                let numbers = talk.numbers(by, from);
                let (was, is) = (first.contains(&(by, from)), then.contains(&(by, from)));
                let early = numbers.iter().filter(|n| **n < after).count();
                let what =
                    format!("{change:?}: {by:?} of {from:?} {numbers:?}, settled at {after}");
                assert!(was || early == 0, "heard from before the change: {what}");
                assert!(!was || early > 10, "was not heard before: {what}");
                assert!(was || is || numbers.is_empty(), "never allowed: {what}");
                // The agent stays as an observer and hears both at once, which has no number.
                let mixed = change == Change::EndsByHandoff && by == Agent;
                assert!(
                    !is || mixed || numbers.len() - early > 10,
                    "not heard afterwards: {what}"
                );
            }
        }
        // What the agent says goes to one audience or to the other.
        let (old, new) = match change {
            Change::Begins => (Customer, Consulted),
            _ => (Consulted, Customer),
        };
        if change != Change::EndsByHandoff {
            let (old, new) = (talk.numbers(old, Agent), talk.numbers(new, Agent));
            assert!(
                old.iter().max() < new.iter().min(),
                "the same frame for both audiences, or an old one late: {old:?} and {new:?}"
            );
        }
    }

    /// The agent is made a listener and a speaker again. What they said while
    /// they were a listener is never heard.
    async fn becomes_a_listener_for_a_moment(&mut self) {
        let (f, cid, token) = (self.f, self.cid, self.token.clone());
        let agent = self.peers[self.agent].participant.clone();
        let store = &f.server.store;
        let reader = store.authenticate(&token).unwrap().credential_id;
        let members = store
            .membership_snapshot(&reader, cid)
            .unwrap()
            .participants;
        let role = members.iter().find(|p| p.participant_id == agent);
        let role = role.unwrap().role.clone();
        let given = |role: &str| MembershipAction::UpdateRole {
            participant_id: agent.clone(),
            role: role.into(),
        };
        let story = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let idle = std::future::ready(());
            let ((down, _), ()) = held(f, &token, cid, "listener", given("observer"), idle).await;
            let idle = std::future::ready(());
            let (up, ()) = held(f, &token, cid, "speaker-again", given(&role), idle).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            (down, up)
        };
        let (talk, (down, (up, settled))) = self.across(story).await;
        let numbers = talk.numbers(Customer, Agent);
        let (from, to) = (talk.said_before(down), talk.said_before(up));
        println!(
            "phone {}: a listener from frame {from} to {to}, settled at {}; the customer heard {numbers:?}",
            self.phone.is_some(),
            talk.said_before(settled),
        );
        assert!(numbers.iter().filter(|n| **n < from).count() > 10);
        // The first of them can have been sent before the change was saved.
        let wrong: Vec<_> = numbers.iter().filter(|n| **n >= from && **n < to).collect();
        assert!(wrong.is_empty(), "heard from a listener: {wrong:?}");
    }
}

impl Talk<'_> {
    /// The agent mutes and talks on. Somebody else is removed, and the agent
    /// unmutes as soon as that is settled. Nothing said while muted is heard,
    /// however young it is at the unmute.
    async fn is_muted_for_a_moment(&mut self) {
        let (f, cid, token) = (self.f, self.cid, self.token.clone());
        let gone = bystander(f, &token, cid).await;
        let (orders, taken) = tokio::sync::mpsc::unbounded_channel();
        self.orders = Some(taken);
        let asks = |action| {
            let (done, answered) = tokio::sync::oneshot::channel();
            orders.send((action, done)).unwrap();
            answered
        };
        let story = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            asks("mute").await.unwrap();
            let muted = Instant::now();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let removal = MembershipAction::Remove {
                participant_id: gone,
                reason: None,
            };
            let idle = std::future::ready(());
            let (held, ()) = held(f, &token, cid, "a-bystander-goes", removal, idle).await;
            let unmuted = Instant::now();
            asks("unmute").await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            (muted, held, unmuted)
        };
        let (talk, (muted, (saved, settled), unmuted)) = self.across(story).await;
        let numbers = talk.numbers(Customer, Agent);
        let (from, to) = (talk.said_before(muted), talk.said_before(unmuted));
        let (held_from, held_to) = (talk.said_before(saved), talk.said_before(settled));
        println!(
            "phone {}: muted from frame {from} to {to}, the removal was settled from {held_from} to {held_to}; the customer heard {numbers:?}",
            self.phone.is_some(),
        );
        assert!(
            to >= from + 5 && held_to > held_from,
            "nothing was said while muted"
        );
        assert!(unmuted.duration_since(saved) < Duration::from_millis(200));
        assert!(numbers.iter().filter(|n| **n < from).count() > 10);
        assert!(
            numbers.iter().filter(|n| **n >= to).count() > 10,
            "not heard again"
        );
        let wrong: Vec<_> = numbers.iter().filter(|n| **n >= from && **n < to).collect();
        assert!(
            wrong.is_empty(),
            "heard what was said while muted: {wrong:?}"
        );
    }
}

async fn exercise(talk: &mut Talk<'_>, case: Case) {
    match case {
        Case::Talk(change) => talk.changes_beside_a_removal(change).await,
        Case::ListenerForAMoment => talk.becomes_a_listener_for_a_moment().await,
        Case::MutedForAMoment => talk.is_muted_for_a_moment().await,
    }
}

async fn on_a_device(case: Case) {
    let (f, mut peers, cid) = public_call().await;
    // Only a call in which both were heard can be handed on.
    probe(&mut peers, RA, &[PA], "kept-private-forward").await;
    probe(&mut peers, PA, &[RA], "kept-private-reverse").await;
    let both = f
        .server
        .service
        .session_activation_for_test(&cid, "native-session", 2);
    let (view, _, _) = both.await.unwrap();
    assert_eq!(view.state, "active");
    let handoff = case == Case::Talk(Change::EndsByHandoff);
    let (name, index) = ("kept-private-consulted", 201);
    let owner = &mut peers[PA].client;
    let asked = enroll_scoped(&f, owner, &cid, name, index, false, handoff).await;
    peers.push(asked);
    let retained = peers[RA].id.clone();
    let mut talk = Talk {
        f: &f,
        cid: &cid,
        phone: None,
        peers: &mut peers,
        agent: PA,
        consulted: CA,
        retained,
        token: f.client.credential.clone(),
        orders: None,
    };
    exercise(&mut talk, case).await;
    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
}

pub(super) async fn on_a_phone(
    f: Fixture,
    phone: PeerSip,
    mut peers: Vec<Peer>,
    retained: String,
    cid: &str,
    case: Case,
) {
    stopped::forget_what_arrived(&phone, &mut peers).await;
    let token = peers[GIVES].config.as_ref().unwrap().credential.clone();
    let mut talk = Talk {
        f: &f,
        cid,
        phone: Some(&phone),
        peers: &mut peers,
        agent: GIVES,
        consulted: TAKES,
        retained,
        token,
        orders: None,
    };
    exercise(&mut talk, case).await;
    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
}

const ENDS: Case = Case::Talk(Change::EndsByReturn);
const HANDED: Case = Case::Talk(Change::EndsByHandoff);
const BEGINS: Case = Case::Talk(Change::Begins);

/// The cases of the shared phone fixture, by the name of their signal.
pub(super) fn case(signal: &str) -> Option<Case> {
    Some(match signal {
        "private-talk-ends-beside-a-removal" => ENDS,
        "private-talk-handed-beside-a-removal" => HANDED,
        "private-talk-begins-beside-a-removal" => BEGINS,
        "listener-for-a-moment" => Case::ListenerForAMoment,
        "muted-for-a-moment" => Case::MutedForAMoment,
        _ => return None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_said_in_private_is_heard_when_the_talk_ends_beside_a_removal() {
    on_a_device(ENDS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_said_in_private_is_heard_after_a_handoff_beside_a_removal() {
    on_a_device(HANDED).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_sound_crosses_when_a_private_talk_begins_beside_a_removal() {
    on_a_device(BEGINS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_listener_says_is_not_heard_when_they_may_speak_again() {
    on_a_device(Case::ListenerForAMoment).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_said_in_private_is_heard_on_a_phone_when_the_talk_ends_beside_a_removal() {
    run("private-talk-ends-beside-a-removal").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_said_in_private_is_heard_on_a_phone_after_a_handoff_beside_a_removal() {
    run("private-talk-handed-beside-a-removal").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_sound_crosses_when_a_private_talk_begins_beside_a_removal_and_a_phone() {
    run("private-talk-begins-beside-a-removal").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_listener_says_is_not_heard_on_a_phone_when_they_may_speak_again() {
    run("listener-for-a-moment").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_somebody_says_while_muted_is_not_heard_when_they_unmute() {
    on_a_device(Case::MutedForAMoment).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_somebody_says_while_muted_is_not_heard_on_a_phone_when_they_unmute() {
    run("muted-for-a-moment").await;
}
