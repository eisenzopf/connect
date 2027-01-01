//! A handoff that keeps a caller on a phone. Store facts and prepared routes
//! only; no SIP packet and no switch is claimed.
use super::*;
use crate::{
    NativeHandoffAdmission, NativeHandoffApplied, NativeHandoffAttempt, NativeHandoffLease,
    NativeHandoffOrigin, NativeHandoffRead, NativeMediaOrigin, SipAudienceOrigin, SipCutPeer,
    SipCutPermit, SipHandoffRequest,
};
use connect_protocol::transitions::{OperationState, OutgoingDisposition, TransitionIntent};
use std::sync::Arc;

const GIVES: usize = 0;
const PHONE: usize = 1;
const TAKES: usize = 2;
const COLLEAGUE: usize = 3;

/// An agent, a caller on a phone and the AI that takes the call. Person 3
/// accepted the call too and has no connection.
pub(super) struct Call {
    pub(super) f: Fixture,
    pub(super) gives: Arc<NativeMediaOrigin>,
    pub(super) takes: Arc<NativeMediaOrigin>,
    pub(super) phone: Arc<crate::InitialTelephoneMediaOrigin>,
    /// The credential of the route the phone was called on.
    pub(super) route: String,
    /// Whose credential asks for the next handoff.
    giver: usize,
    /// Those a finished handoff left out of the next one, oldest first.
    former: Vec<Arc<NativeMediaOrigin>>,
    /// Connected, and no party to the first handoff.
    beside: Option<Arc<NativeMediaOrigin>>,
}

fn endpoint(
    f: &Fixture,
    actor: usize,
    name: &str,
    address: &str,
    transport: EndpointTransport,
) -> String {
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: name.into(),
                identity_id: identity,
                device: DeviceSpec {
                    id: format!("{name}-device"),
                    kind: "telephone".into(),
                    platform: "isolated-store-fixture".into(),
                },
                transport,
                address: address.into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("signal-trunk".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    verify_endpoint(&f.store, &f.admin, &endpoint_id);
    endpoint_id
}

pub(super) fn call() -> Call {
    answered_call(false)
}

/// With `later`, the AI joins only by an invitation of its own, which the
/// phone was not called for.
fn answered_call(later: bool) -> Call {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    let offer = json!({"audio":["opus"],"video":["vp8"]});
    let (invited, accepting): (&[usize], &[usize]) = if later {
        (&[PHONE, COLLEAGUE], &[COLLEAGUE])
    } else {
        (&[PHONE, TAKES, COLLEAGUE], &[TAKES, COLLEAGUE])
    };
    let mut f = Fixture::provisioned_accepting(
        (dir, store),
        vec!["audio".into(), "video".into()],
        [
            IdentityKind::External,
            IdentityKind::Ai,
            IdentityKind::System,
        ],
        None,
        "voice",
        offer.clone(),
        json!({"audio":["opus"]}),
        invited,
        accepting,
    );
    if later {
        let participants = vec![f.pids[TAKES].clone()];
        let invite = Action::Invite {
            participants,
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: offer.clone(),
        };
        f.session_control(GIVES, "invite-later", 1, invite).unwrap();
        let capabilities = json!({"audio":["opus"]});
        f.session_control(TAKES, "accept-later", 2, Action::Accept { capabilities })
            .unwrap();
    }
    for actor in 0..4 {
        let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        scope
            .operations
            .extend(["dtmf.send".into(), "dtmf.receive".into()]);
        if actor != PHONE {
            scope.operations.push("session.handoff".into());
        }
        f.keys[actor] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let gives = consultation_reads::ready(&f, GIVES);
    let takes = consultation_reads::ready(&f, TAKES);
    let number = endpoint(
        &f,
        PHONE,
        "caller-phone",
        "+15555550111",
        EndpointTransport::Telephone,
    );
    let host = f.store.revalidate(&f.admin).unwrap().identity_id;
    let route = f
        .store
        .issue(&host, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let invite = Request {
        operation_id: "invite".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: invited.iter().map(|&i| f.pids[i].clone()).collect(),
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: offer,
        },
    };
    let phone = native_stream_authority::answered(&f, invite, number, &f.keys[PHONE], &route);
    f.engage_session();
    Call {
        f,
        gives,
        takes,
        phone,
        route,
        giver: GIVES,
        former: Vec::new(),
        beside: None,
    }
}

impl Call {
    fn phones(&self) -> Vec<SipAudienceOrigin> {
        vec![SipAudienceOrigin::Initial(self.phone.clone())]
    }
    fn devices(&self) -> Vec<Arc<NativeMediaOrigin>> {
        let mut all = self.former.clone();
        all.extend([self.gives.clone(), self.takes.clone()]);
        all.extend(self.beside.clone());
        all
    }
    fn handoff(&self, disposition: OutgoingDisposition) -> NativeHandoffOrigin {
        self.handoff_of(self.phone.connection_id(), disposition)
    }
    fn handoff_of(&self, kept: &str, disposition: OutgoingDisposition) -> NativeHandoffOrigin {
        let revision = self.f.runtime_session().session.topology_revision;
        let mut command = handoff_reads::command(
            &self.f,
            &[self.gives.clone(), self.gives.clone(), self.takes.clone()],
            disposition,
            revision,
        );
        command.operation_id = format!("handoff-{}", self.former.len());
        let TransitionIntent::Handoff {
            retained_connid, ..
        } = &mut command.intent
        else {
            unreachable!()
        };
        *retained_connid = kept.into();
        self.f
            .store
            .admit_transition_command(&self.f.keys[self.giver], command.clone())
            .unwrap();
        self.f
            .store
            .native_handoff_origin(&self.f.keys[self.giver], command)
            .unwrap()
    }
    fn read(&self, origin: &NativeHandoffOrigin) -> Result<NativeHandoffRead> {
        self.f
            .store
            .try_handoff_read_with_phones_for_test(origin, &self.devices(), &self.phones())
    }
    fn ids(&self) -> [&str; 3] {
        [
            self.gives.runtime_connection_id(),
            self.phone.runtime_connection_id(),
            self.takes.runtime_connection_id(),
        ]
    }
    fn plan(&self, origin: &NativeHandoffOrigin, disposition: OutgoingDisposition) -> Value {
        let [old, remote, new] = self.ids();
        let observes = disposition == OutgoingDisposition::Observe;
        let mut group = std::collections::BTreeSet::from([remote, new]);
        let mut outgoing = vec![];
        if observes {
            group.insert(old);
            outgoing = vec![remote, new];
        }
        let made = self.former.len() as u64;
        let mut receivers = json!({old:outgoing,remote:[new],new:[remote]});
        let mut revisions = json!({remote:1 + made});
        for former in &self.former {
            let former = former.runtime_connection_id();
            receivers[former] = json!([]);
        }
        for device in self.devices() {
            revisions[device.runtime_connection_id()] = json!(1 + made);
        }
        json!({"operation_id":origin.record_id(),"audience_revision":made,
            "private_connections":group,"receivers":receivers,"activate_muted":null,
            "expected_receiver_revisions":revisions,
            "handoff":{"outgoing":old,"incoming":new,"retained":remote,
                "participant_revision":1 + made,"incoming_role":self.role(self.giver),
                "disposition":disposition}})
    }
    fn role(&self, actor: usize) -> String {
        let c = self.f.store.connection().unwrap();
        crate::runtime_membership::adapters::roster(&c, "session")
            .unwrap()
            .into_iter()
            .find(|m| m.participant == self.f.pids[actor])
            .unwrap()
            .role
    }
    fn prepare(
        &self,
        origin: &NativeHandoffOrigin,
        disposition: OutgoingDisposition,
    ) -> NativeHandoffLease {
        let plan = self.plan(origin, disposition);
        let read = self.read(origin).unwrap();
        self.f
            .store
            .prepare_native_handoff(read, plan)
            .unwrap()
            .unwrap()
    }
    fn begin(&self, lease: NativeHandoffLease) -> (NativeHandoffAttempt, NativeHandoffRead) {
        let read = self.f.store.native_handoff_attempt_read(&lease).unwrap();
        self.f.store.begin_native_handoff(lease, read).unwrap()
    }
    /// Core made the switch and the Store has saved that, but not yet its result.
    fn switched(
        &self,
        origin: &NativeHandoffOrigin,
        attempt: NativeHandoffAttempt,
        disposition: OutgoingDisposition,
    ) -> NativeHandoffApplied {
        let [old, remote, new] = self.ids();
        let leaves = disposition == OutgoingDisposition::Leave;
        let next = 2 + self.former.len() as u64;
        let mut revisions = json!({remote:next});
        for device in self.devices() {
            revisions[device.runtime_connection_id()] = json!(next);
        }
        let observed = json!({"operation_id":origin.record_id(),"audience_revision":next - 1,
            "receiver_revisions":revisions,"restored":false,
            "departed_connections":[],"participant_replacement":null,
            "participant_handoff":{"session":"session","operation_id":origin.record_id(),
                "correlation_id":origin.record_id(),"revision":next,
                "outgoing":self.gives.participant_id(),"outgoing_epoch":self.gives.membership_epoch(),
                "incoming":self.takes.participant_id(),"incoming_epoch":self.takes.membership_epoch(),
                "outgoing_role":if leaves {Value::Null} else {json!("observer")},
                "incoming_role":self.role(self.giver),"retained":remote,"admitted":new,
                "retired":if leaves {json!([old])} else {json!([])}}});
        let metadata =
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
        let receipt = attempt.applied(observed, metadata).unwrap();
        self.f
            .store
            .record_native_handoff_applied(&receipt)
            .unwrap();
        receipt
    }
    /// A whole handoff in which the former agent stays to listen.
    pub(super) fn hand_on(&self) {
        let disposition = OutgoingDisposition::Observe;
        let origin = self.handoff(disposition);
        let (attempt, read) = self.begin(self.prepare(&origin, disposition));
        drop(read);
        let receipt = self.switched(&origin, attempt, disposition);
        let done = self.f.store.complete_native_handoff(&receipt).unwrap();
        assert_eq!(done.unwrap().state, OperationState::Completed);
    }
    fn route(&self, device: usize, phone_receives: bool) -> SipHandoffRequest {
        let native = if device == GIVES {
            self.gives.clone()
        } else {
            self.takes.clone()
        };
        SipHandoffRequest {
            phone: SipCutPeer::Initial(self.phone.clone()),
            native,
            native_audio: crate::EstablishedRtpFormat::new("audio", "opus").unwrap(),
            phone_receives,
        }
    }
    fn stage(
        &self,
        admission: &NativeHandoffAdmission,
        read: &NativeHandoffRead,
        device: usize,
        phone_receives: bool,
    ) -> Result<SipCutPermit> {
        self.f
            .store
            .stage_native_handoff_sip_cut(admission, read, &[self.route(device, phone_receives)])
            .map(|mut permits| permits.pop().unwrap())
    }
    fn revoke(&self, credential: &str) {
        let admin = self.f.store.revalidate(&self.f.admin).unwrap();
        self.f.store.revoke(&admin, credential).unwrap();
    }
    /// The credential stays valid and may no longer address anyone.
    fn reach_nobody(&self, credential: &str) {
        let store = &self.f.store;
        let owner = store.revalidate(credential).unwrap().identity_id;
        let writer = store
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &owner,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        let c = store.connection_with_authority(&writer).unwrap();
        crate::identity::direct::Directory::restrict_for_test(&c, credential, false);
    }
    /// How many people the AI on the call writes for.
    fn written_for(&self, provider: &str) -> usize {
        self.f
            .store
            .try_native_assistant_context_read(&self.takes, &self.f.keys[TAKES], provider)
            .unwrap()
            .audience()
            .len()
    }
    /// Who may read what is written down of this connection after a handoff.
    fn readers(&self, runtime: &str) -> Option<std::collections::BTreeSet<String>> {
        let c = self.f.store.connection().unwrap();
        crate::connection_control::handoff_preparation::handed_audience(&c, "session", runtime)
            .unwrap()
            .map(|people| people.into_iter().map(|(person, _)| person).collect())
    }
    /// Whether this device gets the phone's keys, and whether it may send it any.
    fn keys(&self, device: &Arc<NativeMediaOrigin>) -> [bool; 2] {
        use crate::InitialTelephoneSignalDirection::{FromTelephone, ToTelephone};
        [FromTelephone, ToTelephone].map(|direction| {
            let read = self.f.store.try_initial_telephone_native_signal_read(
                self.phone.clone(),
                device.clone(),
                direction,
            );
            match read {
                Ok(read) => read.current(),
                Err(error) => {
                    assert_eq!(error.code, "forbidden");
                    false
                }
            }
        })
    }
    fn allow(&self, actor: usize, without: &str) {
        let key = &self.f.keys[actor];
        let mut operations = self.f.store.revalidate(key).unwrap().scope.operations;
        operations.retain(|operation| operation != without);
        self.f.set_operations(key, &operations);
    }
}

#[test]
fn somebody_the_phone_was_not_called_for_neither_gets_its_keys_nor_sends_any() {
    let call = answered_call(true);
    assert_eq!(call.keys(&call.gives), [true, true], "who called the phone");
    assert_eq!(call.keys(&call.takes), [false, false], "not invited to it");
}

#[test]
fn phone_handoff_read_gives_the_phone_to_the_next_agent_and_a_listener_only() {
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        let call = call();
        let origin = call.handoff(disposition);
        let read = call.read(&origin).unwrap();
        assert!(read.current() && read.keeps_phone());
        let phone = call.phone.connection_id();
        let (gives, takes) = (call.gives.connection_id(), call.takes.connection_id());
        assert!(read.sip(phone).unwrap().current());
        assert!(read.sip_receive(takes, phone).is_some());
        assert!(read.sip_send(phone, takes).is_some());
        assert_eq!(
            read.sip_receive(gives, phone).is_some(),
            disposition == OutgoingDisposition::Observe
        );
        assert!(
            read.sip_send(phone, gives).is_none(),
            "the former agent reaches the phone"
        );
        let selection = read.into_selection().unwrap();
        assert!(selection.read(&call.f.store).unwrap().keeps_phone());
    }
}

#[test]
fn phone_handoff_read_ends_with_the_call_and_with_every_right_it_rests_on() {
    for change in [
        "number",
        "route",
        "number-reach",
        "route-reach",
        "caller",
        "next",
        "agent",
        "member",
        "observe",
    ] {
        let call = call();
        let origin = call.handoff(OutgoingDisposition::Observe);
        let selection = call.read(&origin).unwrap().into_selection().unwrap();
        assert!(selection.read(&call.f.store).is_ok());
        match change {
            "number" => call.revoke(&call.f.keys[PHONE]),
            "route" => call.revoke(&call.route),
            // Neither credential of the phone may speak for the other.
            "number-reach" => call.reach_nobody(&call.f.keys[PHONE]),
            "route-reach" => call.reach_nobody(&call.route),
            // The caller may no longer be sent anything.
            "caller" => call.allow(PHONE, "stream.subscribe"),
            "next" => call.allow(TAKES, "stream.subscribe"),
            "agent" => call.revoke(&call.f.keys[GIVES]),
            "member" => drop(call.f.remove_member(PHONE)),
            "observe" => call.allow(GIVES, "session.observation"),
            _ => unreachable!(),
        }
        assert!(selection.read(&call.f.store).is_err(), "{change}");
        assert!(call.read(&origin).is_err(), "{change}, read again");
    }
}

#[test]
fn phone_handoff_read_accounts_for_every_phone_and_refuses_one_that_gives_or_takes() {
    let call = call();
    let origin = call.handoff(OutgoingDisposition::Observe);
    let store = &call.f.store;
    // The caller's phone was left out, or named twice.
    let read = |phones: &[SipAudienceOrigin]| {
        store
            .try_handoff_read_with_phones_for_test(&origin, &call.devices(), phones)
            .map(drop)
            .map_err(|error| error.code)
    };
    assert!(read(&[]).is_err());
    let twice = [call.phones(), call.phones()].concat();
    assert_eq!(read(&twice).unwrap_err(), "telephone-audience-unsupported");
    assert!(read(&call.phones()).is_ok());
}

#[test]
fn a_handoff_of_someone_else_is_refused_while_a_phone_is_in_the_call() {
    let call = call();
    let kept = consultation_reads::ready(&call.f, 3);
    let origin = call.handoff_of(kept.connection_id(), OutgoingDisposition::Observe);
    let devices = [call.devices(), vec![kept]].concat();
    let read = |phones: &[SipAudienceOrigin]| {
        call.f
            .store
            .try_handoff_read_with_phones_for_test(&origin, &devices, phones)
            .map(drop)
            .map_err(|error| error.code)
    };
    assert_eq!(
        read(&call.phones()).unwrap_err(),
        "telephone-audience-unsupported"
    );
    // Not naming the phone does not hide it.
    assert_eq!(read(&[]).unwrap_err(), "authority-unavailable");
}

#[test]
fn phone_handoff_routes_are_staged_for_the_started_attempt_only() {
    let call = call();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let origin = call.handoff(OutgoingDisposition::Observe);
    let lease = call.prepare(&origin, OutgoingDisposition::Observe);
    let (attempt, read) = call.begin(lease);
    let admission = attempt.admission();
    for (device, phone_receives) in [(TAKES, true), (TAKES, false), (GIVES, false)] {
        assert!(
            call.stage(&admission, &read, device, phone_receives)
                .is_ok(),
            "device {device}, phone hears {phone_receives}"
        );
    }
    assert!(
        call.stage(&admission, &read, GIVES, true).is_err(),
        "the former agent was given a route to the phone"
    );
    // The same route twice in one switch.
    let twice = [call.route(TAKES, true), call.route(TAKES, true)];
    assert!(call
        .f
        .store
        .stage_native_handoff_sip_cut(&admission, &read, &twice)
        .is_err());
}

#[test]
fn phone_handoff_route_ends_when_a_right_ends_and_needs_no_database_while_it_lasts() {
    for change in ["number", "route", "next"] {
        let call = call();
        let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
        let origin = call.handoff(OutgoingDisposition::Observe);
        let lease = call.prepare(&origin, OutgoingDisposition::Observe);
        let (attempt, read) = call.begin(lease);
        let admission = attempt.admission();
        let to_phone = call
            .stage(&admission, &read, TAKES, true)
            .unwrap()
            .into_binding(());
        let from_phone = call
            .stage(&admission, &read, TAKES, false)
            .unwrap()
            .into_binding(());
        drop(read);
        let packets = [to_phone.packet_epoch(), from_phone.packet_epoch()];
        let current = || {
            to_phone.admit().is_ok()
                && from_phone.admit().is_ok()
                && packets.iter().all(|packet| packet.current())
        };
        assert!(current());
        // Every packet of the route is judged without SQL and without the
        // Conversation's writer.
        let writer = call.f.controlled_conversation_writer(TAKES);
        let held = call
            .f
            .store
            .with_exclusive_sql_held_for_test(|| (0..64).all(|_| current()))
            .unwrap();
        assert!(held, "a held database stopped the audio");
        drop(writer);
        match change {
            "number" => call.revoke(&call.f.keys[PHONE]),
            "route" => call.revoke(&call.route),
            "next" => call.revoke(&call.f.keys[TAKES]),
            _ => unreachable!(),
        }
        assert!(!current(), "{change}");
        assert!(packets.iter().all(|packet| !packet.current()), "{change}");
    }
}

#[test]
fn phone_handoff_completes_from_its_own_record() {
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        let call = call();
        let origin = call.handoff(disposition);
        let lease = call.prepare(&origin, disposition);
        assert_eq!(call.keys(&call.gives), [true, true], "its agent so far");
        let provider = endpoint(&call.f, TAKES, "ai", "ai", EndpointTransport::VapiVoice);
        assert_eq!(call.written_for(&provider), 4, "everyone hears the AI");
        let (attempt, read) = call.begin(lease);
        drop(read);
        // Who gets a key is open until the outcome of the switch is known.
        for device in [&call.gives, &call.takes] {
            let direction = crate::InitialTelephoneSignalDirection::FromTelephone;
            let undecided = call.f.store.try_initial_telephone_native_signal_read(
                call.phone.clone(),
                device.clone(),
                direction,
            );
            assert_eq!(undecided.unwrap_err().code, "handoff-pending");
        }
        if disposition == OutgoingDisposition::Leave {
            call.f.retire_offer(&call.gives);
        }
        let [old, remote, new] = call.ids();
        let leaves = disposition == OutgoingDisposition::Leave;
        assert_eq!(call.readers(new), None, "nobody was handed over yet");
        let receipt = call.switched(&origin, attempt, disposition);
        let done = call
            .f
            .store
            .complete_native_handoff(&receipt)
            .unwrap()
            .expect("a switch that was made completes");
        assert_eq!(done.state, OperationState::Completed);
        let result = done.result.unwrap();
        assert_eq!(
            result["retained_connection_ids"],
            json!([call.phone.connection_id()])
        );
        assert_eq!(
            result["admitted_connection_ids"],
            json!([call.takes.connection_id()])
        );
        // An AI writes down what it hears, the one that takes the call and the
        // one that stays to listen. Those of this handoff may read it, and
        // nobody else in the call.
        for heard in [old, remote, new] {
            assert_eq!(
                call.readers(heard),
                Some(
                    [GIVES, PHONE, TAKES]
                        .map(|actor| call.f.pids[actor].clone())
                        .into()
                )
            );
        }
        // An agent who left reads nothing new, but keeps what was already written.
        let still_here = if leaves { 2 } else { 3 };
        assert_eq!(call.written_for(&provider), still_here);
        // Keys go the way the sound goes.
        assert_eq!(call.keys(&call.takes), [true, true]);
        if !leaves {
            assert_eq!(call.keys(&call.gives), [true, false]);
        }
    }
}

#[test]
fn only_the_last_handoff_says_who_gets_the_keys_of_the_phone() {
    let mut call = call();
    call.beside = Some(consultation_reads::ready(&call.f, COLLEAGUE));
    call.hand_on();
    assert_eq!(call.keys(&call.gives), [true, false], "listens");
    assert_eq!(call.keys(&call.takes), [true, true], "the new agent");
    // The new agent passes the call on, and stays to listen as well.
    call.former.push(call.gives.clone());
    call.gives = std::mem::replace(&mut call.takes, call.beside.take().unwrap());
    call.giver = TAKES;
    call.hand_on();
    assert_eq!(call.keys(&call.former[0]), [false, false], "left out");
    assert_eq!(call.keys(&call.gives), [true, false], "listens now");
    assert_eq!(call.keys(&call.takes), [true, true], "the colleague");
}

#[test]
fn a_switch_that_was_made_finishes_whatever_ends_right_after_it() {
    for change in ["new-login", "new-gone", "former-gone", "number", "route"] {
        let call = call();
        let disposition = OutgoingDisposition::Observe;
        let origin = call.handoff(disposition);
        let (attempt, read) = call.begin(call.prepare(&origin, disposition));
        drop(read);
        let receipt = call.switched(&origin, attempt, disposition);
        match change {
            "new-login" => call.revoke(&call.f.keys[TAKES]),
            "new-gone" => {
                call.revoke(&call.f.keys[TAKES]);
                call.f.retire_offer(&call.takes);
            }
            "former-gone" => {
                call.revoke(&call.f.keys[GIVES]);
                call.f.retire_offer(&call.gives);
            }
            "number" => call.revoke(&call.f.keys[PHONE]),
            "route" => call.revoke(&call.route),
            _ => unreachable!(),
        }
        let done = call.f.store.complete_native_handoff(&receipt).unwrap();
        assert_eq!(
            done.map(|done| done.state),
            Some(OperationState::Completed),
            "{change}"
        );
    }
}

/// Whoever the next handoff leaves out loses the sound of the phone at once,
/// although their own rights are unchanged and nobody asks the database.
#[test]
fn a_later_handoff_ends_the_phone_route_of_the_listener_it_leaves_out() {
    let mut call = call();
    call.beside = Some(consultation_reads::ready(&call.f, COLLEAGUE));
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let disposition = OutgoingDisposition::Observe;
    let origin = call.handoff(disposition);
    let (attempt, read) = call.begin(call.prepare(&origin, disposition));
    let listens = call
        .stage(&attempt.admission(), &read, GIVES, false)
        .unwrap()
        .into_binding(());
    let packet = listens.packet_epoch();
    assert!(
        call.stage(&attempt.admission(), &read, GIVES, true)
            .is_err(),
        "the caller hears an agent who only listens"
    );
    let speaks = call
        .stage(&attempt.admission(), &read, TAKES, true)
        .unwrap()
        .into_binding(());
    let spoken = speaks.packet_epoch();
    drop(read);
    let receipt = call.switched(&origin, attempt, disposition);
    let store = &call.f.store;
    store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert!(
        listens.admit().is_ok() && packet.current(),
        "the former agent stays to listen"
    );
    assert!(
        speaks.admit().is_ok() && spoken.current(),
        "the caller hears the new agent"
    );
    // The new agent passes the call on to a colleague.
    call.former.push(call.gives.clone());
    call.gives = std::mem::replace(&mut call.takes, call.beside.take().unwrap());
    call.giver = TAKES;
    call.hand_on();
    assert!(!packet.current(), "a packet still reached the first agent");
    assert!(listens.admit().is_err(), "the old route was admitted again");
    assert!(
        !spoken.current() && speaks.admit().is_err(),
        "the caller still heard the agent who passed the call on"
    );
}
