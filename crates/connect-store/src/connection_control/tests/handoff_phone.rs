//! A handoff that keeps a caller on a phone. Store facts and prepared routes
//! only; no SIP packet and no switch is claimed.
use super::*;
use crate::{
    NativeHandoffAdmission, NativeHandoffAttempt, NativeHandoffLease, NativeHandoffOrigin,
    NativeHandoffRead, NativeMediaOrigin, SipAudienceOrigin, SipCutPeer, SipCutPermit,
    SipHandoffRequest,
};
use connect_protocol::transitions::{OperationState, OutgoingDisposition, TransitionIntent};
use std::sync::Arc;

const GIVES: usize = 0;
const PHONE: usize = 1;
const TAKES: usize = 2;

/// An agent, a caller on a phone and the person who takes the call. Person 3
/// accepted the call too and has no connection.
pub(super) struct Call {
    pub(super) f: Fixture,
    pub(super) gives: Arc<NativeMediaOrigin>,
    pub(super) takes: Arc<NativeMediaOrigin>,
    pub(super) phone: Arc<crate::InitialTelephoneMediaOrigin>,
    /// The credential of the route the phone was called on.
    pub(super) route: String,
}

fn endpoint(f: &Fixture, actor: usize, name: &str, address: &str) -> String {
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
                transport: EndpointTransport::Telephone,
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
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    let offer = json!({"audio":["opus"],"video":["vp8"]});
    let mut f = Fixture::provisioned_accepting(
        (dir, store),
        vec!["audio".into(), "video".into()],
        [
            IdentityKind::External,
            IdentityKind::Human,
            IdentityKind::System,
        ],
        None,
        "voice",
        offer.clone(),
        json!({"audio":["opus"]}),
        &[2, 3],
    );
    for actor in 0..4 {
        let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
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
    let number = endpoint(&f, PHONE, "caller-phone", "+15555550111");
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
            participants: f.pids[1..].to_vec(),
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
    }
}

impl Call {
    fn phones(&self) -> Vec<SipAudienceOrigin> {
        vec![SipAudienceOrigin::Initial(self.phone.clone())]
    }
    fn devices(&self) -> Vec<Arc<NativeMediaOrigin>> {
        vec![self.gives.clone(), self.takes.clone()]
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
        let TransitionIntent::Handoff {
            retained_connid, ..
        } = &mut command.intent
        else {
            unreachable!()
        };
        *retained_connid = kept.into();
        self.f
            .store
            .admit_transition_command(&self.f.keys[GIVES], command.clone())
            .unwrap();
        self.f
            .store
            .native_handoff_origin(&self.f.keys[GIVES], command)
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
        json!({"operation_id":origin.record_id(),"audience_revision":0,
            "private_connections":group,
            "receivers":{old:outgoing,remote:[new],new:[remote]},
            "activate_muted":null,
            "expected_receiver_revisions":{old:1,remote:1,new:1},
            "handoff":{"outgoing":old,"incoming":new,"retained":remote,
                "participant_revision":1,"incoming_role":self.role(GIVES),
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
    /// The switch as Core reports it, saved and completed.
    fn complete(
        &self,
        origin: &NativeHandoffOrigin,
        attempt: NativeHandoffAttempt,
        plan: &Value,
        [old, new]: [&Arc<NativeMediaOrigin>; 2],
    ) {
        let revisions = plan["expected_receiver_revisions"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(id, r)| (id.clone(), json!(r.as_u64().unwrap() + 1)))
            .collect::<serde_json::Map<_, _>>();
        let handoff = &plan["handoff"];
        let observed = json!({"operation_id":origin.record_id(),
            "audience_revision":plan["audience_revision"].as_u64().unwrap() + 1,
            "receiver_revisions":revisions,"restored":false,
            "departed_connections":[],"participant_replacement":null,
            "participant_handoff":{"session":"session","operation_id":origin.record_id(),
                "correlation_id":origin.record_id(),
                "revision":handoff["participant_revision"].as_u64().unwrap() + 1,
                "outgoing":old.participant_id(),"outgoing_epoch":old.membership_epoch(),
                "incoming":new.participant_id(),"incoming_epoch":new.membership_epoch(),
                "outgoing_role":"observer","incoming_role":handoff["incoming_role"],
                "retained":self.phone.runtime_connection_id(),
                "admitted":new.runtime_connection_id(),"retired":[]}});
        let metadata =
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
        let receipt = attempt.applied(observed, metadata).unwrap();
        let store = &self.f.store;
        store.record_native_handoff_applied(&receipt).unwrap();
        store.complete_native_handoff(&receipt).unwrap().unwrap();
    }
    /// The first handoff, whose former agent stays to listen.
    pub(super) fn hand_over(&self) {
        let origin = self.handoff(OutgoingDisposition::Observe);
        let plan = self.plan(&origin, OutgoingDisposition::Observe);
        let (attempt, read) = self.begin(self.prepare(&origin, OutgoingDisposition::Observe));
        drop(read);
        self.complete(&origin, attempt, &plan, [&self.gives, &self.takes]);
    }
    fn allow(&self, actor: usize, without: &str) {
        let key = &self.f.keys[actor];
        let mut operations = self.f.store.revalidate(key).unwrap().scope.operations;
        operations.retain(|operation| operation != without);
        self.f.set_operations(key, &operations);
    }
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
        let (attempt, read) = call.begin(lease);
        drop(read);
        if disposition == OutgoingDisposition::Leave {
            call.f.retire_offer(&call.gives);
        }
        let [old, remote, new] = call.ids();
        let leaves = disposition == OutgoingDisposition::Leave;
        let observed = json!({"operation_id":origin.record_id(),"audience_revision":1,
            "receiver_revisions":{old:2,remote:2,new:2},"restored":false,
            "departed_connections":[],"participant_replacement":null,
            "participant_handoff":{"session":"session","operation_id":origin.record_id(),
                "correlation_id":origin.record_id(),"revision":2,
                "outgoing":call.gives.participant_id(),"outgoing_epoch":call.gives.membership_epoch(),
                "incoming":call.takes.participant_id(),"incoming_epoch":call.takes.membership_epoch(),
                "outgoing_role":if leaves {Value::Null} else {json!("observer")},
                "incoming_role":call.role(GIVES),"retained":remote,"admitted":new,
                "retired":if leaves {json!([old])} else {json!([])}}});
        let receipt = attempt
            .applied(
                observed.clone(),
                crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed),
            )
            .unwrap();
        call.f
            .store
            .record_native_handoff_applied(&receipt)
            .unwrap();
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
        // An AI that takes the call writes down what the caller says. Those of
        // this handoff may read it, and nobody else in the call.
        let c = call.f.store.connection().unwrap();
        let readers: std::collections::BTreeSet<_> =
            crate::runtime_membership::topology::attempts::receivers::current(&c, "session", new)
                .unwrap()
                .into_iter()
                .map(|(participant, _)| participant)
                .collect();
        assert_eq!(
            readers,
            [GIVES, PHONE, TAKES]
                .map(|actor| call.f.pids[actor].clone())
                .into()
        );
    }
}

/// Whoever the next handoff leaves out loses the sound of the phone at once,
/// although their own rights are unchanged and nobody asks the database.
#[test]
fn a_later_handoff_ends_the_phone_route_of_the_listener_it_leaves_out() {
    let call = call();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let origin = call.handoff(OutgoingDisposition::Observe);
    let plan = call.plan(&origin, OutgoingDisposition::Observe);
    let lease = call.prepare(&origin, OutgoingDisposition::Observe);
    let (attempt, read) = call.begin(lease);
    let admission = attempt.admission();
    let listens = call
        .stage(&admission, &read, GIVES, false)
        .unwrap()
        .into_binding(());
    let packet = listens.packet_epoch();
    drop(read);
    call.complete(&origin, attempt, &plan, [&call.gives, &call.takes]);
    assert!(
        listens.admit().is_ok() && packet.current(),
        "the former agent stays to listen"
    );

    // The second agent hands the caller to a third one.
    let store = &call.f.store;
    let third = consultation_reads::ready(&call.f, 3);
    let revision = call.f.runtime_session().session.topology_revision;
    let mut command = handoff_reads::command(
        &call.f,
        &[call.takes.clone(), call.takes.clone(), third.clone()],
        OutgoingDisposition::Observe,
        revision,
    );
    command.operation_id = "passes-on".into();
    let TransitionIntent::Handoff {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = call.phone.connection_id().into();
    let key = &call.f.keys[TAKES];
    store
        .admit_transition_command(key, command.clone())
        .unwrap();
    let onward = store.native_handoff_origin(key, command).unwrap();
    let [first, remote, old] = call.ids();
    let new = third.runtime_connection_id();
    let group = std::collections::BTreeSet::from([old, remote, new]);
    let plan = json!({"operation_id":onward.record_id(),"audience_revision":1,
        "private_connections":group,
        "receivers":{first:[],old:[remote,new],remote:[new],new:[remote]},
        "activate_muted":null,
        "expected_receiver_revisions":{first:2,old:2,remote:2,new:1},
        "handoff":{"outgoing":old,"incoming":new,"retained":remote,
            "participant_revision":2,"incoming_role":call.role(TAKES),
            "disposition":"observe"}});
    let devices = [call.devices(), vec![third.clone()]].concat();
    let read = store
        .try_handoff_read_with_phones_for_test(&onward, &devices, &call.phones())
        .unwrap();
    let lease = store
        .prepare_native_handoff(read, plan.clone())
        .unwrap()
        .unwrap();
    let (attempt, read) = call.begin(lease);
    drop(read);
    call.complete(&onward, attempt, &plan, [&call.takes, &third]);
    assert!(!packet.current(), "a packet still reached the first agent");
    assert!(listens.admit().is_err(), "the old route was admitted again");
}
