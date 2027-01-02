//! Current packet authority after captured handoff, independent of old work.
use super::*;
use crate::changed_rows::Changed as _;
use crate::NativeMediaOrigin;
use connect_protocol::transitions::{
    OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
};
use std::sync::Arc;

mod after_a_private_talk;

#[test]
fn handoff_caller_projection_uses_the_authorized_controller_without_a_native_controller_connection()
{
    let (f, sources, original) = handoff_custody::fixture(OutgoingDisposition::Observe);
    f.store
        .execute_operation_action(
            &f.admin,
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "release-first-handoff".into(),
                target_operation_id: original.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap();
    let identity = f.store.revalidate(&f.keys[3]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.handoff".into());
    let controller = f.store.issue(&identity, scope, crate::now() + 600).unwrap();
    let command = TransitionCommand {
        operation_id: "non-native-controller-handoff".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: original.request().connection_id.clone(),
        expected_revision: 3,
        intent: original.request().intent.clone(),
        payload_extensions: original.request().payload_extensions.clone(),
    };
    f.store
        .admit_transition_command(&controller.id, command.clone())
        .unwrap();
    let origin = f
        .store
        .native_handoff_origin(&controller.id, command)
        .unwrap();
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    assert_eq!(read.caller().actor.participant_id, f.pids[3]);
    assert_ne!(
        read.caller().actor.participant_id,
        sources[0].participant_id()
    );
    assert!(read.caller().present);
    drop(read);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &controller.id).unwrap();
    assert!(f.store.try_native_handoff_read(&origin, &sources).is_err());
    assert!(f.store.try_native_media_read(&sources[0], None).is_ok());
}
#[test]
fn handoff_lifetime_keeps_current_audio_pairs_without_reusing_the_old_caller_grant() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    // The actual role observation governs the pending metadata interval too.
    let pending = f.store.try_native_media_read(&sources[0], None).unwrap();
    assert_eq!(pending.target().presence_role, "observer");
    drop(pending);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    for (to, from) in [(1, 2), (2, 1)] {
        assert!(f
            .store
            .try_native_media_read(&sources[to], Some(&sources[from]))
            .unwrap()
            .permits_subscriptions());
    }
    assert!(f.store.try_native_media_read(&sources[0], None).is_err());
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
}
#[test]
fn handoff_lifetime_current_permissions_do_not_retire_a_healthy_retained_peer() {
    for restriction in ["handoff", "member", "subscribe"] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
        f.store.complete_native_handoff(&receipt).unwrap().unwrap();
        match restriction {
            "handoff" => f.drop_operation(&f.keys[2], "session.handoff"),
            "subscribe" => f.drop_operation(&f.keys[2], "stream.subscribe"),
            // Recipients are fixed at issue. The person's membership can end.
            _ => f.removed_from_the_call(2),
        }
        assert!(f.store.try_native_media_read(&sources[1], None).is_ok());
        let receive = f
            .store
            .try_native_media_read(&sources[2], Some(&sources[1]));
        assert!(
            receive.is_err() || !receive.unwrap().permits_subscriptions(),
            "{restriction}"
        );
    }
}
#[test]
fn handoff_lifetime_unknown_submission_denies_packets_without_claiming_physical_retirement() {
    fn require_pending<T>(observation: connect_protocol::Result<T>) {
        let problem = observation
            .err()
            .expect("pending handoff lent current lifetime or packet authority");
        assert_eq!(problem.code, "handoff-pending", "{problem:?}");
    }

    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let attempt = handoff_custody::begin(&f, lease);
    // These assertions verify attribution semantics. Keep the test thread's
    // exact clock stamp stable through each immediate observation.
    let _clock = crate::test_clock::Clock::at(crate::now());
    require_pending(f.store.try_native_media_read(&sources[1], None));
    require_pending(f.store.try_native_connection_current(&sources[1]));
    f.store.native_handoff_uncertain(attempt).unwrap();
    require_pending(
        f.store
            .try_native_media_read(&sources[2], Some(&sources[1])),
    );
    require_pending(f.store.try_native_connection_current(&sources[2]));
    let state: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM current_native_connections WHERE id=?1",
            [sources[1].connection_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "ready");
}
#[test]
fn handoff_lifetime_promotes_only_current_human_audio_and_keeps_private_provenance_after_source_departure(
) {
    let (f, public, candidate, private, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    for index in [0, 2] {
        let mut scope = f.store.revalidate(&f.keys[index]).unwrap().scope;
        scope.operations.push("session.handoff".into());
        f.set_operations(&f.keys[index], &scope.operations);
    }
    let sources = vec![
        public[0].clone(),
        public[1].clone(),
        candidate.clone(),
        public[2].clone(),
    ];
    f.engage_session();
    let command = TransitionCommand {
        operation_id: "private-human-takes-over".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(public[0].connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Handoff {
            source_participant: f.pids[0].clone(),
            target_participant: f.pids[2].clone(),
            retained_connid: public[1].connection_id().into(),
            candidate_connid: Some(candidate.connection_id().into()),
            outgoing: OutgoingDisposition::Leave,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(candidate.offer_record_id())),
            ("consultation_record_id".into(), json!(private.record_id())),
        ]),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Leave);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    f.removed_from_the_call(0);
    for (to, from) in [(1, 2), (2, 1)] {
        assert!(f
            .store
            .try_native_media_read(&sources[to], Some(&sources[from]))
            .unwrap()
            .permits_subscriptions());
    }
    assert!(f
        .store
        .try_native_media_read(&public[2], Some(&candidate))
        .is_err());
    assert!(f
        .store
        .record_session_transcript(
            "session",
            "retained-private-history",
            "user",
            "final",
            "private marker"
        )
        .is_err());
    assert!(super::super::private_consultation::private_partner(
        &f.store.connection().unwrap(),
        candidate.connection_id()
    )
    .unwrap()
    .is_some());
}

/// The fourth person joins the public call and may take and give calls.
fn one_more_agent(f: &mut Fixture) -> Arc<NativeMediaOrigin> {
    let identity = f.store.revalidate(&f.keys[3]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.handoff".into(), "stream.subscribe".into()]);
    f.keys[3] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    consultation_reads::ready(f, 3)
}

/// Whether this person may plan to hand the first source's call to the third.
fn may_hand_over(
    f: &Fixture,
    issuer: usize,
    name: &str,
    roles: [&Arc<NativeMediaOrigin>; 3],
    scene: &[Arc<NativeMediaOrigin>],
) -> bool {
    let revision = f.runtime_session().session.topology_revision;
    let sources = roles.map(Arc::clone);
    let mut command = handoff_reads::command(f, &sources, OutgoingDisposition::Observe, revision);
    command.operation_id = name.into();
    f.store
        .admit_transition_command(&f.keys[issuer], command.clone())
        .unwrap();
    let origin = f
        .store
        .native_handoff_origin(&f.keys[issuer], command)
        .unwrap();
    f.store.try_native_handoff_read(&origin, scene).is_ok()
}

/// A private invitation alone gives nobody a call to hand over, not even one
/// between two people that nobody holds.
#[test]
fn a_colleague_who_is_only_asked_in_private_has_nothing_to_hand_over() {
    let (mut f, mut scene, guest, _, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    for index in [1, 2] {
        handoff_reads::add_policy(&f, index);
    }
    let last = one_more_agent(&mut f);
    // The caller's second device is outside the private talk.
    let request = f.enrolled_request(1, "callers-second-device");
    let free = consultation_reads::ready_request(&f, 1, request);
    scene.extend([&guest, &last, &free].map(Arc::clone));
    f.engage_session();
    let roles = [&guest, &last, &free];
    assert!(!may_hand_over(&f, 2, "from-the-guest", roles, &scene));
}

/// While somebody else talks in private, the caller they hold cannot be handed
/// over by a third agent, who is party to none of it.
#[test]
fn an_unrelated_private_talk_still_holds_its_caller() {
    let (mut f, mut scene, guest, _, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    handoff_reads::add_policy(&f, 2);
    scene.push(guest);
    scene.push(one_more_agent(&mut f));
    f.engage_session();
    let [_, held, second_device, _, last] = &scene[..] else {
        unreachable!()
    };
    let roles = [last, held, second_device];
    assert!(!may_hand_over(
        &f,
        3,
        "takes-the-held-caller",
        roles,
        &scene
    ));
}

/// The first agent holds a caller and talks to a colleague in private. A last
/// agent is in the call as well. Everyone may take and give calls.
struct PrivateTalk {
    f: Fixture,
    first: Arc<NativeMediaOrigin>,
    caller: Arc<NativeMediaOrigin>,
    /// The connection through which the colleague was asked in private.
    colleague: Arc<NativeMediaOrigin>,
    /// The colleague's ordinary one, in the same call.
    second_device: Arc<NativeMediaOrigin>,
    last: Arc<NativeMediaOrigin>,
    record: String,
}

impl PrivateTalk {
    fn new() -> Self {
        let (mut f, public, colleague, private, _, receipt) =
            consultation_audiences::established_fixture();
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        f.store.complete_native_consultation(&receipt).unwrap();
        for index in [0, 2] {
            handoff_reads::add_policy(&f, index);
            let mut operations = f.store.revalidate(&f.keys[index]).unwrap().scope.operations;
            operations.push("operation.cancel".into());
            f.set_operations(&f.keys[index], &operations);
        }
        let last = one_more_agent(&mut f);
        f.engage_session();
        let [first, caller, second_device] = [0, 1, 2].map(|index| public[index].clone());
        Self {
            f,
            first,
            caller,
            colleague,
            second_device,
            last,
            record: private.record_id().into(),
        }
    }

    /// Everyone, in the order in which the colleague hands the call on.
    fn onward(&self) -> [Arc<NativeMediaOrigin>; 5] {
        [
            &self.colleague,
            &self.caller,
            &self.last,
            &self.first,
            &self.second_device,
        ]
        .map(Arc::clone)
    }

    /// Everyone, in the order in which the first agent hands the call to `to`.
    fn away(&self, to: &Arc<NativeMediaOrigin>) -> Vec<Arc<NativeMediaOrigin>> {
        let named = [&self.first, &self.caller, to].map(Arc::clone);
        let others = self
            .onward()
            .into_iter()
            .filter(|port| !named.iter().any(|one| Arc::ptr_eq(one, port)));
        named.iter().cloned().chain(others).collect()
    }

    /// Ask to hand the first source's call to the third.
    fn ask(
        &self,
        issuer: usize,
        name: &str,
        sources: &[Arc<NativeMediaOrigin>],
        ends_the_talk: bool,
    ) -> crate::NativeHandoffOrigin {
        let revision = self.f.runtime_session().session.topology_revision;
        let mut command =
            handoff_reads::command(&self.f, sources, OutgoingDisposition::Observe, revision);
        command.operation_id = name.into();
        if ends_the_talk {
            command
                .payload_extensions
                .insert("consultation_record_id".into(), json!(self.record));
        }
        let key = &self.f.keys[issuer];
        self.f
            .store
            .admit_transition_command(key, command.clone())
            .unwrap();
        self.f.store.native_handoff_origin(key, command).unwrap()
    }

    fn cancel(&self, issuer: usize, name: &str) {
        self.f
            .store
            .execute_operation_action(
                &self.f.keys[issuer],
                connect_protocol::transitions::OperationAction::Cancel {
                    operation_id: format!("cancel-{name}"),
                    target_operation_id: name.into(),
                    reason: None,
                },
            )
            .unwrap();
    }

    /// The first agent gives the call to `to`, which ends the private talk.
    /// Returns the handoff and the plan that it carried out.
    fn taken_by(
        &self,
        to: &Arc<NativeMediaOrigin>,
    ) -> (crate::NativeHandoffOrigin, serde_json::Value) {
        let scene = self.away(to);
        let taken = self.ask(0, "takes-over", &scene, true);
        let plan = handoff_custody::plan(&self.f, &scene, &taken, OutgoingDisposition::Observe);
        let receipt = handoff_roles::capture(&self.f, &scene, &taken, OutgoingDisposition::Observe);
        self.f
            .store
            .complete_native_handoff(&receipt)
            .unwrap()
            .unwrap();
        (taken, plan)
    }

    /// How the colleague hands the call on after `before` gave it to them.
    fn onward_plan(
        &self,
        passed: &crate::NativeHandoffOrigin,
        before: &serde_json::Value,
    ) -> serde_json::Value {
        let onward = self.onward();
        let mut plan =
            handoff_custody::plan(&self.f, &onward, passed, OutgoingDisposition::Observe);
        // The first agent observed the audience that this handoff consumes.
        plan["receivers"][self.first.runtime_connection_id()] = json!([]);
        // An outgoing observer keeps observing on every device they have.
        let ports = [&self.last, &self.caller].map(|port| port.runtime_connection_id());
        let mut group = plan["private_connections"].as_array().unwrap().clone();
        group.push(json!(self.second_device.runtime_connection_id()));
        group.sort_by_key(|id| id.as_str().unwrap().to_owned());
        plan["private_connections"] = json!(group);
        plan["receivers"][self.second_device.runtime_connection_id()] = json!(ports);
        moved_on(&mut plan, before, &onward, 1);
        plan
    }

    fn start(
        &self,
        origin: &crate::NativeHandoffOrigin,
        scene: &[Arc<NativeMediaOrigin>],
        plan: &serde_json::Value,
    ) -> crate::NativeHandoffAttempt {
        let read = self.f.store.try_native_handoff_read(origin, scene).unwrap();
        let lease = self
            .f
            .store
            .prepare_native_handoff(read, plan.clone())
            .unwrap()
            .unwrap();
        handoff_custody::begin(&self.f, lease)
    }

    /// Record what Core did. The Session has not decided the handoff yet.
    fn applied(
        &self,
        attempt: crate::NativeHandoffAttempt,
        origin: &crate::NativeHandoffOrigin,
        scene: &[Arc<NativeMediaOrigin>],
        plan: &serde_json::Value,
    ) -> crate::NativeHandoffApplied {
        let observed = handoff_custody::observation(scene, origin, plan);
        let metadata =
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
        let receipt = attempt.applied(observed, metadata).unwrap();
        self.f
            .store
            .record_native_handoff_applied(&receipt)
            .unwrap();
        receipt
    }

    /// The colleague, who got the call, hands it to the last agent.
    fn pass_on(&self, before: &serde_json::Value) {
        let onward = self.onward();
        let passed = self.ask(2, "passes-on", &onward, false);
        let plan = self.onward_plan(&passed, before);
        let attempt = self.start(&passed, &onward, &plan);
        let receipt = self.applied(attempt, &passed, &onward, &plan);
        self.f
            .store
            .complete_native_handoff(&receipt)
            .unwrap()
            .unwrap();
    }
}

#[test]
fn returned_worker_releases_an_unlinked_onward_move_without_prepared_scopes() {
    let talk = PrivateTalk::new();
    let (_, before) = talk.taken_by(&talk.colleague);
    let onward = talk.onward();
    let store = &talk.f.store;
    let refused = talk.ask(2, "not-this-time", &onward, false);
    let plan = talk.onward_plan(&refused, &before);
    let read = store.try_native_handoff_read(&refused, &onward).unwrap();
    let lease = store.prepare_native_handoff(read, plan).unwrap().unwrap();
    assert!(!lease.has_prepared_writer_scopes());
    assert!(store.refuse_unstarted_native_handoff(&lease).unwrap());
    // No phantom switch or held reservation prevents the real onward move.
    talk.pass_on(&before);
}

#[test]
fn returned_worker_cannot_settle_a_handoff_linked_to_a_private_talk() {
    let talk = PrivateTalk::new();
    let scene = talk.away(&talk.colleague);
    let handoff = talk.ask(0, "linked-handoff", &scene, true);
    let lease = handoff_custody::prepare(&talk.f, &scene, &handoff, OutgoingDisposition::Observe);
    assert!(lease.session_owner_reservation().is_none());
    assert!(!talk
        .f
        .store
        .refuse_unstarted_native_handoff(&lease)
        .unwrap());
    // The consultation's own switch can still Begin on this exact lease.
    let _attempt = handoff_custody::begin(&talk.f, lease);
}

/// Each completed handoff moves every port that was there by one revision.
fn moved_on(
    plan: &mut serde_json::Value,
    before: &serde_json::Value,
    ports: &[Arc<NativeMediaOrigin>],
    handoffs: u64,
) {
    for port in ports {
        let id = port.runtime_connection_id();
        let revision = before["expected_receiver_revisions"][id].as_u64().unwrap();
        plan["expected_receiver_revisions"][id] = json!(revision + handoffs);
    }
}

/// When someone else asks in private later, the two who once talked in private
/// are bystanders. They are a private pair only until the handoff that ended
/// their talk, also when both are still in the call afterwards.
#[test]
fn two_who_once_talked_in_private_are_ordinary_bystanders_of_a_later_talk() {
    let talk = PrivateTalk::new();
    let partners = || {
        [&talk.first, &talk.colleague, &talk.last]
            .map(|port| talk.f.store.other_private_partner_for_test(port).unwrap())
    };
    let [first, colleague] =
        [&talk.first, &talk.colleague].map(|port| Some(port.connection_id().to_owned()));
    assert_eq!(partners(), [colleague, first, None], "they still talk");
    let (_, before) = talk.taken_by(&talk.colleague);
    assert_eq!(partners(), [None, None, None], "the handoff ended the talk");
    talk.pass_on(&before);
    assert_eq!(partners(), [None, None, None], "nor after another handoff");
}

/// The colleague who was asked in private got the call. Their old invitation
/// is spent, so they may hand the call to somebody else like anyone. Before
/// that handoff the very same invitation still keeps them private.
#[test]
fn an_agent_who_got_the_call_in_private_can_pass_it_on() {
    let talk = PrivateTalk::new();
    let onward = talk.onward();
    let store = &talk.f.store;
    let early = talk.ask(2, "too-early", &onward, false);
    assert!(
        store.try_native_handoff_read(&early, &onward).is_err(),
        "the private colleague does not have the call yet"
    );
    talk.cancel(2, "too-early");

    let (_, before) = talk.taken_by(&talk.colleague);
    talk.pass_on(&before);
    let mut heard = Vec::new();
    for (to, target) in onward.iter().enumerate() {
        for (from, source) in onward.iter().enumerate() {
            if to != from && store.try_native_media_read(target, Some(source)).is_ok() {
                heard.push((to, from));
            }
        }
    }
    // The caller and the last agent talk. The colleague listens to both on
    // each device, and the first agent hears nobody.
    assert_eq!(heard, [(0, 1), (0, 2), (1, 2), (2, 1), (4, 1), (4, 2)]);
}

/// The first agent takes the call back on a new connection. Their old one and
/// both of the colleague's were in earlier audiences and have no part in it.
#[test]
fn whoever_an_earlier_handoff_left_behind_hears_nobody_after_the_next() {
    let talk = PrivateTalk::new();
    let (_, before) = talk.taken_by(&talk.colleague);
    talk.pass_on(&before);
    let (f, last, caller) = (&talk.f, &talk.last, &talk.caller);
    let request = f.enrolled_request(0, "first-agents-new-connection");
    let fresh = consultation_reads::ready_request(f, 0, request);
    let left = [&talk.colleague, &talk.second_device];
    let back = [last, caller, &fresh, left[0], left[1], &talk.first].map(Arc::clone);
    let returned = talk.ask(3, "gives-back", &back, false);
    let mut plan = handoff_custody::plan(f, &back, &returned, OutgoingDisposition::Observe);
    moved_on(&mut plan, &before, &talk.onward(), 2);
    let left = left.map(|port| port.runtime_connection_id());
    let prepare = |plan: &serde_json::Value| {
        let read = f.store.try_native_handoff_read(&returned, &back).unwrap();
        f.store.prepare_native_handoff(read, plan.clone())
    };
    for (hears, port) in [(left[0], left[1]), (left[1], left[0])] {
        for speaker in [
            port,
            last.runtime_connection_id(),
            caller.runtime_connection_id(),
        ] {
            let mut leak = plan.clone();
            leak["receivers"][hears] = json!([speaker]);
            leak["receivers"][port] = json!([]);
            assert!(
                prepare(&leak).is_err(),
                "{hears} would still hear {speaker}"
            );
        }
    }
    for port in left {
        plan["receivers"][port] = json!([]);
    }
    assert!(prepare(&plan).unwrap().is_some());
}

/// A spent invitation lets its connection give the call away once more. It
/// never lets the call come back to that same connection.
#[test]
fn a_spent_invitation_does_not_bring_the_call_back_to_its_connection() {
    let talk = PrivateTalk::new();
    let (_, before) = talk.taken_by(&talk.colleague);
    talk.pass_on(&before);
    let back = [
        &talk.last,
        &talk.caller,
        &talk.colleague,
        &talk.first,
        &talk.second_device,
    ]
    .map(Arc::clone);
    let returned = talk.ask(3, "gives-back", &back, false);
    let refused = talk.f.store.try_native_handoff_read(&returned, &back);
    assert_eq!(refused.err().unwrap().code, "forbidden");
}

/// One caller is in one unfinished handoff at most. Nobody can ask for a second
/// one before the first has an outcome, and what Core is carrying out cannot be
/// planned again either.
#[test]
fn a_caller_is_never_in_two_unfinished_handoffs() {
    let talk = PrivateTalk::new();
    let (_, before) = talk.taken_by(&talk.colleague);
    let onward = talk.onward();
    let store = &talk.f.store;
    let one = talk.ask(2, "passes-on", &onward, false);
    // The colleague asks again, for somebody else. The last agent asks for the
    // same caller on behalf of the colleague.
    let [colleague, caller, last, first, second_device] = onward.each_ref();
    let elsewhere = [colleague, caller, first, last, second_device].map(Arc::clone);
    let second_is_refused = |when: &str| {
        for (issuer, scene) in [(2, &elsewhere), (2, &onward), (3, &onward)] {
            let revision = talk.f.runtime_session().session.topology_revision;
            let mut command =
                handoff_reads::command(&talk.f, scene, OutgoingDisposition::Observe, revision);
            command.operation_id = format!("second-by-{issuer}-{when}");
            let refused = store.admit_transition_command(&talk.f.keys[issuer], command);
            assert_eq!(refused.err().unwrap().code, "conflict", "{when}");
        }
    };
    second_is_refused("accepted");
    let plan = talk.onward_plan(&one, &before);
    let attempt = talk.start(&one, &onward, &plan);
    second_is_refused("started");
    let again = store.try_native_handoff_read(&one, &onward);
    assert_eq!(again.err().unwrap().code, "handoff-pending");
    let receipt = talk.applied(attempt, &one, &onward, &plan);
    second_is_refused("applied");
    store.complete_native_handoff(&receipt).unwrap().unwrap();
}

/// An invitation is spent only by the handoff that ended the talk and gave the
/// call to the invited connection itself, and only once that has completed.
#[test]
fn only_the_handoff_that_gave_them_the_call_spends_an_invitation() {
    use crate::runtime_membership::topology::attempts::occupancy::{self, Lookup};
    let talk = PrivateTalk::new();
    let store = &talk.f.store;
    let runtime = store.runtime_epoch();
    let spent = |record: &str, port: &NativeMediaOrigin| {
        let c = store.connection().unwrap();
        occupancy::admitted_from(&c, runtime, "session", record, port.connection_id()).unwrap()
    };
    // The talk holds the caller until the handoff that ends it completes.
    let released = || {
        let c = store.connection().unwrap();
        match occupancy::ended_beside(&c, runtime, "session", talk.caller.connection_id()).unwrap()
        {
            Lookup::Mounted(ended) => ended.contains(&talk.record),
            Lookup::Historical => panic!("no Session ledger"),
        }
    };
    let onward = talk.onward();
    let early = talk.ask(2, "too-early", &onward, false);
    let plan = handoff_custody::plan(&talk.f, &onward, &early, OutgoingDisposition::Observe);
    let kept_private = |handoff| {
        store
            .private_floor_blocks_for_test(&talk.colleague, handoff, &plan)
            .unwrap()
    };
    assert!(kept_private(&early));
    talk.cancel(2, "too-early");

    let scene = talk.away(&talk.colleague);
    let taken = talk.ask(0, "takes-over", &scene, true);
    let steps = handoff_custody::plan(&talk.f, &scene, &taken, OutgoingDisposition::Observe);
    let unfinished = |when: &str| {
        assert!(!spent(&talk.record, &talk.colleague), "{when}");
        assert!(!released(), "{when}");
        assert!(kept_private(&early), "{when}");
    };
    unfinished("accepted");
    let attempt = talk.start(&taken, &scene, &steps);
    unfinished("started");
    let receipt = talk.applied(attempt, &taken, &scene, &steps);
    unfinished("applied");
    store.complete_native_handoff(&receipt).unwrap().unwrap();

    assert!(released() && spent(&talk.record, &talk.colleague));
    assert!(!spent("another-talk", &talk.colleague));
    for port in [&talk.first, &talk.caller, &talk.second_device, &talk.last] {
        assert!(!spent(&talk.record, port), "they were never invited");
    }
    let next = talk.ask(2, "passes-on", &onward, false);
    assert!(!kept_private(&next));
}

/// A talk that ended before a handoff says nothing about the audience of that
/// handoff. Whoever listened after it is closed out by the next one.
#[test]
fn an_older_returned_talk_does_not_reopen_a_later_audience() {
    let (mut f, command, key, _, sources) = consultation_returns::fixture_full();
    let (lease, _) = consultation_returns::prepared(&f, command, &key, &sources);
    let plan = lease.plan().unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    let observed = consultation_returns::observation(&plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    f.retire_offer(&sources[3]);
    f.store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .unwrap();
    for index in [0, 2] {
        handoff_reads::add_policy(&f, index);
    }
    let last = one_more_agent(&mut f);
    f.engage_session();
    let [first, caller, second] = [0, 1, 2].map(|index| sources[index].clone());

    let scene = [&first, &caller, &second, &last].map(Arc::clone);
    let revision = f.runtime_session().session.topology_revision;
    let mut command = handoff_reads::command(&f, &scene, OutgoingDisposition::Observe, revision);
    command.operation_id = "gives-away".into();
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let given = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let before = handoff_custody::plan(&f, &scene, &given, OutgoingDisposition::Observe);
    let receipt = handoff_roles::capture(&f, &scene, &given, OutgoingDisposition::Observe);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();

    let scene = [&second, &caller, &last, &first].map(Arc::clone);
    let revision = f.runtime_session().session.topology_revision;
    let mut command = handoff_reads::command(&f, &scene, OutgoingDisposition::Observe, revision);
    command.operation_id = "passes-on".into();
    f.store
        .admit_transition_command(&f.keys[2], command.clone())
        .unwrap();
    let passed = f.store.native_handoff_origin(&f.keys[2], command).unwrap();
    let mut plan = handoff_custody::plan(&f, &scene, &passed, OutgoingDisposition::Observe);
    moved_on(&mut plan, &before, &scene, 1);
    let prepare = |plan: &serde_json::Value| {
        let read = f.store.try_native_handoff_read(&passed, &scene).unwrap();
        f.store.prepare_native_handoff(read, plan.clone())
    };
    let listener = first.runtime_connection_id();
    for speaker in [&second, &caller, &last] {
        let mut leak = plan.clone();
        leak["receivers"][listener] = json!([speaker.runtime_connection_id()]);
        assert!(prepare(&leak).is_err(), "the first agent still listens");
    }
    plan["receivers"][listener] = json!([]);
    assert!(prepare(&plan).unwrap().is_some());
}

/// A private leg keeps its original offer when a handoff makes it public. No
/// Session offer stands behind its routes, so a later role change must still
/// reach them.
#[test]
fn a_demoted_private_leg_loses_the_routes_its_handoff_installed() {
    private_leg_joins(false);
}

/// The cut seals its routes under roles it is about to give. If the Session
/// owner gives another role first, those routes never start, not even when
/// the expected role follows.
#[test]
fn a_role_given_before_the_handoff_ends_its_sealed_routes() {
    private_leg_joins(true);
}

fn private_leg_joins(overtaken: bool) {
    use connect_protocol::session_control::Action;
    let (f, public, candidate, private, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store.complete_native_consultation(&receipt).unwrap();
    for index in [0, 2] {
        let mut scope = f.store.revalidate(&f.keys[index]).unwrap().scope;
        scope.operations.push("session.handoff".into());
        f.set_operations(&f.keys[index], &scope.operations);
    }
    let sources = vec![
        public[0].clone(),
        public[1].clone(),
        candidate.clone(),
        public[2].clone(),
    ];
    f.engage_session();
    let command = TransitionCommand {
        operation_id: "private-human-joins".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(public[0].connection_id().into()),
        expected_revision: 4,
        intent: TransitionIntent::Handoff {
            source_participant: f.pids[0].clone(),
            target_participant: f.pids[2].clone(),
            retained_connid: public[1].connection_id().into(),
            candidate_connid: Some(candidate.connection_id().into()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::collections::BTreeMap::from([
            ("policy_ref".into(), json!(candidate.offer_record_id())),
            ("consultation_record_id".into(), json!(private.record_id())),
        ]),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let publish = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: None,
    };
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let plan = lease.plan().unwrap();
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    // The cut seals these under roles the Session owner has not given yet.
    let edge = |target: &Arc<NativeMediaOrigin>, source: Option<&Arc<NativeMediaOrigin>>| {
        crate::NativeEstablishedRouteRequest {
            target: target.clone(),
            source: source.cloned(),
            footprint: crate::EstablishedRtpFootprint {
                target: audio.clone(),
                source: source.map(|_| audio.clone()),
            },
        }
    };
    let staged = f
        .store
        .stage_native_handoff_rtp_cut(
            &attempt.admission(),
            &cut,
            vec![
                edge(&candidate, None),
                edge(&public[1], Some(&candidate)),
                edge(&public[0], Some(&public[1])),
            ],
        )
        .unwrap()
        .into_iter()
        .map(|permit| permit.into_binding(()))
        .collect::<Vec<_>>();
    drop(cut);
    if overtaken {
        for (id, role) in [("another-role", "guest"), ("expected-role", "observer")] {
            assert!(staged[2].admit().is_ok() == (role == "guest"));
            let revision = f.runtime_session().session.topology_revision;
            let change = Action::Role {
                participant_id: f.pids[0].clone(),
                role: role.into(),
            };
            f.session_control(0, id, revision, change).unwrap();
            assert!(staged[2].admit().is_err(), "role {role} kept the route");
            assert!(staged[2].is_terminal());
        }
        return;
    }
    let observed = handoff_custody::observation(&sources, &origin, &plan);
    let receipt = attempt
        .applied(
            observed.clone(),
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed),
        )
        .unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    for (index, route) in staged.iter().enumerate() {
        assert!(route.admit().is_ok(), "the given role ended route {index}");
    }
    let install = |origin: &crate::NativeMediaOrigin| {
        f.store
            .try_install_native_selected_rtp(origin, None, &publish, |_| Ok(()))
            .unwrap()
    };
    let (demoted, other) = (install(&candidate), install(&public[1]));
    assert!(demoted.admit().is_ok() && other.admit().is_ok());
    let queued = demoted.packet_epoch();
    let revision = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    let participant_id = candidate.participant_id().into();
    f.session_control(
        0,
        "demote-joined-human",
        revision,
        Action::Role {
            participant_id,
            role: "observer".into(),
        },
    )
    .unwrap();
    assert!(
        !queued.current(),
        "queued media outlived the publisher role"
    );
    assert!(demoted.admit().is_err());
    assert!(staged[0].admit().is_err() && staged[1].admit().is_err());
    assert!(staged[0].is_terminal() && staged[1].is_terminal());
    assert!(other.admit().is_ok() && staged[2].admit().is_ok());
    assert!(
        f.store
            .try_install_native_selected_rtp(&candidate, None, &publish, |_| Ok(()))
            .is_err(),
        "an observer published"
    );
    let listen = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: Some(audio.clone()),
    };
    assert!(f
        .store
        .try_install_native_selected_rtp(&candidate, Some(&public[1]), &listen, |_| Ok(()))
        .unwrap()
        .admit()
        .is_ok());
    let restored = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    f.session_control(
        0,
        "restore-joined-human",
        restored,
        Action::Role {
            participant_id: candidate.participant_id().into(),
            role: "participant".into(),
        },
    )
    .unwrap();
    assert!(!queued.current() && staged[0].admit().is_err());
    let last = install(&candidate);
    assert!(last.admit().is_ok());
    // The role changes after this installation read the old one.
    let role = |id: &str, role: &str| {
        let revision = f
            .store
            .session_view(&f.keys[0], &f.cid, "session")
            .unwrap()
            .topology_revision;
        let participant_id = candidate.participant_id().into();
        let role = role.into();
        let change = Action::Role {
            participant_id,
            role,
        };
        f.session_control(0, id, revision, change).unwrap();
    };
    let late = f
        .store
        .try_install_native_selected_rtp(&candidate, None, &publish, |_| {
            role("demote-during-installation", "observer");
            Ok(())
        });
    assert!(
        late.map_or(true, |route| route.admit().is_err()),
        "an installation outlived the role it read"
    );
    assert!(last.admit().is_err());
    role("restore-after-installation", "participant");
    let last = install(&candidate);
    assert!(last.admit().is_ok());
    let revision = f
        .store
        .session_view(&f.keys[0], &f.cid, "session")
        .unwrap()
        .topology_revision;
    f.session_control(
        2,
        "joined-human-leaves",
        revision,
        Action::Leave {
            participant_id: candidate.participant_id().into(),
        },
    )
    .unwrap();
    assert!(last.admit().is_err() && last.is_terminal());
}
