use super::*;
use serde_json::json;

pub(super) fn fresh() -> Index {
    Index::new(Seal::new_from_slice(&[1; 32]).unwrap())
}
pub(super) fn admit() -> Mutation {
    Mutation {
        record: "native-root".into(),
        tenant: 1,
        actor: 2,
        room: 3,
        epoch: 4,
        ordinal: 1,
        previous: None,
        at: 100,
        name: "offer".into(),
        change: Change::Admit {
            admission: Box::new(Admission {
                tenant: "tenant".into(),
                issuer: "actor".into(),
                operation: "offer".into(),
                command: "connection.offer".into(),
                session: "session".into(),
                conversation: "room".into(),
                connection: "candidate".into(),
                participant: "participant".into(),
                epoch: 4,
                generation: 1,
                expected: Some(0),
                digest: "a".repeat(64),
                intent: "{}".into(),
                credential: "credential".into(),
                key: "key".into(),
                device: "device".into(),
                runtime: "runtime".into(),
                source_expires: 200,
                expires: 130,
                resources: vec!["actor".into()],
                source: Source::Offer {
                    preparation: "prepare".into(),
                    endpoint: "endpoint".into(),
                    core: "core".into(),
                },
            }),
            dispatch: None,
            problem: None,
        },
        media: None,
        audience: vec![Delivery {
            recipient_k: 2,
            membership_epoch: Some(4),
            projection: 1,
        }],
    }
}
fn entry(index: &Index, data: Mutation) -> Entry {
    let signed = Signed {
        seal: data.sign(&index.signer).unwrap(),
        data,
    };
    Entry {
        seq: signed.data.ordinal as i64,
        fact: signed
            .data
            .fact(serde_json::to_vec(&signed).unwrap())
            .unwrap(),
    }
}
pub(super) fn step(index: &Index, change: Change, media: Option<Media>) -> Mutation {
    let prior = index.entries.read().unwrap().records["native-root"].clone();
    let mut next = Mutation {
        change,
        media,
        previous: Some(prior.seal),
        ordinal: prior.n + 1,
        at: prior.record.updated_at + 1,
        audience: vec![],
        ..admit()
    };
    next.name = if let Change::Cancel(d) = &next.change {
        d.operation.clone()
    } else {
        next.event()
    };
    next
}
pub(super) fn begin() -> Change {
    Change::Begin(Dispatch {
        effect: "effect".into(),
        attempt: "attempt".into(),
        runtime: "runtime".into(),
    })
}
pub(super) fn finish(state: OperationState, result: Option<Value>) -> Change {
    Change::Finish {
        state,
        effect: Some("effect".into()),
        result,
        problem: None,
    }
}
pub(super) fn replay(index: &mut Index, data: Mutation) -> Entry {
    let e = entry(index, data);
    index.replay(&e).unwrap();
    e
}
#[test]
fn signed_restart_excludes_crossed_actor_missing_attempt_and_reissued_effect() {
    let mut index = fresh();
    let admission = replay(&mut index, admit());
    assert_eq!(
        index.entries.read().unwrap().records["native-root"].held(),
        (4, 1)
    );
    let mut crossed = step(&index, begin(), None);
    crossed.actor = 9;
    assert!(index.replay(&entry(&index, crossed)).is_err());
    let mut expired = step(&index, begin(), None);
    expired.at = 130;
    assert!(index.replay(&entry(&index, expired)).is_err());
    let attempted = step(&index, begin(), None);
    let dispatch = replay(&mut index, attempted);
    let unknown = step(&index, finish(OperationState::Unknown, None), None);
    let lost = replay(&mut index, unknown);
    assert_eq!(
        index.entries.read().unwrap().records["native-root"].held(),
        (2, 1)
    );
    let mut restart = fresh();
    restart.replay(&admission).unwrap();
    assert!(restart.replay(&lost).is_err());
    restart.replay(&dispatch).unwrap();
    restart.replay(&lost).unwrap();
    assert!(restart.replay(&dispatch).is_err());
    let repeated = step(&restart, begin(), None);
    assert!(restart.replay(&entry(&restart, repeated)).is_err());
    let row = restart.entries.read().unwrap().records["native-root"].saved(true);
    assert_eq!(row.record.effects.len(), 1);
    assert_eq!(row.record.effects[0].attempt, 1);
    assert_eq!(row.record.effects[0].state, EffectState::Unknown);
    assert!(row.worker.is_none());
    assert_eq!(row.record.causal_event_ids.len(), 3);
}
#[test]
fn readiness_needs_original_effect_bound_generation_and_frozen_audience() {
    let mut index = fresh();
    let original = replay(&mut index, admit());
    let started = step(&index, begin(), None);
    let dispatch = replay(&mut index, started);
    let cmd = index.entries.read().unwrap().records["native-root"].clone();
    let details = json!({"stream_revision":1,"streams":["audio"]});
    let snapshot = json!({"stream_metadata_revision":1,"stream_metadata_generation":1,"stream_metadata":[],"stream_metadata_counter":1});
    let media = Media::ready(&cmd, 0, details.clone(), snapshot);
    let change = finish(OperationState::Completed, Some(details));
    let mut crossed = media.clone();
    crossed.generation = 2;
    let invalid = step(&index, change.clone(), Some(crossed));
    assert!(index.replay(&entry(&index, invalid)).is_err());
    let ok = step(&index, change, Some(media));
    let success = replay(&mut index, ok);
    let mut altered = success.clone();
    altered.fact.deliveries[0].membership_epoch = Some(5);
    let mut restart = fresh();
    restart.replay(&original).unwrap();
    restart.replay(&dispatch).unwrap();
    assert!(restart.replay(&altered).is_err());
    restart.replay(&success).unwrap();
    let cmd = restart.entries.read().unwrap().records["native-root"].clone();
    {
        let mut state = restart.entries.write().unwrap();
        assert_eq!(state.media_sequence["candidate"], success.seq);
        let mut stream = cmd.as_ref().clone();
        stream.record.record_id = "later-stream".into();
        let base = Arc::make_mut(&mut stream.base);
        base.operation = "subscribe".into();
        base.source = Source::Stream {
            parent: "native-root".into(),
            core: "core".into(),
            data: None,
        };
        let mut updated = state.media["candidate"].as_ref().clone();
        updated.audience.clear();
        let mut crossed = updated.clone();
        crossed.revision += 1;
        assert!(crossed
            .validate(&stream, Some(&state.media["candidate"]))
            .is_err());
        assert!(updated.validate(&stream, None).is_err());
        // Stream changes keep the connection revision and Ready address.
        updated.readiness.as_mut().unwrap()["stream_revision"] = json!(2);
        updated.snapshot = None;
        updated
            .validate(&stream, Some(&state.media["candidate"]))
            .unwrap();
        state.apply(stream, Some(updated), success.seq + 1);
        assert_eq!(state.media_sequence["candidate"], success.seq);
    }
    let retired = step(
        &restart,
        Change::Retire {
            effect: "effect".into(),
        },
        Some(Media::retired(&cmd, 1)),
    );
    replay(&mut restart, retired);
    assert!(restart.replay(&success).is_err());
    let state = restart.entries.read().unwrap();
    assert!(!state.media_sequence.contains_key("candidate"));
    let media = &state.media["candidate"];
    assert_eq!(state.records["native-root"].held(), (0, 0));
    assert_eq!(media.state, "retired");
    assert_eq!(media.generation, 2);
    assert!(media.readiness.is_none());
    assert_eq!(
        state.records["native-root"].record.state,
        OperationState::Completed
    );
}
#[test]
fn muted_preparation_replay_binds_purpose_parent_and_exact_connection_revision() {
    for (field, marker) in [
        (
            "handoff_preparation",
            json!({"profile":"connect-handoff-preparation-v1"}),
        ),
        (
            "private_consultation",
            json!({"profile":"connect-private-audio-v1","operation_record_id":"consult"}),
        ),
    ] {
        let mut index = fresh();
        let mut admission = admit();
        let Change::Admit { admission: a, .. } = &mut admission.change else {
            unreachable!()
        };
        a.intent = json!({"offer":{(field):marker}}).to_string();
        replay(&mut index, admission);
        let start = step(&index, begin(), None);
        replay(&mut index, start);
        let cmd = index.entries.read().unwrap().records["native-root"].clone();
        assert_eq!(cmd.requires_handoff(), field == "handoff_preparation");
        let mut details = json!({"stream_revision":1,"streams":["audio"],(field):marker});
        details[field]["prepared_muted"] = json!(true);
        let snapshot = json!({"stream_metadata_revision":1,"stream_metadata_generation":1,"stream_metadata":[],"stream_metadata_counter":1});
        let candidate = |index: &Index, value: Value, prior: u64| {
            let media = Media::ready(&cmd, prior, value.clone(), snapshot.clone());
            step(
                index,
                finish(OperationState::Completed, Some(value)),
                Some(media),
            )
        };
        for altered in [
            json!({"stream_revision":1,"streams":["audio"]}),
            {
                let mut changed = details.clone();
                changed[field]["prepared_muted"] = json!(false);
                changed
            },
            {
                let mut changed = details.clone();
                changed[field]["operation_record_id"] = json!("crossed");
                changed
            },
        ] {
            let wrong = candidate(&index, altered, 0);
            assert!(index.replay(&entry(&index, wrong)).is_err());
        }
        let skipped = candidate(&index, details.clone(), 1);
        assert!(index.replay(&entry(&index, skipped)).is_err());
        let success = candidate(&index, details, 0);
        replay(&mut index, success);
        let stale = step(
            &index,
            Change::Retire {
                effect: "effect".into(),
            },
            Some(Media::retired(&cmd, 0)),
        );
        assert!(index.replay(&entry(&index, stale)).is_err());
        assert_eq!(
            index.entries.read().unwrap().media["candidate"].state,
            "ready"
        );
    }
}
#[test]
fn refused_handoff_keeps_its_original_read_ceiling() {
    let mut index = fresh();
    let mut admission = admit();
    let Change::Admit { admission: a, .. } = &mut admission.change else {
        unreachable!()
    };
    a.generation = 0;
    a.intent =
        json!({"offer":{"handoff_preparation":{"profile":"connect-handoff-preparation-v1"}}})
            .to_string();
    a.source = Source::Refused {
        preparation: "prepare".into(),
        problem: json!({"code":"unsupported-media-profile"}),
    };
    replay(&mut index, admission);
    let cmd = index.entries.read().unwrap().records["native-root"].clone();
    assert!(cmd.requires_handoff());
    assert_eq!(cmd.record.state, OperationState::Failed);
    assert!(cmd.record.effects.is_empty());
}
#[test]
fn cancellation_after_dispatch_cannot_prove_clean_release() {
    let mut index = fresh();
    replay(&mut index, admit());
    let started = step(&index, begin(), None);
    replay(&mut index, started);
    let (digest, intent) =
        digest(&json!({"action":"cancel","target_operation_id":"offer","reason":null})).unwrap();
    let change = Change::Cancel(Decision {
        id: "decision".into(),
        operation: "cancel".into(),
        digest,
        intent,
    });
    let cancellation = step(&index, change, None);
    let decision = replay(&mut index, cancellation);
    assert!(index.replay(&decision).is_err());
    let state = index.entries.read().unwrap();
    let cmd = &state.records["native-root"];
    assert!(!cmd.retired);
    assert_eq!(cmd.held(), (1, 0));
    assert!(cmd.record.cancel_requested);
    assert_eq!(cmd.record.state, OperationState::Unknown);
    assert_eq!(
        state.decisions["decision"]
            .1
            .record
            .result
            .as_ref()
            .unwrap()["disposition"],
        "reconciliation_required"
    );
}
#[test]
fn unresolved_stream_keeps_exact_parent_busy_and_never_creates_readiness() {
    let mut index = fresh();
    let mut data = admit();
    let Change::Admit { admission: a, .. } = &mut data.change else {
        unreachable!()
    };
    a.command = "stream.subscribe".into();
    a.source = Source::Stream {
        data: None,
        parent: "live-parent".into(),
        core: "core".into(),
    };
    data.audience.clear();
    replay(&mut index, data);
    let started = step(&index, begin(), None);
    replay(&mut index, started);
    let unknown = step(&index, finish(OperationState::Unknown, None), None);
    replay(&mut index, unknown);
    assert_eq!(
        index.entries.read().unwrap().active["live-parent"],
        "native-root"
    );
    let historical = step(
        &index,
        finish(
            OperationState::Completed,
            Some(json!({"stream_revision":2})),
        ),
        None,
    );
    replay(&mut index, historical);
    let state = index.entries.read().unwrap();
    assert!(state.active.is_empty());
    assert!(state.media.is_empty());
}

pub(super) fn data_admission() -> Mutation {
    use connect_protocol::native_streams::{Command as StreamCommand, Intent};
    let mut d = admit();
    let Change::Admit { admission: a, .. } = &mut d.change else {
        unreachable!()
    };
    let wire = Intent {
        operation_id: a.operation.clone(),
        conversation_id: a.conversation.clone(),
        session_id: a.session.clone(),
        connection_id: a.connection.clone(),
        expected_revision: Some(3),
        by_participant: None,
        command: StreamCommand::Data,
        payload: json!({"msg_id":"message","to":["recipient"],"label":"application",
            "content_type":"application/octet-stream","body_encoding":"base64","body":"AP8="}),
    };
    a.expected = wire.expected_revision;
    a.command = wire.command.name().into();
    (a.digest, a.intent) = digest(&serde_json::to_value(wire).unwrap()).unwrap();
    a.source = Source::Stream {
        parent: "sender-offer".into(),
        core: "source-core".into(),
        data: Some(Box::new(Data {
            message: "message".into(),
            revision: 3,
            history_digest: [2; 32],
            members: vec![connect_protocol::membership::MemberView {
                participant_id: "recipient".into(),
                conversation_id: "room".into(),
                identity_id: "other".into(),
                kind: connect_protocol::provisioning::IdentityKind::Human,
                role: "member".into(),
                membership_epoch: 8,
                active: true,
                removal_reason: None,
            }],
        })),
    };
    d.audience.clear();
    d
}

#[test]
fn native_data_replay_requires_message_epoch_and_revision_and_never_admits_dtmf_as_a_stream() {
    let mut index = fresh();
    for case in 0..5 {
        let mut altered = data_admission();
        let Change::Admit { admission: a, .. } = &mut altered.change else {
            unreachable!()
        };
        let Source::Stream { data, .. } = &mut a.source else {
            unreachable!()
        };
        match case {
            0 => data.as_mut().unwrap().revision += 1,
            1 => data.as_mut().unwrap().members[0].membership_epoch = 0,
            2 => data.as_mut().unwrap().message = "other".into(),
            3 => *data = None,
            _ => {
                *data = None;
                a.command = "dtmf.send".into();
            }
        }
        let bad = entry(&index, altered);
        assert!(index.replay(&bad).is_err());
    }
    replay(&mut index, data_admission());
    let dispatch = step(&index, begin(), None);
    replay(&mut index, dispatch);
    let unknown = step(&index, finish(OperationState::Unknown, None), None);
    replay(&mut index, unknown);
    let state = index.entries.read().unwrap();
    let cmd = &state.records["native-root"];
    assert_eq!(cmd.base.data().unwrap().members[0].membership_epoch, 8);
    assert_eq!(cmd.dispatch.as_ref().unwrap().attempt, "attempt");
    assert_eq!(cmd.record.state, OperationState::Unknown);
    assert!(state.media.is_empty());
}

impl crate::Store {
    /// A current generation with a physical observation from another runtime.
    pub(crate) fn foreign_observation_runtime_for_test(&self, id: &str) {
        let owner = self.require_runtime_owner().unwrap();
        let mut state = commands(&owner).unwrap().entries.write().unwrap();
        let media = Arc::make_mut(state.media.get_mut(id).unwrap());
        assert_eq!(media.runtime.as_deref(), Some(self.runtime_epoch()));
        assert_eq!(media.state, "ready");
        media.runtime = Some("foreign-test-runtime".to_owned());
    }

    /// Simulate an adapter reporting the next incarnation of the same live slot.
    /// This counterexample isolates observation binding, without claiming that a
    /// physical replacement took place or changing a durable command receipt.
    pub(crate) fn advance_observation_generation_for_test(&self, id: &str) {
        let owner = self.require_runtime_owner().unwrap();
        let mut state = commands(&owner).unwrap().entries.write().unwrap();
        let media = Arc::make_mut(state.media.get_mut(id).unwrap());
        assert_eq!(media.runtime.as_deref(), Some(self.runtime_epoch()));
        assert_eq!(media.state, "ready");
        assert_eq!(media.generation, 1);
        media.generation += 1;
    }
}

impl crate::Store {
    pub(crate) fn revise_retired_connection_for_test(&self, id: &str) {
        let owner = self.require_runtime_owner().unwrap();
        let mut state = commands(&owner).unwrap().entries.write().unwrap();
        let media = Arc::make_mut(state.media.get_mut(id).unwrap());
        assert_eq!(media.state, "retired");
        media.revision += 1;
    }
    pub(crate) fn unknown_observation_for_test(&self, id: &str) {
        let owner = self.require_runtime_owner().unwrap();
        let mut state = commands(&owner).unwrap().entries.write().unwrap();
        let media = Arc::make_mut(state.media.get_mut(id).unwrap());
        assert_eq!(media.state, "ready");
        media.state = "unknown".into();
    }
}
