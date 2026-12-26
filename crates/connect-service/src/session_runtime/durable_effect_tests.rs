use super::*;

/// What a reader of the operation is shown, as provider and state, checked
/// to be the same from the saved row and from the client's record.
fn shown(f: &Fixture, accepted: &AcceptedRef) -> Vec<(String, String)> {
    let saved = f.sink.stored(&accepted.key).unwrap().unwrap();
    let record =
        crate::session_runtime::replace_submit::stored_record(&accepted.key.operation, &saved);
    assert_eq!(record.effects, saved.effects);
    let text = serde_json::to_string(&record.effects).unwrap();
    assert!(!text.contains("pbx") && !text.contains("call-7"), "{text}");
    let ids: std::collections::BTreeSet<_> = record.effects.iter().map(|e| &e.id).collect();
    assert_eq!(
        ids.len(),
        record.effects.len(),
        "an effect id is used twice"
    );
    record
        .effects
        .iter()
        .map(|e| {
            assert_eq!(e.correlation_key, accepted.record_id);
            assert!(e.id.starts_with("fx_"));
            (e.provider.clone(), e.state.as_str().to_owned())
        })
        .collect()
}
fn pair(provider: &str, state: &str) -> (String, String) {
    (provider.into(), state.into())
}

#[test]
fn successful_replace_settles_its_external_attempt_with_the_journal() {
    let f = fixture();
    let accepted = prepared_native(&f, "op-confirm");
    assert_eq!(shown(&f, &accepted), [], "nothing was sent yet");
    f.sink
        .begin_external(&accepted, &takeover("op-confirm"))
        .unwrap();
    let sent = [pair("native-replacement-commit", "submitting")];
    assert_eq!(shown(&f, &accepted), sent);
    let unfinished = || {
        f._runtime
            .block_on(f.durable.read(|r| r.unfinished_effects()))
            .unwrap()
            .value
    };
    let attempts = unfinished();
    assert_eq!(attempts.len(), 1);
    let key = attempts[0].effect;
    let finish = Finish::Completed {
        result_json: r#"{"generation":2}"#.into(),
    };
    f.journal.fail_next();
    assert_eq!(
        f.sink.finish(&accepted, &finish, &[note(&owner())]),
        Err(DurableError::Unknown)
    );
    assert_eq!(
        unfinished(),
        attempts,
        "the failed finish settled no effect"
    );
    assert_eq!(
        stored(&f, "op-confirm").state,
        durable::OperationState::Committing
    );
    assert!(f.entries().is_empty());
    assert_eq!(shown(&f, &accepted), sent, "a failed finish settled it");
    let done = f
        .sink
        .finish(&accepted, &finish, &[note(&owner())])
        .unwrap();
    // The reply to the finish and every later read list the same.
    let confirmed = [pair("native-replacement-commit", "confirmed")];
    assert_eq!(shown(&f, &accepted), confirmed);
    assert_eq!(
        done.effects,
        f.sink.stored(&accepted.key).unwrap().unwrap().effects
    );
    assert!(
        unfinished().is_empty(),
        "a confirmed cut must not remain Submitting"
    );
    let effect = f
        ._runtime
        .block_on(f.durable.read(move |r| r.effect(key)))
        .unwrap()
        .value
        .unwrap();
    assert_eq!(effect.state, durable::EffectState::Confirmed);
    assert_eq!(f.entries().len(), 1);
}

/// One dial fact persists its SIP Call-ID and moves the operation to
/// Committing before the adapter can send. The device cut has its own fact.
/// A provider outside the contract cannot create an attempt.
#[test]
fn a_dial_begin_records_its_call_id_in_one_commit_before_anything_is_sent() {
    let f = fixture();
    let accepted = accept_telephone(&f, "op-dial");
    let dial = ExternalAttempt {
        id: "op-dial:dial:call-7@pbx".into(),
        provider: "sip-invite",
        idempotency_key: "call-7@pbx".into(),
    };
    let before = f.sink.spent();
    f.sink.begin_external(&accepted, &dial).unwrap();
    let spent = f.sink.spent();
    assert_eq!(
        spent.data_statements() - before.data_statements(),
        1,
        "one dial fact advances the operation"
    );
    assert_eq!(
        spent.control_statements - before.control_statements,
        2,
        "one BEGIN/COMMIT"
    );
    assert_eq!(
        stored(&f, "op-dial").state,
        durable::OperationState::Committing
    );
    let effects = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value;
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].provider, durable::Provider::SipReplace);
    assert_eq!(effects[0].provider_ref.as_deref(), Some("call-7@pbx"));
    assert_eq!(effects[0].state, durable::EffectState::Submitting);
    // A reader sees that a call was placed, and nothing of the call.
    assert_eq!(shown(&f, &accepted), [pair("telephone", "submitting")]);

    let cut = ExternalAttempt {
        id: "op-dial:cut:5".into(),
        provider: "telephone-cut",
        idempotency_key: "op-dial:5".into(),
    };
    let before = f.sink.spent();
    f.sink.begin_external(&accepted, &cut).unwrap();
    let spent = f.sink.spent();
    assert_eq!(
        spent.data_statements() - before.data_statements(),
        1,
        "one separate cut attempt"
    );
    let effects = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value;
    assert_eq!(effects.len(), 2);
    assert_eq!(effects[1].provider, durable::Provider::DeviceSignal);
    assert_eq!(effects[1].provider_ref, None, "only a dial names a call");
    assert_eq!(
        shown(&f, &accepted),
        [
            pair("telephone", "submitting"),
            pair("native-replacement-commit", "submitting")
        ]
    );

    // Counter: an unknown provider is refused before any write.
    let before = f.sink.spent();
    let refused = f.sink.begin_external(
        &accepted,
        &ExternalAttempt {
            id: "op-dial:other".into(),
            provider: "sip-reinvite",
            idempotency_key: "x".into(),
        },
    );
    assert_eq!(refused, Err(DurableError::Refused));
    assert_eq!(f.sink.spent().statements, before.statements);
}

#[test]
fn a_changed_attempt_idempotency_key_cannot_reuse_an_effect() {
    let f = fixture();
    let original = prepared_native(&f, "op-opposite");
    let mut changed = takeover("op-opposite");
    f.sink.begin_external(&original, &changed).unwrap();
    changed.idempotency_key = "different".to_owned();
    let before = f.sink.spent();
    assert_eq!(
        f.sink.begin_external(&original, &changed),
        Err(DurableError::Refused)
    );
    assert_eq!(before, f.sink.spent());
}

#[test]
fn a_replayed_id_cannot_change_the_conversation_or_owner_scope() {
    let f = fixture();
    let original = accept(&f.sink, "op-scope");
    let mut other = record("op-scope", DIGEST);
    other.conversation_k += 1;
    assert_eq!(f.sink.accept(&other).unwrap(), Accept::Conflict);
    other.conversation_k -= 1;
    other.key.keys.tenant += 1;
    assert!(f.sink.stored(&other.key).unwrap().is_none());
    assert!(matches!(
        f.sink.accept(&other),
        Ok(Accept::Conflict) | Err(DurableError::Refused)
    ));
    assert_eq!(
        f.sink.stored(&original.key).unwrap().unwrap().accepted,
        original
    );
}

#[test]
fn a_retried_takeover_settles_only_the_matching_attempt() {
    let f = fixture();
    let accepted = prepared_native(&f, "op-retry");
    let first = takeover("op-retry");
    let second = ExternalAttempt {
        id: "op-retry:takeover:2".into(),
        idempotency_key: "op-retry:2".into(),
        ..first.clone()
    };
    let pending = || {
        f._runtime
            .block_on(f.durable.read(|r| r.unfinished_effects()))
            .unwrap()
            .value
    };
    let effect = |key| {
        f._runtime
            .block_on(f.durable.read(move |r| r.effect(key)))
            .unwrap()
            .value
            .unwrap()
    };
    f.sink.begin_external(&accepted, &first).unwrap();
    let old = pending()[0].effect;
    f.sink.begin_external(&accepted, &second).unwrap();
    let attempts = pending();
    assert_eq!(attempts.len(), 1);
    let next = attempts[0].effect;
    assert_ne!(old, next);
    assert_eq!(effect(old).state, durable::EffectState::Failed);
    assert_eq!(
        f.sink.begin_external(&accepted, &first),
        Err(DurableError::Refused)
    );
    f.sink.begin_external(&accepted, &second).unwrap();
    assert_eq!(pending(), attempts);
    let finish = Finish::Completed {
        result_json: r#"{"generation":2}"#.into(),
    };
    f.sink
        .finish(&accepted, &finish, &[note(&owner())])
        .unwrap();
    assert!(pending().is_empty());
    assert_eq!(effect(old).state, durable::EffectState::Failed);
    assert_eq!(effect(next).state, durable::EffectState::Confirmed);
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn a_finish_cannot_redirect_an_operation_update() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-misdirected");
    let before = f.sink.spent();
    assert_eq!(
        f.sink
            .finish(&accepted, &Finish::Cancelled, &[note("another")]),
        Err(DurableError::Refused)
    );
    assert_eq!(f.sink.spent(), before);
    assert_eq!(
        stored(&f, "op-misdirected").state,
        durable::OperationState::Accepted
    );
    assert!(f.entries().is_empty());
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn a_lost_finish_acknowledgment_cannot_duplicate_a_committed_entry() {
    let f = fixture();
    let accepted = prepared_native(&f, "op-ack");
    f.sink
        .begin_external(&accepted, &takeover("op-ack"))
        .unwrap();
    // Keep the exact pre-commit handle to model a caller that never
    // received the worker's acknowledgment. SQLite commits normally.
    let stale = {
        let handles = f.sink.lock();
        let live = handles.get(&accepted.key).unwrap();
        Open {
            attempt: live.attempt.clone(),
            op: live.op,
            accepted_revision: live.accepted_revision,
            conversation: live.conversation.clone(),
        }
    };
    let outcome = Finish::Completed {
        result_json: r#"{"generation":7}"#.into(),
    };
    let written = f
        .sink
        .finish(&accepted, &outcome, &[note(&owner())])
        .unwrap();
    let mut before = f.entries();
    assert_eq!(before.len(), 1);
    f.sink.lock().insert(accepted.key.clone(), stale);
    assert_eq!(
        f.sink
            .finish(&accepted, &Finish::Cancelled, &[note(&owner())]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(
        f.sink
            .finish(&accepted, &outcome, &[note(&owner())])
            .unwrap(),
        written
    );
    let mut after = f.entries();
    assert_eq!(after.len(), 1);
    // Cursors use a fresh seal for each page. Check that both positions
    // actually resume after this entry, then compare every fact field.
    for events in [&mut before, &mut after] {
        let cursor = events[0].as_object_mut().unwrap().remove("cursor").unwrap();
        assert!(f
            .world
            .operation_events(cursor.as_str().unwrap())
            .is_empty());
    }
    assert_eq!(after, before);
    assert!(!f.sink.lock().contains_key(&accepted.key));
}

#[test]
fn an_invalid_journal_payload_rolls_back_the_terminal_fact() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-broken");
    let invalid = JournalNote {
        body_json: "{".into(),
        ..note(&owner())
    };
    assert_eq!(
        f.sink.finish(&accepted, &Finish::Cancelled, &[invalid]),
        Err(DurableError::Refused)
    );
    assert_eq!(
        stored(&f, "op-broken").state,
        durable::OperationState::Accepted
    );
    assert!(f.entries().is_empty());
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn a_finish_cannot_replace_the_membership_from_the_original_authority() {
    let f = fixture();
    let mut intent = record("op-epoch", DIGEST);
    let authority = f.world.replacement_authority("conn-1");
    intent.authority = Some(authority.clone());
    let before = f.sink.spent();
    let Accept::New(accepted) = f.sink.accept(&intent).unwrap() else {
        panic!("new acceptance")
    };
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        1
    );
    let mut changed = intent.clone();
    changed.authority.as_mut().unwrap().actor_epoch += 1;
    assert_eq!(f.sink.accept(&changed).unwrap(), Accept::Conflict);
    assert_eq!(
        f.sink
            .stored(&intent.key)
            .unwrap()
            .unwrap()
            .authority
            .as_ref(),
        Some(&authority)
    );
    let mut wrong = note(&owner());
    wrong.membership = Some((
        authority.actor_participant_id.clone(),
        authority.actor_epoch + 1,
    ));
    assert_eq!(
        f.sink.finish(&accepted, &Finish::Cancelled, &[wrong]),
        Err(DurableError::Refused)
    );
    assert!(f.entries().is_empty());
    let finished = f
        .sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(finished.authority.as_ref(), Some(&authority));
    let entries = f.entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0]["audience"],
        serde_json::json!([{"participant_id":authority.actor_participant_id,"membership_epoch":authority.actor_epoch}])
    );
}
