//! Provider dispatch and task replies consume the exact immutable Send.
use super::super::tests::{address, send};
use super::*;
fn source() -> Change {
    let mut v = send();
    v.jobs = vec![Intent {
        id: "bound".into(),
        route: "r".into(),
        credential: "key".into(),
        connector: "chat".into(),
        target: address(2),
        installation: "this".into(),
        supported: true,
    }];
    v
}
fn claimed() -> Routes {
    let mut routes = Routes::default();
    let accepted = source();
    routes.validate(&accepted).unwrap();
    routes.install(1, &accepted).unwrap();
    let mut claim = routes.jobs["bound"].next("sending").unwrap();
    claim.claim = Some(Claim {
        token: "one".into(),
        runtime: "runtime".into(),
        policy: "policy".into(),
        previous: None,
        context: None,
        grant: None,
        task_origin: false,
        conversational: true,
        anchor: 0,
        watermark: 0,
        at: claim.at,
    });
    routes.progress(2, claim).unwrap();
    routes
}
#[test]
fn a_resealed_job_cannot_name_a_new_epoch_or_an_unaddressed_principal() {
    let routes = Routes::default();
    let mut v = source();
    v.jobs[0].target.epoch = 2;
    assert!(routes.validate(&v).is_err());
    v.jobs[0].target = address(4);
    assert!(routes.validate(&v).is_err());
    v.jobs[0].target = address(1);
    assert!(routes.validate(&v).is_err());
    v.jobs[0].target = address(2);
    let mut duplicate = v.jobs[0].clone();
    duplicate.id = "other".into();
    v.jobs.push(duplicate);
    assert!(routes.validate(&v).is_err());
}
#[test]
fn an_admitted_dispatch_cannot_cancel_or_return_to_pending_on_recovery() {
    let mut routes = claimed();
    let mut admit = routes.jobs["bound"].next("sending").unwrap();
    admit.admit = true;
    routes.progress(2, admit.clone()).unwrap();
    assert!(routes.progress(2, admit).is_err());
    for status in ["cancelled", "pending"] {
        let denied = routes.jobs["bound"].next(status).unwrap();
        assert!(routes.progress(2, denied).is_err())
    }
    let uncertain = routes.jobs["bound"].next("uncertain").unwrap();
    routes.progress(2, uncertain).unwrap();
    assert!(routes.pending.is_empty());
    assert!(routes.sending.is_empty());
    assert!(routes.unresolved["r"].contains("bound"));
    assert_eq!(routes.jobs["bound"].receipt().state, DeliveryState::Unknown);
}
#[test]
fn a_provider_reply_must_address_its_own_question_and_original_sender() {
    let routes = claimed();
    let mut p = routes.jobs["bound"].next("completed").unwrap();
    p.replied = true;
    let mut reply = send();
    reply.actor = address(2);
    reply.settlement = Some(p);
    reply.message = Some("second".into());
    let Operation::Send { message, .. } = &mut reply.operation else {
        unreachable!()
    };
    message.in_reply_to_msg = Some("m".into());
    assert!(routes.validate(&reply).is_ok());
    reply.recipients.remove(0);
    assert!(routes.validate(&reply).is_err());
    reply.recipients.insert(0, address(1));
    let Operation::Send { message, .. } = &mut reply.operation else {
        unreachable!()
    };
    message.in_reply_to_msg = Some("different".into());
    assert!(routes.validate(&reply).is_err());
}

#[test]
fn provider_delivery_is_correlated_and_published_only_with_a_journal_witness() {
    let mut routes = claimed();
    let delivery = routes.jobs["bound"].next("delivered").unwrap();
    let before = routes.jobs["bound"].receipt();
    assert!(routes.progress(0, delivery.clone()).is_err());
    assert_eq!(routes.jobs["bound"].receipt(), before);
    let mut crossed = delivery.clone();
    crossed.principal += 1;
    assert!(routes.progress(3, crossed).is_err());
    assert_eq!(routes.jobs["bound"].receipt(), before);
    routes.progress(3, delivery.clone()).unwrap();
    let observed = routes.jobs["bound"].receipt();
    assert_eq!(observed.channel, "provider");
    assert_eq!(observed.state, DeliveryState::Delivered);
    assert!(routes.progress(4, delivery).is_err());
    assert_eq!(routes.jobs["bound"].receipt(), observed);
}

#[test]
fn a_receipt_without_an_observation_names_the_provider_only_after_its_admission() {
    let told = |routes: &Routes| {
        let receipt = routes.jobs["bound"].receipt();
        (receipt.state, receipt.provenance)
    };
    let own = |state| (state, "journal".to_owned());
    let mut held_back = Routes::default();
    held_back.install(1, &source()).unwrap();
    let mut p = held_back.jobs["bound"].next("cancelled").unwrap();
    p.denied = Some("enrollment-required-or-expired".into());
    held_back.progress(1, p).unwrap();
    assert_eq!(told(&held_back), own(DeliveryState::Failed));

    // On its way, before and after the admission: `sending`, told as unknown.
    let admitted = || {
        let mut routes = claimed();
        assert_eq!(told(&routes), own(DeliveryState::Unknown));
        let mut p = routes.jobs["bound"].next("sending").unwrap();
        p.admit = true;
        routes.progress(2, p).unwrap();
        assert_eq!(told(&routes), own(DeliveryState::Unknown));
        routes
    };
    // `uncertain` does not outrank unknown, so a restart changes nothing.
    for (state, before, after) in [
        (
            "accepted",
            own(DeliveryState::Accepted),
            (DeliveryState::Accepted, "provider_state".to_owned()),
        ),
        (
            "failed",
            own(DeliveryState::Failed),
            (DeliveryState::Failed, "provider_state".to_owned()),
        ),
        (
            "uncertain",
            own(DeliveryState::Unknown),
            own(DeliveryState::Unknown),
        ),
    ] {
        for (mut routes, expected) in [(claimed(), before), (admitted(), after)] {
            let p = routes.jobs["bound"].next(state).unwrap();
            routes.progress(2, p).unwrap();
            assert_eq!(told(&routes), expected, "{state}");
        }
    }
}

#[test]
fn only_an_unbound_failure_can_be_discarded_and_only_for_original_epochs() {
    for (state, external, allowed) in [
        ("failed", None, true),
        ("failed", Some("remote"), false),
        ("uncertain", None, false),
        ("accepted", None, false),
    ] {
        let mut routes = claimed();
        let mut result = routes.jobs["bound"].next(state).unwrap();
        result.external = external.map(str::to_owned);
        routes.progress(2, result).unwrap();
        let mut p = routes.jobs["bound"].next("cancelled").unwrap();
        assert!(routes.validate_progress(&p).is_err());
        p.discard = Some(Discard {
            principal: 10,
            recipients: vec![address(1), address(2)],
        });
        assert_eq!(routes.validate_progress(&p).is_ok(), allowed);
        if !allowed {
            continue;
        }
        let mut forged = p.clone();
        forged.discard.as_mut().unwrap().recipients[0].epoch += 1;
        assert!(routes.validate_progress(&forged).is_err());
        let fact = p.fact(vec![1]).unwrap();
        assert_eq!(fact.actor_k, 10);
        assert_eq!(fact.deliveries.len(), 2);
        routes.progress(2, p.clone()).unwrap();
        assert!(routes.progress(2, p).is_err());
        assert!(routes.unresolved["r"].is_empty());
        assert!(routes.pending.is_empty());
        assert_eq!(routes.jobs["bound"].receipt().state, DeliveryState::Failed);
    }
}

#[test]
fn sms_stop_cancels_only_older_pending_jobs_on_the_selected_route() {
    let mut routes = Routes::default();
    for (id, route, seq) in [
        ("first", "r", 1),
        ("second", "r", 2),
        ("foreign", "other", 3),
        ("later", "r", 5),
    ] {
        let mut send = source();
        send.jobs[0].connector = "telnyx".into();
        send.jobs[0].route = route.into();
        send.jobs[0].id = id.into();
        routes.install(seq, &send).unwrap();
    }
    let mut claim = routes.jobs["first"].next("sending").unwrap();
    claim.claim = claimed().jobs["bound"].claim.as_deref().cloned();
    routes.progress(2, claim).unwrap();
    routes
        .stop_pending("r", |n| Ok((n < 4).then_some(42)))
        .unwrap();
    assert_eq!(routes.jobs["first"].state, "sending");
    assert_eq!(routes.jobs["second"].state, "cancelled");
    assert_eq!(routes.jobs["second"].receipt().state, DeliveryState::Failed);
    assert_eq!(routes.jobs["second"].reported, 42);
    assert_eq!(routes.jobs["second"].receipt().provenance, "journal");
    assert_eq!(routes.jobs["foreign"].state, "pending");
    assert_eq!(routes.jobs["later"].state, "pending");
    assert_eq!(routes.pending.len(), 2);
}

#[test]
fn provider_history_is_scoped_to_rooms_with_pre_activation_jobs() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE connector_routes(id TEXT PRIMARY KEY, conversation_id TEXT, connector TEXT);
         CREATE TABLE provider_jobs(route_id TEXT, provider_id TEXT);
         CREATE TABLE provider_events(id TEXT PRIMARY KEY, digest TEXT NOT NULL);
         INSERT INTO connector_routes VALUES ('active','room-a','telnyx'), ('empty','room-b','telnyx');
         INSERT INTO provider_jobs VALUES ('active','old'), ('active',NULL);",
    )
    .unwrap();
    let mut routes = Routes::default();
    routes.restore_history(&c).unwrap();
    assert_eq!(routes.historical_rooms.len(), 1);
    assert!(routes.historical_rooms.contains("room-a"));
    assert!(!routes.historical_rooms.contains("room-b"));
    assert!(routes.historical_sms("old", None));
    assert!(routes.historical_sms("old", Some(&["active".into()])));
    assert!(!routes.historical_sms("old", Some(&["empty".into()])));
    assert!(!routes.historical_sms("fresh", None));
}

fn signalled(signal: &tokio::sync::Notify) -> bool {
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let mut wake = std::pin::pin!(signal.notified());
    wake.as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

#[test]
fn provider_queue_coalesces_committed_work_and_skips_unselected_routes() {
    let mut routes = Routes::default();
    let signal = Arc::new(tokio::sync::Notify::new());
    routes.register_wake(Some(&["r".into()]), &signal).unwrap();
    let other = Arc::new(tokio::sync::Notify::new());
    assert!(routes.register_wake(None, &other).is_err());
    let mut unrelated = source();
    unrelated.jobs[0].route = "foreign".into();
    unrelated.jobs[0].id = "outside".into();
    routes.install(1, &unrelated).unwrap();
    let mut refused = source();
    refused.jobs[0].id = "denied".into();
    refused.jobs[0].supported = false;
    routes.install(2, &refused).unwrap();
    let initial = source();
    routes.validate(&initial).unwrap();
    assert!(!signalled(&signal), "validation cannot wake a worker");
    routes.install(3, &initial).unwrap();
    let mut second = source();
    second.jobs[0].id = "next".into();
    routes.install(4, &second).unwrap();
    assert!(signalled(&signal), "both commits beat the first wait");
    assert!(!signalled(&signal));
    let denied = routes.jobs["bound"].next("cancelled").unwrap();
    routes.progress(5, denied.clone()).unwrap();
    assert!(
        signalled(&signal),
        "None after a denied claim must not strand next"
    );
    assert_eq!(routes.jobs["next"].state, "pending");
    assert!(routes.progress(6, denied).is_err());
    assert!(!signalled(&signal));
    drop(signal);
    routes.register_wake(None, &other).unwrap();
    assert!(
        !signalled(&other),
        "startup drains existing committed entries directly"
    );
}

#[test]
fn provider_queue_wakes_when_sending_and_failed_chat_blockers_are_removed() {
    let mut routes = claimed();
    let signal = Arc::new(tokio::sync::Notify::new());
    let mut next = source();
    next.jobs[0].id = "later".into();
    routes.install(3, &next).unwrap();
    routes.register_wake(None, &signal).unwrap();
    assert!(!signalled(&signal));
    let failure = routes.jobs["bound"].next("failed").unwrap();
    routes.progress(4, failure).unwrap();
    assert!(signalled(&signal));
    assert!(routes.unresolved["r"].contains("bound"));
    let mut discard = routes.jobs["bound"].next("cancelled").unwrap();
    discard.discard = Some(Discard {
        principal: 10,
        recipients: vec![address(1), address(2)],
    });
    routes.progress(5, discard).unwrap();
    assert!(signalled(&signal));
    assert!(routes.unresolved["r"].is_empty());
    assert_eq!(routes.jobs["later"].state, "pending");
    assert!(!signalled(&signal));
}

#[test]
fn a_status_pass_selects_only_own_uncertain_sends_and_continues_after_the_last_one() {
    let mut routes = Routes::default();
    let connectors = ["chat".to_owned()];
    for (seq, id, state, connector, installation) in [
        (1, "first", "uncertain", "chat", "this"),
        (2, "failed", "failed", "chat", "this"),
        (3, "copied", "uncertain", "chat", "original"),
        (4, "unsupported", "uncertain", "sms", "this"),
        (5, "second", "uncertain", "chat", "this"),
        (6, "third", "uncertain", "chat", "this"),
    ] {
        let mut job = claimed().jobs["bound"].clone();
        job.seq = seq;
        job.id = id.into();
        job.state = state.into();
        job.connector = connector.into();
        job.installation = installation.into();
        routes
            .unresolved
            .entry(job.route.clone())
            .or_default()
            .insert(id.into());
        routes.jobs.insert(id.into(), job);
    }
    let mut pass = |limit| {
        routes
            .uncertain(&connectors, "this", limit)
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>()
    };
    assert_eq!(pass(2), ["first", "second"]);
    assert_eq!(pass(2), ["third", "first"]);
    assert_eq!(pass(64), ["second", "third", "first"]);
    routes.unresolved.clear();
    assert!(routes.uncertain(&connectors, "this", 64).is_empty());
}

#[test]
fn provider_dispatch_guards_reject_crossed_or_inconclusive_outcomes() {
    let mut routes = claimed();
    let job = routes.jobs["bound"].clone();
    for state in ["accepted", "uncertain", "failed"] {
        let mut progress = job.next(state).unwrap();
        assert!(progress.outcome(&job, false).is_err());
        assert!(routes.progress(0, progress.clone()).is_err());
        progress.revision += 1;
        assert!(routes.progress(3, progress).is_err());
        assert_eq!(routes.jobs["bound"].state, "sending");
    }
    let mut missing = job.clone();
    missing.claim = None;
    assert!(job
        .next("accepted")
        .unwrap()
        .outcome(&missing, true)
        .is_err());
    let mut admitted = job.clone();
    admitted.admitted = true;
    assert!(job
        .next("cancelled")
        .unwrap()
        .outcome(&admitted, true)
        .is_err());
    routes.progress(3, job.next("uncertain").unwrap()).unwrap();
    let held = &routes.jobs["bound"];
    assert!(held.next("failed").unwrap().outcome(held, true).is_err());
}

#[test]
fn signed_dispatch_replay_preserves_the_original_and_never_requeues_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("dispatch.sqlite"), Default::default()).unwrap();
    let writer = crate::artifacts::bind_test_writer(&store, &[]);
    for (state, expected) in [
        ("accepted", DeliveryState::Accepted),
        ("uncertain", DeliveryState::Unknown),
        ("failed", DeliveryState::Failed),
    ] {
        let mut live = claimed();
        let p = live.jobs["bound"].next(state).unwrap();
        let signed = Signed {
            witness: writer
                .ids()
                .close_witness(&writer.installation_id(), &p.digest().unwrap()),
            progress: p.clone(),
        };
        let entry = Entry {
            seq: 3,
            fact: p.fact(serde_json::to_vec(&signed).unwrap()).unwrap(),
        };
        live.progress(3, p).unwrap();
        let mut replay = claimed();
        replay.fold(&writer, &entry).unwrap();
        assert!(replay.fold(&writer, &entry).is_err());
        assert_eq!(replay.jobs["bound"].receipt(), live.jobs["bound"].receipt());
        assert_eq!(replay.jobs["bound"].receipt().state, expected);
        assert!(replay.pending.is_empty() && replay.sending.is_empty());
        assert!(replay.uncertain(&["chat".into()], "copy", 1).is_empty());
        let inspect = replay.uncertain(&["chat".into()], "this", 1);
        if state == "uncertain" {
            assert_eq!(inspect, vec![("bound".to_owned(), "chat".to_owned())]);
        } else {
            assert!(inspect.is_empty());
        }
    }
}

#[test]
fn uncertain_after_submission_keeps_the_rank_and_only_reconciles_the_original() {
    use connect_connector_api::lifecycle::{
        MessageReceipt, MessageState, Projection, State, Verification,
    };
    let mut routes = claimed();
    let mut submitted = routes.jobs["bound"].next("accepted").unwrap();
    submitted.external = Some("provider-id".into());
    routes.progress(3, submitted).unwrap();
    let mut projection =
        Projection::new("bound".into(), State::Message(MessageState::Accepted)).unwrap();
    projection.external_id = Some("provider-id".into());
    for (seq, state, observed, rank) in [
        (
            4,
            "uncertain",
            MessageState::Uncertain,
            DeliveryState::Unknown,
        ),
        (5, "failed", MessageState::Failed, DeliveryState::Failed),
    ] {
        let receipt = MessageReceipt {
            observation: connect_connector_api::lifecycle::Observation {
                mutation_id: "bound".into(),
                event_id: format!("status-{seq}"),
                external_id: projection.external_id.clone(),
                state: State::Message(observed),
                verification: Verification::Reconciliation,
            },
            reply: None,
            reply_sources: vec![],
        };
        projection.apply(receipt.observation.clone(), true).unwrap();
        let encoded = serde_json::to_string(&receipt).unwrap();
        let mut p = routes.jobs["bound"].next(state).unwrap();
        p.observation = Some(Observation {
            projection: serde_json::to_string(&projection).unwrap(),
            event: receipt.observation.event_id,
            latest: encoded.clone(),
            encoded,
            replied: false,
            provenance: "provider_observation".into(),
            rank,
            sms_digest: None,
        });
        let mut changed = p.clone();
        changed.external = Some("different".into());
        assert!(routes.progress(seq, changed).is_err());
        let mut crossed = p.clone();
        crossed.observation.as_mut().unwrap().rank = DeliveryState::Accepted;
        assert!(routes.progress(seq, crossed).is_err());
        routes.progress(seq, p).unwrap();
        assert!(routes.pending.is_empty());
        let inspect = routes.uncertain(&["chat".into()], "this", 1);
        assert_eq!(inspect.len(), usize::from(state == "uncertain"));
        assert_eq!(
            routes.jobs["bound"].receipt().state,
            if state == "uncertain" {
                DeliveryState::Accepted
            } else {
                DeliveryState::Failed
            }
        );
    }
}
