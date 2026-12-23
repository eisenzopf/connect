//! Validate every original delivery and the signed chain before comparing the
//! tip to the mounted SIP child. The harness never writes a control record.
use super::*;

thread_local! {
    /// The limit that a dial of this test would put into its INVITE.
    pub(crate) static RING_LIMIT: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

pub(crate) struct Proof {
    pub start: Arc<Start>,
    pub state: OperationState,
    pub actions: Vec<Action>,
    pub notices: Vec<Notice>,
    pub connected: Option<Value>,
    pub answer: Option<Value>,
    pub accepted: bool,
    pub retired: bool,
    pub closure: Option<Value>,
    pub effect_state: Option<Value>,
    pub last_sequence: i64,
}

pub(crate) fn proof(store: &Store, parent: &str) -> Proof {
    let c = store.connection().unwrap();
    let owner = store.require_runtime_owner().unwrap();
    let index = owner.private_executions.get().unwrap();
    let child = index.0.read().unwrap().sip.children[parent].clone();
    let mut actions = vec![];
    let mut notices = vec![];
    let mut previous = [0; 32];
    let mut after = 0;
    let mut last_sequence = 0;
    loop {
        let page = connect_durable::session_journal::native_attempts(&c, after).unwrap();
        if page.is_empty() {
            break;
        }
        for entry in page {
            after = entry.seq;
            if !handles(&entry) {
                continue;
            }
            let signed = decode(&entry).unwrap();
            let data = signed.sip;
            if data.origin.id != parent {
                continue;
            }
            assert_eq!(data.sign(&index.1).unwrap(), signed.seal);
            assert_eq!(data.previous, previous);
            assert_eq!(data.revision, actions.len() as i64 + 1);
            let progress = data.progress.unwrap();
            if let Action::Cancel(decision) = &data.action {
                // Cancellation has a distinct decision receipt on the original
                // signed chain. It cannot become a second child offer.
                assert_eq!(progress.command, "operation.cancel");
                assert_eq!(progress.record, decision.record);
                assert_ne!(progress.record, child.start.record);
                assert_eq!(progress.operation, decision.operation);
                assert_eq!(progress.original_digest, decision.digest);
                assert_eq!(progress.state, OperationState::Completed);
                assert_eq!((progress.previous, progress.revision), (0, 1));
            } else {
                assert_eq!(progress.command, "connection.offer");
                assert_eq!(progress.record, child.start.record);
                assert_eq!(progress.operation, child.start.operation);
                assert_eq!(progress.original_digest, child.start.digest);
            }
            if let Some(notice) = data.notice {
                assert!(notice.private);
                assert_eq!(notice.audience, child.start.audience);
                notices.push(notice);
            } else {
                assert_eq!(entry.fact.deliveries.len(), 1);
                assert_eq!(entry.fact.deliveries[0].recipient_k, data.origin.actor);
            }
            actions.push(data.action);
            last_sequence = entry.seq;
            previous = signed.seal;
        }
    }
    assert_eq!(child.revision, actions.len() as i64);
    assert_eq!(child.seal, previous);
    let Action::Prepare(first) = &actions[0] else {
        panic!("expected child Prepare")
    };
    assert_eq!(
        serde_json::to_value(first).unwrap(),
        serde_json::to_value(&*child.start).unwrap()
    );
    assert_eq!(first.source.parent.record_id(), parent);
    Proof {
        start: child.start.clone(),
        state: child.state,
        actions,
        notices,
        connected: child.connected.as_deref().map(|s| json(s).unwrap()),
        answer: child.answer.as_deref().map(|s| json(s).unwrap()),
        accepted: child.accepted,
        retired: child.retired.is_some(),
        closure: child.closure.as_deref().map(|s| json(s).unwrap()),
        effect_state: child.view("effects").map(|e| e[5].clone()),
        last_sequence,
    }
}

/// Evaluate a proposed receipt through the real fold without installing any
/// altered value. A new Prepare uses the empty pre-child directory.
pub(crate) fn permits(store: &Store, parent: &str, action: Action) -> bool {
    let c = store.connection().unwrap();
    let owner = store.require_runtime_owner().unwrap();
    let index = owner.private_executions.get().unwrap();
    let root = native_control::parent(&c, parent).unwrap().unwrap();
    let mounted = index.0.read().unwrap();
    let basis = mounted.call_basis(Some(&root), parent, &action).unwrap();
    let empty = State::default();
    let state = if matches!(action, Action::Prepare(_)) {
        &empty
    } else {
        &*mounted
    };
    let old = state.sip.children.get(parent);
    let data = Data {
        origin: basis.origin.clone(),
        at: mounted.sip.children[parent].at,
        previous: old.map_or([0; 32], |o| o.seal),
        revision: old.map_or(1, |o| o.revision + 1),
        action,
        progress: None,
        notice: None,
    };
    state.sip_step(&basis, &data).is_ok()
}

/// Controlled stale process observation. Only mutate this isolated test
/// projection, never the signed receipt or the caller's original handle.
pub(crate) fn invalidate(store: &Store, parent: &str, fault: &str) {
    let owner = store.require_runtime_owner().unwrap();
    let mut state = owner.private_executions.get().unwrap().0.write().unwrap();
    let child = Arc::make_mut(state.sip.children.get_mut(parent).unwrap());
    match fault {
        "runtime" => child.runtime = "other-runtime".into(),
        "cancel" => child.cancelled = true,
        "generation" | "core" => {
            let mut details = json(child.connected.as_deref().unwrap()).unwrap();
            if fault == "core" {
                details["runtime_connection_id"] = json!("other-core");
            } else {
                details["generation"] = json!(2);
            }
            child.connected = Some(details.to_string());
        }
        _ => panic!("unexpected test fault {fault}"),
    }
}

/// Simulate a stale Ready flag without an accepted or confirmed call.
pub(crate) fn unobserved_ready(store: &Store, parent: &str) {
    let owner = store.require_runtime_owner().unwrap();
    let mut state = owner.private_executions.get().unwrap().0.write().unwrap();
    let child = Arc::make_mut(state.sip.children.get_mut(parent).unwrap());
    assert!(child.ready.is_none() && child.connected.is_none() && !child.accepted);
    child.ready = Some(child.at);
    let stale=serde_json::json!({"generation":1,"private_audio":true,"private_consultation_record_id":parent,
        "runtime_connection_id":"unobserved","call_id":"unobserved"}).to_string();
    child.answer = Some(stale.clone());
    child.connected = Some(stale);
}
