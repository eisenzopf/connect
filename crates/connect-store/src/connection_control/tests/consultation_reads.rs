//! Controlled native observations qualify current Store custody, never physical media.
use super::*;
use crate::{AuthorityMode, AuthorityScope, NativeConsultationOrigin, NativeMediaOrigin};
use connect_protocol::transitions::{
    HoldTreatment, OperationState, TransitionCommand, TransitionIntent,
};
use std::sync::Arc;

pub(super) fn ready(f: &Fixture, actor: usize) -> Arc<NativeMediaOrigin> {
    let request = f.native_request_for(actor, 600, &format!("consult-{actor}"));
    ready_request(f, actor, request)
}
pub(super) fn ready_request(
    f: &Fixture,
    actor: usize,
    request: crate::PeerAuthorityRequest,
) -> Arc<NativeMediaOrigin> {
    f.retained_offer(actor, &request)
}
pub(super) fn fixture() -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    fixture_for_handoff(false)
}
pub(super) fn fixture_for_handoff(
    observe: bool,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    fixture_on(Fixture::new(), observe)
}
/// The consulted person's kind is fixed when the identity is created.
pub(super) fn fixture_with_consultant(
    kind: IdentityKind,
    observe: bool,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    let f = Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, kind, IdentityKind::System],
    );
    fixture_on(f, observe)
}
fn fixture_on(
    f: Fixture,
    observe: bool,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    fixture_sources(f, observe, 3)
}
pub(super) fn fixture_sources(
    f: Fixture,
    observe: bool,
    ready_count: usize,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    fixture_with_deadline(f, observe, ready_count, None)
}
pub(super) fn fixture_with_deadline(
    mut f: Fixture,
    observe: bool,
    ready_count: usize,
    ttl: Option<i64>,
) -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    TransitionCommand,
    NativeConsultationOrigin,
) {
    grant_consultation_scopes(&mut f, observe);
    let sources = (0..ready_count).map(|i| ready(&f, i)).collect::<Vec<_>>();
    let (command, origin) = admit_consultation(&f, &sources, ttl);
    (f, sources, command, origin)
}

pub(super) fn grant_consultation_scopes(f: &mut Fixture, observe: bool) {
    for index in 0..3 {
        let identity = f.store.revalidate(&f.keys[index]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        if observe && index == 0 {
            scope.operations.push("session.observation".into());
        }
        if observe && index == 2 {
            scope.operations.push("session.handoff".into());
        }
        if index == 0 {
            scope
                .operations
                .extend(["session.consult".into(), "operation.cancel".into()]);
        }
        f.keys[index] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
}

pub(super) fn admit_consultation(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    ttl: Option<i64>,
) -> (TransitionCommand, NativeConsultationOrigin) {
    let command = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: "native-consultation".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(sources[0].connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: TransitionIntent::Consult {
            retained_connid: sources[1].connection_id().into(),
            private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
    };
    if let Some(ttl) = ttl {
        f.store
            .admit_transition(&f.keys[0], command.clone().with_expiry(crate::now() + ttl))
            .unwrap();
    } else {
        f.store
            .admit_transition_command(&f.keys[0], command.clone())
            .unwrap();
    }
    let origin = f
        .store
        .native_consultation_origin(&f.keys[0], command.clone())
        .unwrap();
    (command, origin)
}
#[test]
fn native_consultation_planning_binds_complete_private_set_and_current_original_sources_without_effects(
) {
    let (f, sources, command, origin) = fixture();
    let before = (
        f.count("operations"),
        f.count("operation_effects"),
        f.count("journal"),
    );
    let read = f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        )
        .unwrap();
    assert!(read.current());
    assert_eq!(read.origin().record_id(), origin.record_id());
    let private = read
        .media(sources[0].connection_id(), Some(sources[2].connection_id()))
        .unwrap();
    assert!(private.permits_subscriptions());
    assert_eq!(
        private.source().unwrap().connection.participant_id,
        f.pids[2]
    );
    assert!(read
        .media(sources[1].connection_id(), Some(sources[0].connection_id()))
        .is_none());
    assert!(f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .is_err());
    drop(read);
    // The metadata origin alone has no idle reader and does not block writers.
    drop(
        f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
    let mut wrong = command;
    wrong.expected_revision += 1;
    assert!(f
        .store
        .native_consultation_origin(&f.keys[0], wrong)
        .is_err());
    assert!(f
        .store
        .native_consultation_origin(
            &f.keys[1],
            TransitionCommand {
                payload_extensions: Default::default(),
                operation_id: origin.request().operation_id.clone(),
                conversation_id: origin.request().conversation_id.clone(),
                session_id: origin.request().session_id.clone(),
                connection_id: origin.request().connection_id.clone(),
                expected_revision: origin.request().expected_revision,
                intent: origin.request().intent.clone()
            }
        )
        .is_err());
    assert_eq!(
        before,
        (
            f.count("operations"),
            f.count("operation_effects"),
            f.count("journal")
        )
    );
    let row = f
        .store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "native-consultation".into(),
            },
        )
        .unwrap();
    assert_eq!(row.state, OperationState::Accepted);
    assert!(row.effects.is_empty());
}
#[test]
fn native_consultation_planning_refuses_incomplete_wrong_duplicate_and_changed_native_generations()
{
    let (f, sources, _, origin) = fixture();
    for (remote, private) in [
        (1, vec![sources[0].clone()]),
        (0, vec![sources[0].clone(), sources[2].clone()]),
        (1, vec![sources[0].clone(), sources[1].clone()]),
        (1, vec![sources[0].clone(), sources[0].clone()]),
    ] {
        assert!(f
            .store
            .try_native_consultation_read(&origin, &sources[remote], &private)
            .is_err());
    }
    f.retire_offer(&sources[2]);
    assert!(f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
}
#[test]
fn native_consultation_planning_rechecks_private_receiver_and_original_consult_grants() {
    for revoked in [0, 2] {
        let (f, sources, _, origin) = fixture();
        let admin = f.store.revalidate(&f.admin).unwrap();
        f.store.revoke(&admin, &f.keys[revoked]).unwrap();
        assert!(f
            .store
            .try_native_consultation_read(
                &origin,
                &sources[1],
                &[sources[0].clone(), sources[2].clone()]
            )
            .is_err());
    }
}
#[test]
fn native_consultation_origin_cannot_cross_kernels_or_cancelled_roots() {
    let (f, sources, command, origin) = fixture();
    let foreign = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    assert!(foreign
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
    drop(foreign);
    f.store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-private".into(),
                target_operation_id: command.operation_id,
                reason: None,
            },
        )
        .unwrap();
    assert!(f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
}

/// Whatever stopped the worker, an original that reached no engine ends with
/// that reason. The issuer's credential may be gone by then.
#[test]
fn an_unstarted_consultation_ends_with_its_reason_after_its_credential_is_gone() {
    let (f, _, command, origin) = fixture();
    let record = origin.record_id();
    let state = || {
        let c = f.store.connection().unwrap();
        crate::runtime_membership::topology::attempts::control::parent(&c, record)
            .unwrap()
            .unwrap()
            .progress
            .state
    };
    let fail = |record: &str, command: &TransitionCommand, code: &str| {
        f.store
            .fail_native_consultation_preflight(record, command, code)
            .map_err(|error| error.code)
    };
    let mut other = command.clone();
    other.operation_id = "another".into();
    assert_eq!(fail(record, &other, "conflict"), Err("forbidden".into()));
    assert_eq!(fail(record, &command, "Free text"), Err("forbidden".into()));
    assert_eq!(state(), OperationState::Accepted);
    f.revoke_key(&origin.credential);
    // The issuer may list the same people in any order.
    let mut command = command;
    let TransitionIntent::Consult {
        private_participants,
        ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    private_participants.sort();
    private_participants.reverse();
    assert_eq!(fail(record, &command, "preflight-timeout"), Ok(true));
    assert_eq!(state(), OperationState::Failed);
    assert_eq!(fail(record, &command, "conflict"), Ok(false), "once only");
}

#[test]
fn native_consultation_origin_and_native_metadata_do_not_keep_a_predecessor_runtime_alive() {
    let (f, sources, command, origin) = fixture();
    // The origin and the media metadata outlive the installation they name.
    // They neither keep it open nor work in the next one.
    let epoch = f.store.runtime_epoch().to_owned();
    let successor = f.restart();
    let store = &successor.store;
    assert_ne!(store.runtime_epoch(), epoch);
    assert!(store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()]
        )
        .is_err());
    let get = connect_protocol::transitions::OperationAction::Get {
        operation_id: command.operation_id.clone(),
    };
    assert!(store
        .native_consultation_origin(&origin.credential, command)
        .is_err());
    let original = store
        .execute_operation_action(&origin.credential, get)
        .unwrap();
    assert_eq!(original.record_id, origin.record_id());
    assert!(original.effects.is_empty());
}

#[test]
fn native_consultation_planning_clips_a_separate_controller_credential_expiry() {
    let (f, sources, command, _) = fixture();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.consult".into());
    let expiry = crate::now() + 3;
    let credential = f.store.issue(&actor.identity_id, scope, expiry).unwrap();
    let origin = f
        .store
        .native_consultation_origin(&credential.id, command)
        .unwrap();
    let read = f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        )
        .unwrap();
    assert!(read.current());
    assert!(read.expires_at() <= expiry);
}

/// A cursor's position counts the whole installation. A member who is not
/// consulted must not be able to read from it that others consult privately.
#[test]
fn a_member_cursor_does_not_show_that_others_consult_privately() {
    let mut f = Fixture::new();
    grant_consultation_scopes(&mut f, false);
    let sources = (0..3).map(|i| ready(&f, i)).collect::<Vec<_>>();
    let outsider = f.keys[3].clone();
    let send = |id: &str| {
        f.store
            .execute(
                &f.keys[1],
                &Operation::Send {
                    request_id: id.into(),
                    conversation_id: f.cid.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all(id),
                },
            )
            .unwrap();
    };
    let inbox = |key: &str, mut cursor: Option<String>| loop {
        let Outcome::Inbox {
            events,
            cursor: next,
        } = f
            .store
            .execute(
                key,
                &Operation::Inbox {
                    cursor: cursor.clone(),
                    limit: 100,
                    wait_ms: 0,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        if events.is_empty() {
            return cursor;
        }
        cursor = next;
    };
    let actor = f.store.revalidate(&outsider).unwrap();
    let other = f.store.revalidate(&f.keys[1]).unwrap();
    let position =
        |cursor: &Option<String>| position_of(&f.store.connection().unwrap(), &actor, cursor);
    send("first");
    let start = inbox(&outsider, None);
    send("second");
    let quiet = inbox(&outsider, start.clone());
    admit_consultation(&f, &sources, None);
    send("third");
    let after = inbox(&outsider, quiet.clone());
    // The position itself does move past the private work.
    assert!(position(&after) - position(&quiet) > position(&quiet) - position(&start));

    // Nothing in the token shows that.
    let tokens = [&start, &quiet, &after].map(|v| v.clone().unwrap());
    for token in &tokens {
        let raw = token.split('.').next().unwrap();
        assert!(hex::decode(raw).is_err(), "a readable cursor");
        assert!(token.starts_with("ev1_"));
        assert_eq!(token.len(), 212);
    }
    // A repeated read gets the same token. Another reader's differs.
    let c = f.store.connection().unwrap();
    let again = |resource: &str| {
        crate::cursor::encode(
            &c,
            &actor.identity_id,
            resource,
            position_of(&c, &actor, &after),
        )
        .unwrap()
    };
    assert_eq!(Some(again("inbox")), after);
    let theirs = position_of(&c, &actor, &after);
    assert_ne!(
        crate::cursor::encode(&c, &other.identity_id, "inbox", theirs).ok(),
        after
    );
    // It belongs to this list and this reader only.
    for (identity, resource) in [
        (&actor.identity_id, format!("history:{}", f.cid)),
        (&other.identity_id, "inbox".to_owned()),
    ] {
        assert_eq!(
            crate::cursor::decode(&c, identity, &resource, after.as_deref())
                .unwrap_err()
                .code,
            "invalid-request"
        );
    }
    let history = again(&format!("history:{}", f.cid));
    assert_eq!(
        crate::cursor::decode(&c, &actor.identity_id, "history:another", Some(&history))
            .unwrap_err()
            .code,
        "invalid-request"
    );
}
fn position_of(c: &rusqlite::Connection, actor: &crate::Actor, cursor: &Option<String>) -> i64 {
    crate::cursor::decode(c, &actor.identity_id, "inbox", cursor.as_deref()).unwrap()
}
