//! New invited Session/pending Call metadata, never existing role authority.
use super::*;
use crate::changed_rows::Changed as _;
use connect_protocol::{conversations::CreateRequest, Operation, Outcome};

struct Parents {
    f: Fixture,
    cid: String,
    peer: String,
    third: String,
    route: String,
}
fn fixture() -> Parents {
    let f = Fixture::new("parent-birth-owner");
    let peer = f.store.create_identity("parent-birth-ai").unwrap().id;
    let third = f.store.create_identity("parent-birth-third").unwrap().id;
    {
        let writer = f.store.write_identity_authority(&peer).unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute("UPDATE identities SET kind='ai' WHERE id=?1", [&peer])
            .changed();
    }
    // The room and its route are rows seeded under their real writers. Their
    // commands need a Session owner, which keeps both out of these tables.
    let cid = f.room(
        &format!("conv_parent_birth_{}", uuid::Uuid::new_v4()),
        &[&peer, &third],
    );
    let route = "parent-birth-route".to_owned();
    {
        let scopes = [
            f.scope(AuthorityMode::Write),
            AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap(),
        ];
        let writer = f.store.try_acquire_authority(&scopes).unwrap();
        let c = f.store.connection_with_authority(&writer).unwrap();
        assert_eq!(c.execute("INSERT INTO voice_routes(id,conversation_id,identity_id,assistant_id,phone_number_id,destinations,enabled) VALUES(?1,?2,?3,?4,?5,'[\"+12025550101\"]',1)",rusqlite::params![route,cid,f.identity,uuid::Uuid::new_v4().to_string(),uuid::Uuid::new_v4().to_string()]).unwrap(), 1);
    }
    Parents {
        f,
        cid,
        peer,
        third,
        route,
    }
}
fn invited(p: &Parents, id: &str) -> connect_protocol::Session {
    let Outcome::Session(session) =
        p.f.store
            .execute(
                &p.f.credential,
                &Operation::SessionInvite {
                    request_id: id.into(),
                    conversation_id: p.cid.clone(),
                    participant_id: p.peer.clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
    else {
        panic!()
    };
    session
}
fn call(p: &Parents, id: &str) -> connect_protocol::Call {
    let Outcome::Call(call) =
        p.f.store
            .execute(
                &p.f.credential,
                &Operation::CallStart {
                    request_id: id.into(),
                    conversation_id: p.cid.clone(),
                    route_id: p.route.clone(),
                    destination: "+12025550101".into(),
                },
            )
            .unwrap()
    else {
        panic!()
    };
    call
}
fn matched(c: &Connection, kind: &str, id: &str, cid: &str) -> bool {
    c.query_row(
        &format!("SELECT {PARENT_BIRTH_FUNCTION}(?1,?2,?3)"),
        [kind, id, cid],
        |row| row.get(0),
    )
    .unwrap()
}
fn insert_session(c: &Connection, p: &Parents, id: &str, state: &str) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'[\"audio\"]',?6,?6)",rusqlite::params![id,p.cid,p.f.identity,p.peer,state,crate::now()])
}
fn insert_call(c: &Connection, p: &Parents, id: &str) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO voice_calls(id,conversation_id,route_id,credential_id,destination) VALUES(?1,?2,?3,?4,'+12025550101')",rusqlite::params![id,p.cid,p.route,p.f.credential])
}

#[test]
fn public_invited_provider_session_and_pending_call_preserve_original_read_and_replay() {
    // The Session owner holds a new Session and its roster; the room, the
    // route and both births are made by the ordinary commands.
    let directory = tempfile::tempdir().unwrap();
    let store = Store::initialize_owned_for_test(
        &directory.path().join("state.sqlite3"),
        connect_protocol::Limits::default(),
    )
    .unwrap();
    let owner = store.create_identity("parent-birth-owner").unwrap().id;
    let peer = store.create_identity("parent-birth-peer").unwrap().id;
    let key = store
        .issue(&owner, crate::Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "room".into(),
                request: CreateRequest::persistent(vec![peer.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let cid = room.id;
    store
        .configure_voice_route(
            &key,
            &crate::VoiceRoute {
                id: "parent-birth-route".into(),
                conversation_id: cid.clone(),
                identity_id: peer.clone(),
                assistant_id: uuid::Uuid::new_v4().to_string(),
                phone_number_id: uuid::Uuid::new_v4().to_string(),
                destinations: vec!["+12025550101".into()],
                enabled: true,
            },
        )
        .unwrap();
    let _host = store.session_host_for_test();
    let invite = |id: &str| {
        let Outcome::Session(session) = store
            .execute(
                &key,
                &Operation::SessionInvite {
                    request_id: id.into(),
                    conversation_id: cid.clone(),
                    participant_id: peer.clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        else {
            panic!("session")
        };
        session
    };
    let start = |id: &str| {
        let Outcome::Call(call) = store
            .execute(
                &key,
                &Operation::CallStart {
                    request_id: id.into(),
                    conversation_id: cid.clone(),
                    route_id: "parent-birth-route".into(),
                    destination: "+12025550101".into(),
                },
            )
            .unwrap()
        else {
            panic!("call")
        };
        call
    };
    // Media in the room holds its reader for as long as it flows.
    let read = store
        .try_acquire_authority(&[AuthorityScope::conversation(&cid, AuthorityMode::Read).unwrap()])
        .unwrap();
    let before = store.authority.test_admission_attempts();
    let attempts = || store.authority.test_admission_attempts() - before;
    let began = std::time::Instant::now();
    let session = invite("new-session");
    assert!(began.elapsed() < std::time::Duration::from_secs(1));
    assert_eq!(session.state, "invited");
    assert_eq!(session.media, vec!["audio"]);
    assert_eq!(session.initiator_id, owner);
    assert_eq!(session.participant_id, peer);
    // An invitation is authorized at admission: one attempt, which is
    // admitted beside the held reader and not queued behind it.
    assert_eq!(attempts(), 1);
    assert_eq!(invite("new-session"), session);
    // The replay is a command of its own and is admitted the same way.
    assert_eq!(attempts(), 2);
    let pending = start("new-call");
    assert_eq!(pending.state, "pending");
    assert_eq!(start("new-call"), pending);
    assert_eq!(attempts(), 2, "a pending call takes no admission");
    // Both births and both replays returned while the reader was held.
    assert!(read.covers(&[AuthorityScope::conversation(&cid, AuthorityMode::Read).unwrap()]));
    drop(read);
    // Under a held writer an invitation waits the product's bounded time
    // for the release and is then told busy.
    let wait = crate::authority_fences::DEFAULT_WAIT;
    let margin = std::time::Duration::from_secs(1);
    let scope = || [AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap()];
    let under_a_writer = |id: &str| {
        store.execute(
            &key,
            &Operation::SessionInvite {
                request_id: id.into(),
                conversation_id: cid.clone(),
                participant_id: peer.clone(),
                media: vec!["audio".into()],
            },
        )
    };
    let writer = store.try_acquire_authority(&scope()).unwrap();
    let began = std::time::Instant::now();
    assert_eq!(
        under_a_writer("under-a-writer").unwrap_err().code,
        "authority-busy"
    );
    assert!(began.elapsed() < wait + margin, "{:?}", began.elapsed());
    drop(writer);
    // A writer released inside that wait lets the invitation through at once.
    let writer = store.try_acquire_authority(&scope()).unwrap();
    let release = wait / 4;
    let began = std::time::Instant::now();
    std::thread::scope(|threads| {
        threads.spawn(move || {
            std::thread::sleep(release);
            drop(writer);
        });
        assert!(matches!(
            under_a_writer("after-a-release"),
            Ok(Outcome::Session(_))
        ));
    });
    assert!(began.elapsed() >= release);
    assert!(began.elapsed() < wait, "{:?}", began.elapsed());
}

#[test]
fn invited_session_birth_is_exact_kind_shape_and_never_old_parent_extension() {
    let p = fixture();
    // A call birth can never allocate a Session. An installed Session
    // receives an immutable owner receipt instead of a transient SQL permit.
    let c = p.f.store.connection().unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let birth =
        p.f.store
            .authority_writer_boundary
            .new_call_birth(&c, "fresh-session", &p.cid)
            .unwrap();
    assert!(matched(&c, "call", "fresh-session", &p.cid));
    assert!(!matched(&c, "invited-session", "fresh-session", &p.cid));
    for state in ["active", "invited"] {
        assert!(insert_session(&c, &p, "fresh-session", state).is_err());
    }
    let old_id = "old-session";
    // The third participant is a valid current member, but was never selected
    // as initiator/invitee for either the original or the new Session.
    for sid in [old_id, "fresh-session"] {
        assert!(c.execute("INSERT INTO session_participants(session_id,conversation_id,tenant_id,participant_id,membership_epoch,role,state) SELECT ?1,conversation_id,tenant_id,participant_id,membership_epoch,'participant','invited' FROM participants WHERE conversation_id=?2 AND identity_id=?3",rusqlite::params![sid,p.cid,p.third]).is_err());
    }
    assert!(c.execute("INSERT OR REPLACE INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) SELECT 'session',?1,conversation_id,participant_id,membership_epoch FROM participants WHERE conversation_id=?2 AND identity_id=?3",rusqlite::params![old_id,p.cid,p.third]).is_err());
    assert!(c
        .execute(
            "UPDATE session_participants SET role='observer' WHERE session_id=?1",
            [&old_id]
        )
        .is_err());
    drop(birth);
    c.execute_batch("COMMIT").unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(c.execute("INSERT INTO session_participants(session_id,conversation_id,tenant_id,participant_id,membership_epoch,role,state) SELECT 'fresh-session',conversation_id,tenant_id,participant_id,membership_epoch,'participant','present' FROM participants WHERE conversation_id=?1 AND identity_id=?2",rusqlite::params![p.cid,p.f.identity]).is_err(),"the same Unit's next transaction inherits no birth");
    c.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn parent_birth_hooks_reject_commit_and_rollback_stale_nonce_for_each_kind() {
    {
        let kind = "call";
        let p = fixture();
        let c = p.f.store.connection().unwrap();
        c.execute_batch("BEGIN DEFERRED").unwrap();
        let denied =
            p.f.store
                .authority_writer_boundary
                .new_call_birth(&c, "fresh-parent", &p.cid);
        assert!(denied.is_err());
        c.execute_batch("ROLLBACK").unwrap();
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        let old =
            p.f.store
                .authority_writer_boundary
                .new_call_birth(&c, "fresh-parent", &p.cid)
                .unwrap();
        insert_call(&c, &p, "fresh-parent").unwrap();
        assert!(c.execute_batch("COMMIT").is_err());
        assert!(c.is_autocommit());
        assert!(!matched(&c, kind, "fresh-parent", &p.cid));
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        let new =
            p.f.store
                .authority_writer_boundary
                .new_call_birth(&c, "fresh-parent", &p.cid)
                .unwrap();
        drop(old);
        assert!(matched(&c, kind, "fresh-parent", &p.cid));
        drop(new);
        c.execute_batch("COMMIT").unwrap();
        assert!(!matched(&c, kind, "fresh-parent", &p.cid));
    }
}

#[test]
fn parent_birth_refuses_foreign_connection_wrong_cid_and_raw_external_writer() {
    let p = fixture();
    let foreign = fixture();
    let c = p.f.store.connection().unwrap();
    let other = foreign.f.store.connection().unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(p
        .f
        .store
        .authority_writer_boundary
        .new_call_birth(&other, "fresh", &p.cid)
        .is_err());
    let birth =
        p.f.store
            .authority_writer_boundary
            .new_call_birth(&c, "fresh", &foreign.cid)
            .unwrap();
    assert!(insert_call(&c, &p, "fresh").is_err());
    assert!(insert_session(&c, &p, "fresh", "invited").is_err());
    drop(birth);
    c.execute_batch("ROLLBACK").unwrap();
    other.execute_batch("ROLLBACK").unwrap();
    drop(c);
    drop(other);
    let raw = Connection::open(p.f.store.path()).unwrap();
    assert!(insert_session(&raw, &p, "raw-session", "invited").is_err());
    assert!(insert_call(&raw, &p, "raw-call").is_err());
}

mod sip_birth;
