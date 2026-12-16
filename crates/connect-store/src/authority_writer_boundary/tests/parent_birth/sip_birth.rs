//! Queued SIP intent must not interrupt already admitted Session media.
use super::*;

fn accepted(p: &Parents) -> connect_protocol::Session {
    let credential =
        p.f.store
            .issue(&p.peer, Scope::operator(), crate::now() + 600)
            .unwrap();
    p.f.store.telephone_fixture().unwrap();
    let _host = p.f.store.task_media_host_for_test();
    let session = invited(p, "sip-birth-session");
    let Outcome::Session(accepted) =
        p.f.store
            .execute(
                &credential.id,
                &Operation::SessionAccept {
                    request_id: "sip-birth-accept".into(),
                    conversation_id: p.cid.clone(),
                    session_id: session.id,
                },
            )
            .unwrap()
    else {
        panic!()
    };
    accepted
}
fn dial(p: &Parents, session: &str) -> connect_protocol::SipLeg {
    let Outcome::SipLeg(leg) =
        p.f.store
            .execute(
                &p.f.credential,
                &Operation::SipDial {
                    request_id: "sip-birth-dial".into(),
                    conversation_id: p.cid.clone(),
                    session_id: session.into(),
                    destination: "sip:synthetic@127.0.0.1:5099".into(),
                },
            )
            .unwrap()
    else {
        panic!()
    };
    leg
}
fn insert(
    c: &Connection,
    p: &Parents,
    session: &str,
    id: &str,
    state: &str,
    actor: &str,
) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO sip_legs(id,conversation_id,session_id,credential_id,actor_id,destination,state,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'sip:synthetic@127.0.0.1:5099',?6,?7,?7)", rusqlite::params![id,p.cid,session,p.f.credential,actor,state,crate::now()])
}

#[test]
fn public_pending_sip_intent_and_replay_preserve_existing_session_read() {
    let p = fixture();
    let session = accepted(&p);
    let read =
        p.f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&p.cid, AuthorityMode::Read).unwrap()
            ])
            .unwrap();
    let before = p.f.store.authority.test_admission_attempts();
    let leg = dial(&p, &session.id);
    assert_eq!(leg.state, "pending");
    assert!(leg.connection_id.is_none());
    assert_eq!(dial(&p, &session.id), leg);
    assert_eq!(
        p.f.store.authority.test_admission_attempts(),
        before,
        "a queued intent must not queue a writer behind admitted media"
    );
    assert!(read.covers(&[AuthorityScope::conversation(&p.cid, AuthorityMode::Read).unwrap()]));
    let c = p.f.store.connection().unwrap();
    assert!(!matched(&c, "sip-leg", &leg.id, &p.cid));
    let count: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM resource_audiences WHERE kind='sip_leg' AND id=?1",
            [&leg.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
    let expected = crate::audience::session_runtime(&c)
        .unwrap()
        .memberships
        .original_epochs(&p.cid, &session.id)
        .unwrap();
    let actual = c.prepare(
        "SELECT participant_id,membership_epoch FROM resource_audiences WHERE kind='sip_leg' AND id=?1 ORDER BY participant_id,membership_epoch",
    ).unwrap().query_map([&leg.id], |r| Ok((r.get::<_,String>(0)?, r.get::<_,u64>(1)?)))
        .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(actual, expected);
    let legacy: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM resource_audiences WHERE kind='session' AND id=?1",
            [&session.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(legacy, 0);
    assert!(c
        .execute(
            "DELETE FROM resource_audiences WHERE kind='sip_leg' AND id=?1",
            [&leg.id]
        )
        .is_err());
}

#[test]
fn sip_birth_requires_exact_namespace_pending_shape_and_original_audience() {
    let p = fixture();
    let session = accepted(&p);
    let c = p.f.store.connection().unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(insert(
        &c,
        &p,
        &session.id,
        "missing-permit",
        "pending",
        &p.f.identity
    )
    .is_err());
    let birth =
        p.f.store
            .authority_writer_boundary
            .new_sip_leg_birth(&c, "fresh-sip", &p.cid)
            .unwrap();
    assert!(matched(&c, "sip-leg", "fresh-sip", &p.cid));
    assert!(!matched(&c, "call", "fresh-sip", &p.cid));
    assert!(!matched(&c, "sip-leg", "wrong-id", &p.cid));
    assert!(!matched(&c, "sip-leg", "fresh-sip", "wrong-room"));
    assert!(insert_call(&c, &p, "fresh-sip").is_err());
    assert!(insert_session(&c, &p, "fresh-sip", "invited").is_err());
    assert!(insert(&c, &p, &session.id, "fresh-sip", "active", &p.f.identity).is_err());
    assert!(insert(&c, &p, &session.id, "fresh-sip", "pending", &p.third).is_err());
    assert!(c.execute("INSERT INTO sip_legs(id,conversation_id,session_id,credential_id,actor_id,destination,state_revision,created_at,updated_at) VALUES('fresh-sip',?1,?2,?3,?4,'sip:synthetic@127.0.0.1:5099',1,?5,?5)",rusqlite::params![p.cid,session.id,p.f.credential,p.f.identity,crate::now()]).is_err(), "fresh birth requires the original pending revision zero");
    insert(&c, &p, &session.id, "fresh-sip", "pending", &p.f.identity).unwrap();
    let audience = birth.sip_audience(&p.cid, &session.id).unwrap();
    assert!(birth.sip_audience(&p.cid, &session.id).is_err());
    let selected: Vec<(String, u64)> = serde_json::from_str(&audience).unwrap();
    let (pid, epoch) = &selected[0];
    let check = |sid: &str, epoch: u64| {
        c.query_row(
            &format!("SELECT {PARENT_BIRTH_FUNCTION}('fresh-sip',?1,?2,?3,?4)"),
            rusqlite::params![p.cid, sid, pid, epoch],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(check(&session.id, *epoch));
    assert!(!check("other-session", *epoch));
    assert!(!check(&session.id, epoch + 1));
    assert!(c.execute(
        "INSERT INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) VALUES('sip_leg','fresh-sip',?1,?2,?3)",
        rusqlite::params![p.cid, pid, epoch + 1],
    ).is_err());
    assert!(c.execute("INSERT INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) SELECT 'sip_leg','fresh-sip',conversation_id,participant_id,membership_epoch FROM participants WHERE conversation_id=?1 AND identity_id=?2",rusqlite::params![p.cid,p.third]).is_err(),"a current unselected third member cannot be added");
    assert!(c.execute("INSERT OR REPLACE INTO audience_resources(kind,id,conversation_id,owner_id) VALUES('sip_leg','fresh-sip',?1,?2)",rusqlite::params![p.cid,p.third]).is_err(),"a birth never covers an existing unique victim");
    drop(birth);
    assert!(!check(&session.id, *epoch));
    c.execute_batch("COMMIT").unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(p
        .f
        .store
        .authority_writer_boundary
        .new_sip_leg_birth(&c, "fresh-sip", &p.cid)
        .is_err());
    assert!(c.execute("INSERT INTO resource_audiences(kind,id,conversation_id,participant_id,membership_epoch) SELECT 'sip_leg','fresh-sip',conversation_id,participant_id,membership_epoch FROM participants WHERE conversation_id=?1 AND identity_id=?2",rusqlite::params![p.cid,p.third]).is_err());
    c.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn sip_birth_rejects_readonly_foreign_commit_and_stale_nonce() {
    let p = fixture();
    let session = accepted(&p);
    let foreign = fixture();
    let c = p.f.store.connection().unwrap();
    let other = foreign.f.store.connection().unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(p
        .f
        .store
        .authority_writer_boundary
        .new_sip_leg_birth(&other, "fresh-sip", &p.cid)
        .is_err());
    other.execute_batch("ROLLBACK").unwrap();
    c.execute_batch("BEGIN DEFERRED").unwrap();
    let _: i64 = c
        .query_row("SELECT COUNT(*) FROM sip_legs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        c.transaction_state(Some(rusqlite::DatabaseName::Main))
            .unwrap(),
        rusqlite::TransactionState::Read
    );

    assert!(p
        .f
        .store
        .authority_writer_boundary
        .new_sip_leg_birth(&c, "fresh-sip", &p.cid)
        .is_err());
    c.execute_batch("ROLLBACK; BEGIN IMMEDIATE").unwrap();
    let wrong =
        p.f.store
            .authority_writer_boundary
            .new_sip_leg_birth(&c, "fresh-sip", "wrong-room")
            .unwrap();
    assert!(insert(&c, &p, &session.id, "fresh-sip", "pending", &p.f.identity).is_err());
    drop(wrong);
    c.execute_batch("ROLLBACK; BEGIN IMMEDIATE").unwrap();
    let old =
        p.f.store
            .authority_writer_boundary
            .new_sip_leg_birth(&c, "fresh-sip", &p.cid)
            .unwrap();
    insert(&c, &p, &session.id, "fresh-sip", "pending", &p.f.identity).unwrap();
    assert!(c.execute_batch("COMMIT").is_err());
    assert!(c.is_autocommit());
    assert!(!matched(&c, "sip-leg", "fresh-sip", &p.cid));
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let new =
        p.f.store
            .authority_writer_boundary
            .new_sip_leg_birth(&c, "fresh-sip", &p.cid)
            .unwrap();
    drop(old);
    assert!(matched(&c, "sip-leg", "fresh-sip", &p.cid));
    insert(&c, &p, &session.id, "fresh-sip", "pending", &p.f.identity).unwrap();
    drop(new);
    c.execute_batch("COMMIT").unwrap();
    assert!(!matched(&c, "sip-leg", "fresh-sip", &p.cid));
}

#[test]
fn sip_dial_and_end_bind_the_journal_issuer_and_original_appearances() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("sip.sqlite3"), Limits::default()).unwrap();
    let _writer = store.telephone_fixture().unwrap();
    let until = crate::now() + 600;
    let identity = |alias: &str| {
        let person = store.create_identity(alias).unwrap();
        let grant = store.issue(&person.id, Scope::operator(), until).unwrap();
        (person.id, grant.id)
    };
    let (caller, caller_key) = identity("sip-caller");
    let (peer, peer_key) = identity("sip-peer");
    let (third, third_key) = identity("sip-third");
    let _host = store.task_media_host_for_test();
    let Outcome::Conversation(room) = store
        .execute(
            &caller_key,
            &Operation::Create {
                request_id: "sip-room".into(),
                request: CreateRequest::persistent(vec![peer.clone(), third.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("expected a room")
    };
    let Outcome::Session(invitation) = store
        .execute(
            &caller_key,
            &Operation::SessionInvite {
                request_id: "invite-journal-peer".into(),
                conversation_id: room.id.clone(),
                participant_id: peer.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("expected an invitation")
    };
    let Outcome::Session(session) = store
        .execute(
            &peer_key,
            &Operation::SessionAccept {
                request_id: "accept-journal-peer".into(),
                conversation_id: room.id.clone(),
                session_id: invitation.id,
            },
        )
        .unwrap()
    else {
        panic!("expected acceptance")
    };
    assert_eq!(session.state, "accepted");
    {
        let c = store.connection().unwrap();
        let imported: i64 = c.query_row(
            "SELECT (SELECT count(*) FROM main.identities) + (SELECT count(*) FROM main.credentials)",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(
            imported, 0,
            "fixture must use only journal-assigned principals"
        );
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        let birth = store
            .authority_writer_boundary
            .new_sip_leg_birth(&c, "crossed-issuer", &room.id)
            .unwrap();
        // Both credentials are genuine. A permit for the new name cannot
        // attach the peer's credential to the caller's identity.
        let crossed = c.execute(
            "INSERT INTO sip_legs(id,conversation_id,session_id,credential_id,actor_id,destination,created_at,updated_at)
             VALUES('crossed-issuer',?1,?2,?3,?4,'sip:synthetic@127.0.0.1:5099',?5,?5)",
            rusqlite::params![room.id, session.id, peer_key, caller, crate::now()],
        );
        assert!(crossed.is_err());
        drop(birth);
        c.execute_batch("ROLLBACK").unwrap();
    }
    let dial = Operation::SipDial {
        request_id: "dial-journal".into(),
        conversation_id: room.id.clone(),
        session_id: session.id.clone(),
        destination: "sip:synthetic@127.0.0.1:5099".into(),
    };
    let Outcome::SipLeg(leg) = store.execute(&caller_key, &dial).unwrap() else {
        panic!("expected pending SIP leg")
    };
    assert_eq!(leg.state, "pending");
    assert_eq!(
        store.execute(&caller_key, &dial).unwrap(),
        Outcome::SipLeg(leg.clone())
    );
    {
        let c = store.connection().unwrap();
        let owner: (String, String) = c
            .query_row(
                "SELECT a.owner_id, l.credential_id FROM audience_resources a JOIN sip_legs l
             ON l.id=a.id AND l.conversation_id=a.conversation_id
             WHERE a.kind='sip_leg' AND a.id=?1 AND a.conversation_id=?2",
                rusqlite::params![leg.id, room.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(owner, (caller.clone(), caller_key.clone()));
        let actual = c
            .prepare(
                "SELECT participant_id,membership_epoch FROM resource_audiences
             WHERE kind='sip_leg' AND id=?1 ORDER BY participant_id,membership_epoch",
            )
            .unwrap()
            .query_map([&leg.id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let original = crate::audience::session_runtime(&c)
            .unwrap()
            .memberships
            .original_epochs(&room.id, &session.id)
            .unwrap();
        assert_eq!(original.len(), 2);
        assert_eq!(actual, original);
    }
    let end = Operation::SipEnd {
        request_id: "end-journal".into(),
        conversation_id: room.id,
        sip_leg_id: leg.id.clone(),
    };
    assert_eq!(
        store.execute(&third_key, &end).unwrap_err().code,
        "forbidden"
    );
    let Outcome::SipLeg(ended) = store.execute(&caller_key, &end).unwrap() else {
        panic!("expected cancellation")
    };
    assert_eq!(ended.state, "cancelled");
    assert_eq!(
        store.execute(&caller_key, &end).unwrap(),
        Outcome::SipLeg(ended)
    );
    let c = store.connection().unwrap();
    let issuer: String = c.query_row(
        "SELECT credential_id FROM media_end_intents
         WHERE resource_id=?1 AND kind='sip_end' AND wire_request_id='end-journal' AND state='fulfilled'",
        [&leg.id], |r| r.get(0),
    ).unwrap();
    assert_eq!(issuer, caller_key);
    assert_eq!(
        c.query_row("SELECT count(*) FROM main.identities", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM main.credentials", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}
