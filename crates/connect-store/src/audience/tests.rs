//! Compare fresh indexed existence checks with the authoritative schema views.
use super::*;
use crate::changed_rows::Changed as _;

fn fixture() -> Connection {
    let c = Connection::open_in_memory().unwrap();
    // Minimal relational inputs isolate audience algebra, including corrupt
    // cross-tenant rows that a current read must refuse. Public Store tests
    // separately exercise real-schema mutations and receipt authorization.
    c.execute_batch("CREATE TABLE identities(id TEXT PRIMARY KEY,tenant_id TEXT,revoked INTEGER);
        CREATE TABLE conversations(id TEXT PRIMARY KEY,tenant_id TEXT,closed INTEGER DEFAULT 0);
        CREATE TABLE participants(participant_id TEXT,conversation_id TEXT,identity_id TEXT,tenant_id TEXT,kind TEXT DEFAULT 'human',role TEXT DEFAULT 'participant',membership_epoch INTEGER,active INTEGER,removal_reason TEXT,PRIMARY KEY(conversation_id,identity_id));
        CREATE TABLE resource_audiences(kind TEXT,id TEXT,conversation_id TEXT,participant_id TEXT,membership_epoch INTEGER,PRIMARY KEY(kind,id,participant_id,membership_epoch));
        CREATE TABLE message_audiences(message_id TEXT,conversation_id TEXT,participant_id TEXT,membership_epoch INTEGER);
        CREATE TABLE artifact_audiences(artifact_id TEXT,conversation_id TEXT,participant_id TEXT,membership_epoch INTEGER);
        CREATE TABLE history_shares(id TEXT PRIMARY KEY,active INTEGER);
        CREATE TABLE history_share_items(sharing_id TEXT,kind TEXT,source_id TEXT,conversation_id TEXT,participant_id TEXT,membership_epoch INTEGER);
        INSERT INTO conversations(id,tenant_id) VALUES('room','tenant'),('other','other-tenant');
        INSERT INTO identities VALUES('alice','tenant',0),('bob','tenant',0),('revoked','tenant',1),('foreign','other-tenant',0),('inactive','tenant',0);
        INSERT INTO participants(participant_id,conversation_id,identity_id,tenant_id,membership_epoch,active) VALUES
          ('a','room','alice','tenant',1,1),('b','room','bob','tenant',1,1),
          ('r','room','revoked','tenant',1,1),('f','room','foreign','other-tenant',1,1),('i','room','inactive','tenant',1,0);
        INSERT INTO history_shares VALUES('sharing',1);").unwrap();
    let migration = include_str!("../../migrations/021_membership_audiences.sql");
    let views = migration
        .split("CREATE VIEW original_content_audiences AS")
        .nth(1)
        .unwrap()
        .split("-- Compound events")
        .next()
        .unwrap();
    c.execute_batch(&format!("CREATE VIEW original_content_audiences AS{views}"))
        .unwrap();
    for kind in kinds() {
        for pid in ["a", "r", "f", "i"] {
            c.execute(
                "INSERT INTO resource_audiences VALUES(?1,'original','room',?2,1)",
                params![kind.as_str(), pid],
            )
            .unwrap();
        }
        c.execute(
            "INSERT INTO resource_audiences VALUES(?1,'old-epoch','room','a',2)",
            [kind.as_str()],
        )
        .unwrap();
        c.execute(
            "INSERT INTO history_share_items VALUES('sharing',?1,'history-only','room','b',1)",
            [kind.as_str()],
        )
        .unwrap();
    }
    for table in ["message_audiences", "artifact_audiences"] {
        c.execute(
            &format!(
                "INSERT INTO {table} VALUES('branch-only','room','a',1),('original','room','a',1)"
            ),
            [],
        )
        .unwrap();
    }
    c
}
fn kinds() -> [ContentKind; 9] {
    [
        ContentKind::Message,
        ContentKind::Artifact,
        ContentKind::Session,
        ContentKind::Call,
        ContentKind::SipLeg,
        ContentKind::ContextDelivery,
        ContentKind::Record,
        ContentKind::Transcript,
        ContentKind::Observation,
    ]
}
fn reference(
    c: &Connection,
    identity: &str,
    room: &str,
    kind: ContentKind,
    id: &str,
    history: bool,
) -> Result<bool> {
    if !history {
        member(c, identity, room, true)?;
    }
    let view = if history {
        "content_audiences"
    } else {
        "original_content_audiences"
    };
    c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM {view} a JOIN participants p ON p.participant_id=a.participant_id AND p.conversation_id=a.conversation_id AND p.membership_epoch=a.membership_epoch AND p.active=1 JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0 JOIN conversations v ON v.id=p.conversation_id AND v.tenant_id=p.tenant_id WHERE a.kind=?1 AND a.id=?2 AND a.conversation_id=?3 AND p.identity_id=?4)"),params![kind.as_str(),id,room,identity],|r|r.get(0)).map_err(|_|Error::storage())
}
fn check(c: &Connection) {
    for kind in kinds() {
        for identity in ["alice", "bob", "revoked", "foreign", "inactive", "missing"] {
            for room in ["room", "other", "missing"] {
                for id in [
                    "original",
                    "old-epoch",
                    "history-only",
                    "branch-only",
                    "missing",
                ] {
                    for history in [false, true] {
                        let expected =
                            reference(c, identity, room, kind, id, history).map_err(|e| e.code);
                        let actual = if history {
                            visible_to_identity(c, identity, room, kind, id)
                        } else {
                            original_to_identity(c, identity, room, kind, id)
                        }
                        .map_err(|e| e.code);
                        assert_eq!(
                            actual, expected,
                            "{identity}/{room}/{kind:?}/{id}/history={history}"
                        );
                    }
                }
            }
        }
    }
}
#[test]
fn indexed_audience_matches_schema_views_for_all_kinds_epochs_and_tenants() {
    let c = fixture();
    check(&c);
    c.execute(
        "UPDATE participants SET membership_epoch=2 WHERE identity_id='alice'",
        [],
    )
    .changed();
    check(&c);
    c.execute("UPDATE history_shares SET active=0", [])
        .changed();
    check(&c);
}
#[test]
fn indexed_audience_rechecks_history_revocation_membership_and_identity_after_statement_reuse() {
    let c = fixture();
    let kind = ContentKind::Session;
    assert!(visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    assert!(!original_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    c.execute("UPDATE history_shares SET active=0", [])
        .changed();
    assert!(!visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    c.execute("UPDATE history_shares SET active=1", [])
        .changed();
    c.execute(
        "UPDATE participants SET membership_epoch=2 WHERE identity_id='bob'",
        [],
    )
    .changed();
    assert!(!visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    c.execute("UPDATE history_share_items SET membership_epoch=2", [])
        .changed();
    assert!(visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    c.execute("UPDATE identities SET revoked=1 WHERE id='bob'", [])
        .changed();
    assert!(!visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    assert_eq!(
        original_to_identity(&c, "bob", "room", kind, "history-only")
            .unwrap_err()
            .code,
        "forbidden"
    );
    c.execute("UPDATE identities SET revoked=0 WHERE id='bob'", [])
        .changed();
    c.execute(
        "UPDATE participants SET active=0 WHERE identity_id='bob'",
        [],
    )
    .changed();
    assert!(!visible_to_identity(&c, "bob", "room", kind, "history-only").unwrap());
    assert_eq!(
        original_to_identity(&c, "bob", "room", kind, "history-only")
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn original_session_authority_requires_current_epoch_and_owner_scope() {
    let c = fixture();
    c.execute_batch(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, media TEXT NOT NULL DEFAULT '[]');
         INSERT INTO sessions(id,conversation_id) VALUES ('original','room'),('old-epoch','room'),('history-only','room'),('wrong-room','other'),('missing-owner','room');
         CREATE TABLE audience_resources(kind TEXT,id TEXT,conversation_id TEXT,owner_id TEXT);
         INSERT INTO history_share_items VALUES('sharing','session','history-only','room','a',1);
         INSERT INTO audience_resources VALUES('session','original','room','bob'),
            ('session','old-epoch','room','bob'),('session','history-only','room','bob');",
    )
    .unwrap();
    let actor = Actor {
        identity_id: "alice".into(),
        credential_id: "key".into(),
        scope: crate::Scope::collaboration(vec!["bob".into()]),
        expires_at: crate::now() + 30,
    };
    let issuer = member(&c, "alice", "room", true).unwrap();
    let check = |actor: &Actor, issuer: &MemberView, id: &str| {
        let expected = require_original(&c, actor, "room", ContentKind::Session, id)
            .map(|()| "bob".to_string())
            .map_err(|e| e.code);
        let actual = session_issuer(&c, actor, "room", id)
            .map(|(resolved, owner)| {
                assert_eq!(resolved, *issuer);
                owner.unwrap()
            })
            .map_err(|e| e.code);
        assert_eq!(actual, expected);
        actual
    };
    assert_eq!(check(&actor, &issuer, "original").unwrap(), "bob");
    assert!(check(&actor, &issuer, "old-epoch").is_err());
    assert!(visible(&c, &actor, "room", ContentKind::Session, "history-only").unwrap());
    assert!(check(&actor, &issuer, "history-only").is_err());
    let mut narrow = actor.clone();
    narrow.scope.recipients.clear();
    assert!(check(&narrow, &issuer, "original").is_err());
    c.execute(
        "UPDATE identities SET tenant_id='other-tenant' WHERE id='bob'",
        [],
    )
    .changed();
    assert!(check(&actor, &issuer, "original").is_err());
    c.execute(
        "UPDATE identities SET tenant_id='tenant' WHERE id='bob'",
        [],
    )
    .changed();
    c.execute(
        "UPDATE participants SET membership_epoch=2 WHERE identity_id='alice'",
        [],
    )
    .changed();
    let next = member(&c, "alice", "room", true).unwrap();
    assert!(check(&actor, &next, "original").is_err());
    assert_eq!(check(&actor, &next, "old-epoch").unwrap(), "bob");
    assert!(session_issuer(&c, &actor, "room", "wrong-room").is_err());
    assert!(session_issuer(&c, &actor, "room", "missing-owner").is_err());
    assert_eq!(
        session_issuer(&c, &actor, "room", "new").unwrap(),
        (next.clone(), None)
    );
    c.execute("UPDATE conversations SET closed=1 WHERE id='room'", [])
        .changed();
    assert!(session_issuer(&c, &actor, "room", "new").is_err());
    assert!(session_issuer(&c, &actor, "room", "old-epoch").is_err());
    c.execute("UPDATE conversations SET closed=0 WHERE id='room'", [])
        .changed();
    c.execute("UPDATE identities SET revoked=1 WHERE id='alice'", [])
        .changed();
    assert!(check(&actor, &next, "old-epoch").is_err());
}
