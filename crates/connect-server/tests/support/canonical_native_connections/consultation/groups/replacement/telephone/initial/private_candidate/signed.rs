//! Independent evidence for the signed consultation and its physical SIP leg.
//! Read committed appends, without deriving facts from the compatibility views.
use super::*;

fn journal(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

fn json_text(value: &Value) -> Value {
    serde_json::from_str(value.as_str().unwrap()).unwrap()
}

// The signed admission owns the return binding, including its first version.
// Preparation starts at version 1 for consult and version 2 for return.
fn attempts(f: &Fixture, operation: &str, record: &str, restore: bool) -> Vec<Value> {
    let db = journal(f);
    let mut statement = db
        .prepare(
            "SELECT x.body FROM durable_journal_facts x
             WHERE x.subject_kind=39 AND json_extract(CAST(x.body AS TEXT),'$.data.origin.id')=?1
               AND json_type(CAST(x.body AS TEXT),'$.data.change') IS NOT NULL ORDER BY x.seq",
        )
        .unwrap();
    let command = if restore {
        "session.consult.return"
    } else {
        "session.consult"
    };
    let rows = statement
        .query_map([record], |r| r.get::<_, Vec<u8>>(0))
        .unwrap();
    rows.enumerate()
        .map(|(i, row)| {
            let mut envelope: Value = serde_json::from_slice(&row.unwrap()).unwrap();
            assert_eq!(envelope["seal"].as_array().unwrap().len(), 32);
            let data = &mut envelope["data"];
            assert_eq!(data["version"], i + 1 + usize::from(restore));
            assert_eq!(data["origin"]["restore"], restore);
            assert_eq!(data["origin"]["session"], "native-session");
            let p = &data["progress"];
            if data["change"] == "decoded" {
                // The consultation was complete at its switch. Its first sound
                // changes neither its state nor its revision, so that fact has
                // no progress and is bound to the original by its origin.
                assert!(!restore && p.is_null(), "{data}");
                assert_eq!(data["origin"]["id"], record);
                return data["change"].take();
            }
            assert_eq!(p["record"], record);
            assert_eq!(p["operation"], operation);
            assert_eq!(p["command"], command);
            assert_eq!(p["session"], data["origin"]["session"]);
            assert_eq!(p["original_digest"], data["origin"]["hash"]);
            data["change"].take()
        })
        .collect()
}

pub(super) fn applied(f: &Fixture, operation: &str, record: &str, decoded: bool) -> Option<Value> {
    let steps = attempts(f, operation, record, false);
    if steps.len() < 3 {
        return None;
    }
    assert!(steps[0]["prepare"]["plan"]["attempt"].is_string());
    assert_eq!(steps[1], "begin");
    assert!(json_text(&steps[2]["applied"]).is_object());
    if decoded || steps.len() > 3 {
        assert_eq!(steps.len(), 4);
        assert_eq!(steps[3], "decoded");
    }
    Some(json_text(&steps[0]["prepare"]["plan"]["selection"]))
}

pub(super) fn restored(
    f: &Fixture,
    operation: &str,
    record: &str,
    parent: &str,
    selection: &Value,
) {
    let db = journal(f);
    let mut statement = db
        .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=40 AND mutation_id=?1")
        .unwrap();
    let mut rows = statement.query([operation]).unwrap();
    let body: Vec<u8> = rows.next().unwrap().unwrap().get(0).unwrap();
    assert!(
        rows.next().unwrap().is_none(),
        "replay admitted a second return"
    );
    let envelope: Value = serde_json::from_slice(&body).unwrap();
    let admission = &envelope["data"];
    assert_eq!(admission["progress"]["record"], record);
    assert_eq!(admission["progress"]["command"], "session.consult.return");
    let target = &admission["change"]["admit"]["returning"]["target"];
    assert_eq!(target["source"], parent);
    assert_eq!(&json_text(&target["context"]), selection);
    let steps = attempts(f, operation, record, true);
    assert_eq!(steps.len(), 3);
    assert!(steps[0]["restore"]["attempt"].is_string());
    assert_eq!(steps[1], "begin");
    assert!(json_text(&steps[2]["applied"]).is_object());
}

// The child's progress has its own record. Its physical facts belong to the
// parent. A public sibling on the same Endpoint has a different original.
pub(super) fn private_call(f: &Fixture, observed: &Value, retired: bool) -> i64 {
    let db = journal(f);
    let parent = observed["record"].as_str().unwrap();
    let mut statement = db
        .prepare(
            "SELECT body FROM durable_journal_facts WHERE subject_kind=39 AND
         json_extract(CAST(body AS TEXT),'$.sip.origin.id')=?1 ORDER BY seq",
        )
        .unwrap();
    let rows = statement
        .query_map([parent], |r| r.get::<_, Vec<u8>>(0))
        .unwrap();
    let mut ready = 0;
    let mut closures = 0;
    let mut expires = None;
    for (i, row) in rows.enumerate() {
        let envelope: Value = serde_json::from_slice(&row.unwrap()).unwrap();
        let sip = &envelope["sip"];
        assert_eq!(sip["revision"], i + 1);
        assert_eq!(sip["progress"]["record"], observed["child"]);
        assert_eq!(sip["progress"]["command"], "connection.offer");
        if i == 0 {
            let admission = &sip["action"]["prepare"];
            assert_eq!(admission["record"], observed["child"]);
            expires = Some(admission["expires"].as_i64().unwrap());
        }
        if let Some(detail) = sip["action"].get("ready") {
            assert_eq!(json_text(detail), observed["details"]);
            ready += 1;
        } else if let Some(detail) = sip["action"].get("retire") {
            assert_eq!(ready, 1);
            let ended = json_text(detail);
            assert_eq!(ended["kind"], "owned-runtime-absent");
            assert_eq!(ended["generation"], 1);
            assert_eq!(ended["runtime_connection_id"], observed["core"]);
            assert_eq!(ended["call_id"], observed["call"]);
            closures += 1;
        } else {
            continue;
        }
        let notice = &sip["notice"];
        assert_eq!(notice["private"], true);
        assert_eq!(notice["audience"].as_array().unwrap().len(), 2);
        let leg = &notice["connection"];
        assert_eq!(leg["connection_id"], observed["connection"]);
        assert_eq!(
            leg["state"],
            if closures == 0 { "ready" } else { "retired" }
        );
        assert_eq!(leg["generation"], if closures == 0 { 1 } else { 2 });
    }
    assert_eq!((ready, closures), (1, usize::from(retired)));
    expires.unwrap()
}
