//! A Session end and a Conversation closure are journaled facts with their own
//! frozen audience (see `runtime_journal::ends` and `membership::journal`).
//! Nothing may record either one a second time in the ordinary journal.
use super::*;

#[test]
fn a_lifecycle_fact_cannot_be_appended_to_the_ordinary_journal() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let c = f.store.connection_with_authority(&proof).unwrap();
    let session = serde_json::json!({"id":"ended-session","state":"ended","revision":1});
    let count = |table: &str| -> u64 {
        c.query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    let tables = ["journal", "conversation_closure_facts"];
    let before = tables.map(count);
    for kind in ["session_ended", "session_control", "conversation_closed"] {
        let rows: Vec<_> = f.ids[..3]
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let mut row = JournalRow::new(format!("{kind}-{i}"), id, &f.cid, kind);
                match kind {
                    "session_ended" => row.session_json = Some(session.to_string()),
                    "session_control" => {
                        row.data_json = Some(serde_json::json!({"session":session}).to_string())
                    }
                    _ => {}
                }
                row
            })
            .collect();
        assert!(append_all(&c, &rows).is_err(), "{kind}");
        assert_eq!(tables.map(count), before, "{kind} left nothing behind");
        // A row that already carries every derived value takes the direct path.
        let mut complete = JournalRow::new(format!("{kind}-complete"), &f.ids[0], &f.cid, kind);
        let member = crate::audience::member(&c, &f.ids[0], &f.cid, true).unwrap();
        complete.recipient_participant_id = Some(&member.participant_id);
        complete.recipient_epoch = Some(member.membership_epoch);
        complete.resource_revision = Some(1);
        complete.source_json = Some(r#"{"kind":"probe","correlation_id":"probe"}"#.into());
        complete.data_json = Some(r#"{"operation_id":"probe"}"#.into());
        assert!(bound::complete(&complete));
        assert!(append_new(&c, &[complete]).is_err(), "{kind}, complete");
        assert_eq!(tables.map(count), before, "{kind}, complete");
    }
    // Counter: the same audience still receives an ordinary fact.
    let rows: Vec<_> = f.ids[..3]
        .iter()
        .enumerate()
        .map(|(i, id)| JournalRow::new(format!("changed-{i}"), id, &f.cid, "conversation_changed"))
        .collect();
    append_all(&c, &rows).unwrap();
    assert_eq!(count("journal"), before[0] + 3);
}
