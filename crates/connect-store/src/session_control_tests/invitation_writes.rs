use super::{invitation_sources, Fixture};

thread_local! {
    static WRITES: std::cell::Cell<[u32; 6]> = const { std::cell::Cell::new([0; 6]) };
}

// Top-level writes only. SQLite prefixes trigger programs with "--".
fn trace(sql: &str) {
    let sql = sql.trim_start();
    let Some(index) = [
        "INSERT INTO session_invitation_sources",
        "INSERT INTO session_invitation_targets",
        "INSERT INTO session_invitation_slots",
        "INSERT INTO session_participants",
        "INSERT OR IGNORE INTO resource_audiences",
        "DELETE FROM session_presence_capabilities",
    ]
    .iter()
    .position(|prefix| sql.starts_with(prefix)) else {
        return;
    };
    let mut counts = WRITES.get();
    counts[index] += 1;
    WRITES.set(counts);
}

#[test]
fn three_invitees_share_one_target_batch_and_one_presence_batch_without_slot_writes() {
    let f = Fixture::new();
    WRITES.set([0; 6]);
    f.store.connection().unwrap().trace(Some(trace));
    let first = f.apply(0, f.invite());
    let counts = WRITES.replace([0; 6]);
    assert_eq!(f.apply(0, f.invite()), first);
    f.store.connection().unwrap().trace(None);
    assert_eq!(invitation_sources(&f, "invite").len(), 3);
    assert_eq!(WRITES.get(), [0; 6], "replay wrote invitation state");
    eprintln!("original invitation writes [source, targets, slots, presence, audience, capability cleanup] = {counts:?}");
    assert_eq!(counts, [1, 1, 0, 2, 2, 2]);
}

#[test]
fn cancellation_looks_up_only_pending_targets_among_closed_epochs() {
    use rusqlite::StatementStatus;
    let f = Fixture::new();
    f.apply(0, f.invite());
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    let writer = f.store.try_acquire_authority(&[scope]).unwrap();
    let c = f.store.connection_with_authority(&writer).unwrap();
    let measure = || {
        let mut q = c
            .prepare(
                "SELECT source_id,participant_id,membership_epoch
             FROM pending_session_invitations WHERE session_id=?1",
            )
            .unwrap();
        let mut targets = q
            .query_map(["main-session"], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        targets.sort_unstable();
        assert_eq!(q.get_status(StatementStatus::FullscanStep), 0);
        (targets, q.get_status(StatementStatus::VmStep))
    };
    let (before, small) = measure();
    assert_eq!(before.len(), 3);
    // Synthetic closed epochs in the actual Store schema, isolated to this test.
    let inserted = c.execute(
        "WITH RECURSIVE n(epoch) AS (SELECT 2 UNION ALL SELECT epoch+1 FROM n WHERE epoch<10001)
         INSERT INTO session_participants(session_id,conversation_id,tenant_id,participant_id,membership_epoch,role,state)
         SELECT 'main-session',p.conversation_id,p.tenant_id,p.participant_id,n.epoch,'participant','left'
         FROM participants p CROSS JOIN n WHERE p.participant_id=?1", [&f.pids[1]]).unwrap();
    assert_eq!(inserted, 10000);
    let (after, large) = measure();
    assert_eq!(before, after);
    eprintln!("pending targets with 0 and 10000 closed epochs: {small} and {large} VM steps");
    assert!(large <= small + 16 && large < 300);
}
