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
