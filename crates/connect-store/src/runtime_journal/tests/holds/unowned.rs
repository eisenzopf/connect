//! Deliberately invalidating the process-wide unowned epoch would disrupt
//! other installations' SQL budgets, so run this case in isolation.
use super::*;

#[test]
fn every_unowned_commit_preempts_ordinary_permits_before_the_guard_is_dropped() {
    const CHILD: &str = "CONNECT_TEST_ISOLATED_UNOWNED_COMMITS";
    if std::env::var_os(CHILD).is_none() {
        let test = concat!(
            module_path!(),
            "::every_unowned_commit_preempts_ordinary_permits_before_the_guard_is_dropped"
        )
        .split_once("::")
        .unwrap()
        .1;
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && output.contains("1 passed"),
            "{output}\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (_dir, mut store, id, _, cid) = fixture();
    store.limits.journal_events = count(&store) + 3;
    let (store, db) = metered(store);
    let admin = Store::open_administration(store.path(), Limits::default()).unwrap();
    // An ownerless handle cannot see journaled rooms or identities. It may
    // still append for rows that only an installation's own tables hold.
    let room = "conv_unowned";
    let person = "id-unowned";
    {
        let held = admin
            .try_acquire_authority(&[
                crate::AuthorityScope::conversation(room, crate::AuthorityMode::Write).unwrap(),
                crate::AuthorityScope::identity(person, crate::AuthorityMode::Write).unwrap(),
            ])
            .unwrap();
        let c = admin.connection_with_authority(&held).unwrap();
        c.execute("INSERT INTO main.conversations(id) VALUES(?1)", [room])
            .unwrap();
        c.execute(
            "INSERT INTO main.identities(id,alias,capabilities) VALUES(?1,?1,'[]')",
            [person],
        )
        .unwrap();
    }
    let mut c = admin.connection().unwrap();
    assert!(crate::authority_facts::active_owner(&c).is_none());
    let mut admin_append = |name| {
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        assert_eq!(
            append_runtime_journal_in(&tx, &[entry(name, person, room)]).unwrap(),
            1
        );
        tx.commit().unwrap();
    };
    let epoch = crate::authority_facts::unowned_writes();
    admin_append("rt-admin-1");
    assert_eq!(crate::authority_facts::unowned_writes(), epoch + 1);
    // The worker consumes one of two available rows and keeps one permit.
    let first = entry("rt-ordered-1", &id, &cid);
    runtime
        .block_on(db.write(move |tx| tx.append_transition_journal(&[first])))
        .unwrap();
    admin_append("rt-admin-2");
    assert_eq!(crate::authority_facts::unowned_writes(), epoch + 2);
    let extra = entry("rt-ordered-2", &id, &cid);
    let result = runtime.block_on(db.write(move |tx| tx.append_transition_journal(&[extra])));
    assert!(matches!(result, Err(d::Error::Busy)));
    assert_eq!(count(&store), store.limits.journal_events);
    drop(c);
    assert_eq!(crate::authority_facts::unowned_writes(), epoch + 3);
}
