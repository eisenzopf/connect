#![allow(clippy::unwrap_used)]
use super::*;

fn disk(path: &Path, key: u8) -> Vault {
    let ids = IdCodec::new(&[key; 32]).unwrap();
    Vault::new(&ids, Storage::Disk(path.to_owned())).unwrap()
}

const DESCRIPTION: &str = "v=0\r\na=ice-ufrag:synthetic\r\na=ice-pwd:controlled-fixture-only\r\n";

#[test]
fn protected_sdp_reopen_preserves_exact_bytes_and_refuses_crossed_operation_or_issuer() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("objects");
    let scope = ice::proposal_scope("tenant", "actor", "record", "digest", "parent", 2);
    let vault = disk(&path, 1);
    let reference = vault.stage(&scope, DESCRIPTION).unwrap();
    let ciphertext = fs::read(path.join(&reference)).unwrap();
    assert!(!ciphertext.windows(8).any(|bytes| bytes == b"ice-pwd:"));
    drop(vault);
    let reopened = disk(&path, 1);
    assert_eq!(reopened.read(&scope, &reference).unwrap(), DESCRIPTION);
    assert_eq!(reopened.stage(&scope, DESCRIPTION).unwrap(), reference);
    assert_eq!(fs::read(path.join(&reference)).unwrap(), ciphertext);
    for foreign in [
        ice::proposal_scope("tenant", "other", "record", "digest", "parent", 2),
        ice::proposal_scope("tenant", "actor", "other", "digest", "parent", 2),
        ice::proposal_scope("tenant", "actor", "record", "digest", "parent", 3),
        ice::proposal_scope("tenant", "actor", "record", "digest", "other", 2),
    ] {
        assert!(reopened.read(&foreign, &reference).is_err());
    }
    assert!(disk(&path, 2).read(&scope, &reference).is_err());
}

#[test]
fn protected_sdp_tampering_missing_or_indirect_files_cannot_be_replayed() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("objects");
    let vault = disk(&path, 3);
    let scope = offer_scope("actor", "operation", "cid", "sid", "connection");
    let reference = vault.stage(&scope, DESCRIPTION).unwrap();
    let file = path.join(&reference);
    let mut ciphertext = fs::read(&file).unwrap();
    ciphertext[NONCE] ^= 1;
    fs::write(&file, ciphertext).unwrap();
    assert!(vault.read(&scope, &reference).is_err());
    assert!(vault.stage(&scope, DESCRIPTION).is_err());
    fs::remove_file(&file).unwrap();
    assert!(vault.read(&scope, &reference).is_err());
    assert!(vault.read(&scope, "../outside").is_err());
    #[cfg(unix)]
    {
        let other = vault.stage(&json!(["foreign"]), DESCRIPTION).unwrap();
        std::os::unix::fs::symlink(path.join(other), &file).unwrap();
        assert!(vault.read(&scope, &reference).is_err());
    }
}

#[test]
fn protected_sdp_ephemeral_custody_never_publishes_a_file_or_recovers_another_runtime() {
    let ids = IdCodec::new(&[4; 32]).unwrap();
    let vault = Vault::new(&ids, Storage::Memory(Default::default())).unwrap();
    let scope = json!(["ice-answer", "attempt-1"]);
    let reference = vault.stage(&scope, DESCRIPTION).unwrap();
    assert_eq!(vault.read(&scope, &reference).unwrap(), DESCRIPTION);
    let next = Vault::new(&ids, Storage::Memory(Default::default())).unwrap();
    assert!(next.read(&scope, &reference).is_err());
}

#[test]
fn protected_sdp_unpublished_stage_is_not_backed_up_and_is_removed_at_activation() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("state.sqlite3");
    let store = Store::initialize(&database, connect_protocol::Limits::default()).unwrap();
    let ids = IdCodec::new(&[5; 32]).unwrap();
    let c = store.connection().unwrap();
    let interrupted = Vault::activate(&store, &ids, &c).unwrap();
    let scope = json!(["ice-baseline", "uncommitted"]);
    let reference = interrupted.stage(&scope, DESCRIPTION).unwrap();
    drop(interrupted);
    assert!(Store::protected_sdp_snapshot(&database, Some(&ids), None).is_err());
    let copy = temp.path().join("backup.sqlite3");
    Store::backup_database(&database, &copy).unwrap();
    Store::protected_sdp_snapshot(&database, Some(&ids), Some(&copy)).unwrap();
    Store::protected_sdp_snapshot(&copy, Some(&ids), None).unwrap();
    assert!(!inventory::root(&copy).exists());
    let reopened = Vault::activate(&store, &ids, &c).unwrap();
    assert!(reopened.read(&scope, &reference).is_err());
}

#[test]
fn protected_sdp_overlapping_binds_share_one_activation_and_preserve_live_stages() {
    let temp = tempfile::tempdir().unwrap();
    let store = Store::initialize(
        &temp.path().join("state.sqlite3"),
        connect_protocol::Limits::default(),
    )
    .unwrap();
    let writer = writer(&store);
    let owner = store.require_runtime_owner().unwrap();
    let lock = owner.session_activation.lock().unwrap();
    let start = std::sync::Barrier::new(3);
    let held = std::thread::scope(|scope| {
        let bind = |id| {
            start.wait();
            store.bind_session_writer(&writer).unwrap();
            let objects = owner.session_writer.get().unwrap().sdp.clone();
            let key = json!(["staged", id]);
            let reference = objects.stage(&key, DESCRIPTION).unwrap();
            (objects, key, reference)
        };
        let a = scope.spawn(move || bind(0));
        let b = scope.spawn(move || bind(1));
        start.wait();
        drop(lock);
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert!(Arc::ptr_eq(&held[0].0, &held[1].0));
    store.bind_session_writer(&writer).unwrap();
    for (vault, key, reference) in held {
        assert_eq!(vault.read(&key, &reference).unwrap(), DESCRIPTION);
    }
}

pub(super) fn writer(store: &Store) -> Arc<connect_durable::Durable> {
    Arc::new(
        connect_durable::Durable::open(
            store.path(),
            connect_durable::Config {
                installation_id: [1; 16],
                id_secret: [2; 32],
                transition_journal: Some(
                    store
                        .session_capacity(crate::runtime_transition_journal())
                        .unwrap(),
                ),
                ..Default::default()
            },
        )
        .unwrap(),
    )
}
