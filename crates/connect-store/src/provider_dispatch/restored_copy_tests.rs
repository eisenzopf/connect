//! A queued message belongs to the copy of the installation that queued it.
//! The original may have sent it after the backup, so no other copy sends it.
#![allow(clippy::unwrap_used)]
use super::{tests::Fixture, *};
use connect_protocol::{Limits, Operation};
use std::{fs, os::unix::fs::MetadataExt, path::Path};

fn state(store: &Store, id: &str) -> String {
    installed::job(&store.connection().unwrap(), id)
        .unwrap()
        .unwrap()
        .state
}
fn open(path: &Path) -> Store {
    Store::open_owned_for_test(path, Limits::default()).unwrap()
}
/// Stop the original. Its read-only handles can leave the write-ahead log, so
/// fold that into the file before anyone replaces the file.
fn close(store: Arc<Store>) {
    let path = store.path().to_owned();
    drop(Arc::into_inner(store).unwrap());
    let last = Connection::open(&path).unwrap();
    let busy: i64 = last
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    drop(last);
    let mut log = path.into_os_string();
    log.push("-wal");
    assert_eq!(fs::metadata(log).map_or(0, |m| m.len()), 0);
}
fn send(store: &Store, f: (&str, &str), id: &str) {
    let (key, cid) = f;
    store
        .execute(
            key,
            &Operation::Send {
                request_id: id.into(),
                conversation_id: cid.into(),
                message: connect_protocol::messages::MessageDraft::text_all(id),
            },
        )
        .unwrap();
}
#[derive(Clone, Copy, Debug)]
enum Put {
    OverTheOriginal,
    AfterDeletingIt,
    InAnotherFile,
}

#[test]
fn a_backup_put_back_never_sends_what_the_original_had_queued() {
    for put in [
        Put::OverTheOriginal,
        Put::AfterDeletingIt,
        Put::InAnotherFile,
    ] {
        let f = Fixture::new();
        f.send("queued-at-backup");
        let backup = f.dir.path().join("backup.sqlite3");
        f.store.backup(&backup).unwrap();
        // The original sends it once after the backup.
        let sent = f.store.claim_provider_job().unwrap().unwrap();
        let role = f.store.acquire_provider_worker().unwrap();
        let permit = f.admit(&role, &sent).unwrap();
        permit.admit_effect().unwrap();
        drop((permit, role));
        let Fixture {
            dir,
            store,
            key,
            cid,
            ..
        } = f;
        let original = store.path().to_owned();
        close(store);
        let number = fs::metadata(&original).unwrap().ino();
        let target = match put {
            Put::OverTheOriginal => {
                fs::copy(&backup, &original).unwrap();
                assert_eq!(fs::metadata(&original).unwrap().ino(), number);
                original
            }
            Put::AfterDeletingIt => {
                // Linux often gives the new file the number of the old one.
                fs::remove_file(&original).unwrap();
                fs::copy(&backup, &original).unwrap();
                eprintln!(
                    "number reused: {}",
                    fs::metadata(&original).unwrap().ino() == number
                );
                original
            }
            Put::InAnotherFile => {
                let other = dir.path().join("other.sqlite3");
                fs::copy(&backup, &other).unwrap();
                assert_ne!(fs::metadata(&other).unwrap().ino(), number);
                other
            }
        };
        let copy = open(&target);
        copy.recover_provider_jobs().unwrap();
        assert!(copy.claim_provider_job().unwrap().is_none(), "{put:?}");
        assert_eq!(state(&copy, &sent.id), "uncertain", "{put:?}");
        // The copy is a working installation for what it queues itself.
        send(&copy, (&key, &cid), "queued-in-the-copy");
        let own = copy.claim_provider_job().unwrap().unwrap();
        assert_eq!(own.body, "queued-in-the-copy");
        assert_ne!(own.id, sent.id);
    }
}

#[test]
fn a_claim_in_a_backup_put_back_is_uncertain_not_known_unsent() {
    let f = Fixture::new();
    let job = f.claim();
    let backup = f.dir.path().join("backup.sqlite3");
    f.store.backup(&backup).unwrap();
    let role = f.store.acquire_provider_worker().unwrap();
    f.admit(&role, &job).unwrap().admit_effect().unwrap();
    drop(role);
    let Fixture {
        dir: _dir, store, ..
    } = f;
    let original = store.path().to_owned();
    close(store);
    fs::copy(&backup, &original).unwrap();
    let copy = open(&original);
    copy.recover_provider_jobs().unwrap();
    assert_eq!(state(&copy, &job.id), "uncertain");
    assert!(copy.claim_provider_job().unwrap().is_none());
}

#[test]
fn a_restart_a_rename_or_a_new_device_number_still_sends_what_was_queued() {
    for (renamed, new_device) in [(false, false), (true, false), (false, true)] {
        let f = Fixture::new();
        f.send("queued-before-the-stop");
        let Fixture { dir, store, .. } = f;
        let mut path = store.path().to_owned();
        close(store);
        if renamed {
            let parent = path.parent().unwrap().to_owned();
            let moved = parent.with_extension("moved");
            fs::rename(&parent, &moved).unwrap();
            path = moved.join(path.file_name().unwrap());
        }
        if new_device {
            let moved = fs::canonicalize(&path).unwrap();
            crate::authority_fences::MOVED_DEVICES
                .lock()
                .unwrap()
                .push(moved);
        }
        let restarted = open(&path);
        restarted.recover_provider_jobs().unwrap();
        let job = restarted.claim_provider_job().unwrap().unwrap();
        assert_eq!(job.body, "queued-before-the-stop");
        drop(restarted);
        if renamed {
            fs::remove_dir_all(path.parent().unwrap()).unwrap();
        }
        drop(dir);
    }
}

#[test]
fn a_backup_appears_only_complete_and_under_its_own_name() {
    let copy_id = |path: &Path| -> String {
        Connection::open(path)
            .unwrap()
            .query_row("SELECT copy_id FROM installation", [], |r| r.get(0))
            .unwrap()
    };
    let f = Fixture::new();
    let at = |name: &str| f.dir.path().join(name);
    let snapshot = f.store.backup(&at("backup")).unwrap();
    // What `connect restore` does with the database of a backup.
    let restored = Store::backup_database(&at("backup"), &at("restored")).unwrap();
    assert_eq!(snapshot, restored);
    assert_eq!(snapshot, Store::inspect_snapshot(f.store.path()).unwrap());
    let names = [f.store.path(), &at("backup"), &at("restored")].map(copy_id);
    assert!(names.iter().all(|name| name.len() == 32));
    assert!(names[0] != names[1] && names[1] != names[2] && names[0] != names[2]);

    // An existing destination stays as it is.
    let before = fs::read(at("backup")).unwrap();
    let refused = f.store.backup(&at("backup")).unwrap_err();
    assert_eq!(refused.code, "conflict");
    assert_eq!(fs::read(at("backup")).unwrap(), before);

    // A copy that cannot be named never takes the destination.
    Connection::open(at("nameless"))
        .unwrap()
        .execute_batch("CREATE TABLE other(id); PRAGMA user_version=164;")
        .unwrap();
    assert!(Store::backup_database(&at("nameless"), &at("never")).is_err());
    assert!(!at("never").exists());
    assert!(fs::read_dir(f.dir.path()).unwrap().all(|entry| {
        let name = entry.unwrap().file_name();
        !name.to_string_lossy().contains("incomplete")
    }));
}
