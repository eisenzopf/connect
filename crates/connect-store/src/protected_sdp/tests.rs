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
    if let Some(writer) = store.test_writer() {
        return writer;
    }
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

fn description(version: u64, tag: &str, local: bool) -> String {
    let (id, setup) = if local {
        (222, "active")
    } else {
        (111, "actpass")
    };
    format!(
        "v=0\r\no=- {id} {version} IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
         m=audio 9 UDP/TLS/RTP/SAVPF 0\r\nc=IN IP4 0.0.0.0\r\n\
         a=ice-ufrag:{tag}U\r\na=ice-pwd:{tag}ControlledIcePassword123456789\r\n\
         a=fingerprint:sha-256 SAME-IDENTITY-{id}\r\na=setup:{setup}\r\n\
         a=mid:0\r\na=sendrecv\r\na=rtcp-mux\r\na=rtpmap:0 PCMU/8000\r\n"
    )
}

// Only the observed engine outcome is controlled. The Store admits the peer,
// takes the actual attempt and commits all metadata through its normal path.
pub(super) fn committed_ice() -> (tempfile::TempDir, IdCodec, String) {
    use crate::PeerCommand;
    use connect_protocol::native_streams::{Command, Intent};
    let original = description(1, "initial", false);
    let answer = description(2, "answer", true);
    Store::with_webrtc_custody_fixture(&original, |store, credential, mut request| {
        let PeerCommand::NativeConnectionOffer(offer) = &request.command else {
            panic!("expected a WebRTC offer")
        };
        request.command = PeerCommand::NativeStream(Intent {
            operation_id: "ice-custody".into(),
            conversation_id: offer.conversation_id.clone(),
            session_id: offer.session_id.clone(),
            connection_id: offer.connection_id.clone(),
            expected_revision: Some(1),
            by_participant: None,
            command: Command::Update,
            payload: json!({"action":"ice-restart","details":{
                "expected_ice_generation":0,
                "setup":{"kind":"websocket+webrtc","sdp":description(2, "proposal", false)}
            }}),
        });
        let admit = |request: &crate::PeerAuthorityRequest| {
            store
                .admit_peer_authority(
                    request,
                    &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
                )
                .unwrap()
        };
        let proof = admit(&request);
        let accepted = store
            .accept_native_stream_with_peer(credential, &proof)
            .unwrap();
        let mut lease = store
            .begin_native_stream_with_peer(credential, &proof)
            .unwrap()
            .unwrap()
            .0;
        drop(proof);
        store
            .capture_native_ice_baseline(&mut lease, &description(1, "baseline", true), &original)
            .unwrap();
        store
            .capture_native_ice_answer(&mut lease, &answer)
            .unwrap();
        let completed = store
            .complete_native_stream(&lease.ice_committed(1).unwrap())
            .unwrap();
        assert_eq!(completed.record_id, accepted.record_id);
        assert_eq!(
            completed.state,
            connect_protocol::transitions::OperationState::Completed
        );
        assert_eq!(completed.result.as_ref().unwrap()["ice_generation"], 1);
        assert!(!serde_json::to_string(&completed)
            .unwrap()
            .contains("ControlledIcePassword"));
        let current = admit(&request);
        assert_eq!(
            store
                .native_ice_answer_with_peer(credential, &current)
                .unwrap(),
            Some(answer)
        );
        drop(current);

        // The same identity and mutation ID cannot retrieve the answer for a
        // different proposal or change the committed public status.
        let PeerCommand::NativeStream(update) = &mut request.command else {
            panic!("expected the original ICE update")
        };
        update.payload["details"]["setup"]["sdp"] = json!(description(2, "changed", false));
        let changed = admit(&request);
        assert_eq!(
            store
                .native_ice_answer_with_peer(credential, &changed)
                .err()
                .unwrap()
                .code,
            "conflict"
        );
        drop(changed);
        let status = store
            .execute_operation_action(
                credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: completed.operation_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(status, completed);
        assert_eq!(status.result.as_ref().unwrap()["ice_generation"], 1);
        let public = serde_json::to_string(&status).unwrap();
        for marker in [
            "ControlledIcePassword",
            "a=ice-ufrag:",
            "a=fingerprint:sha-256",
        ] {
            assert!(!public.contains(marker));
        }
        completed.record_id
    })
}

fn assert_committed_ice(_c: &Connection, vault: &Vault, record: &str) {
    let receipt = vault.ice.by_record(record).unwrap();
    let saved = receipt.evidence(vault).unwrap();
    assert_eq!(saved.expected, 0);
    assert_eq!(saved.previous, description(1, "initial", false));
    assert_eq!(saved.proposed, description(2, "proposal", false));
    assert_eq!(saved.local, Some(description(1, "baseline", true)));
    assert_eq!(saved.answer, Some(description(2, "answer", true)));
    let head = vault
        .ice
        .head(&receipt.source.binding.parent)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&receipt, &head));
    assert_eq!(
        head.view().unwrap().state,
        connect_protocol::transitions::OperationState::Completed
    );
    let current = head.source.binding.proposed.clone();
    assert_eq!(current, saved.proposed_ref);
}

#[test]
fn protected_offer_inventory_does_not_require_a_live_participant_projection() {
    let original = description(1, "initial", false);
    let (source, ids, intent) = Store::with_webrtc_custody_fixture(&original, |_, _, request| {
        let crate::PeerCommand::NativeConnectionOffer(intent) = request.command else {
            panic!("expected a WebRTC offer")
        };
        intent
    });
    let db = source.path().join("state.sqlite3");
    let copy = source.path().join("backup.sqlite3");
    Store::backup_database(&db, &copy).unwrap();
    Store::protected_sdp_snapshot(&db, Some(&ids), Some(&copy)).unwrap();
    Store::protected_sdp_snapshot(&copy, Some(&ids), None).unwrap();
    let store = Store::open(&copy, connect_protocol::Limits::default()).unwrap();
    let c = Connection::open_with_flags(&copy, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.execute_batch("CREATE TEMP VIEW participants AS SELECT * FROM main.participants WHERE 0")
        .unwrap();
    let vault = Vault::activate(&store, &ids, &c).unwrap();
    let request =
        connect_protocol::connection_control::PrepareRequest::new(intent.clone(), "lookup".into());
    let (issuer,commitment): (String,String) = c.query_row(
        "SELECT json_extract(CAST(body AS TEXT),'$.decision.owner'),json_extract(CAST(body AS TEXT),'$.decision.offer.substrate_setup.sdp')
            FROM durable_journal_facts WHERE subject_kind=?1 AND mutation_id=?2",
        rusqlite::params![connect_durable::session_journal::SUBJECT_CONNECTION_PREPARATION, request.preparation_id],
        |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    let old: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM main.connections WHERE id=?1
        UNION ALL SELECT 1 FROM main.connection_offers WHERE connection_id=?1
        UNION ALL SELECT 1 FROM main.operations WHERE operation_id=?2)",
            rusqlite::params![intent.connection_id, request.preparation_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!old);
    let page = connect_durable::session_journal::preparation_recovery(&c, 0).unwrap();
    let mut entry=page.into_iter().find(|e|matches!(&e.fact.phase,connect_durable::session_journal::Phase::Immediate{mutation_id,..} if mutation_id==&request.preparation_id)).unwrap();
    assert!(!entry.fact.body.windows(8).any(|w| w == b"ice-pwd:"));
    Store::check_connection_preparation(&entry).unwrap();
    entry.fact.deliveries[0].membership_epoch = Some(444);
    assert!(Store::check_connection_preparation(&entry).is_err());
    let scope = offer_scope(
        &issuer,
        &intent.operation_id,
        &intent.conversation_id,
        &intent.session_id,
        &intent.connection_id,
    );
    assert_eq!(
        vault.parents.read(&vault, &scope, &commitment).unwrap().0,
        original
    );
}

#[test]
fn protected_sdp_interrupted_ice_prefix_keeps_one_issue_without_early_cut_or_reissue() {
    use connect_durable::session_journal::SUBJECT_ICE;
    use connect_protocol::transitions::OperationState;

    let (source, ids, record) = committed_ice();
    let db = source.path().join("state.sqlite3");
    let store = Store::open(&db, connect_protocol::Limits::default()).unwrap();
    let open =
        || Connection::open_with_flags(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let sequence: Vec<i64> = open()
        .prepare("SELECT seq FROM main.durable_journal_facts WHERE subject_kind=?1 ORDER BY seq")
        .unwrap()
        .query_map([SUBJECT_ICE], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(sequence.len(), 5);
    let mut issued = None;
    for (i, last) in sequence.iter().enumerate() {
        let c = open();
        // Restore the exact snapshot visible at each durability boundary.
        // Keep the original files to prove a staged future answer or cut
        // cannot be adopted before its corresponding journal fact.
        c.execute_batch(&format!(
            "CREATE TEMP VIEW durable_journal_facts AS SELECT * FROM main.durable_journal_facts WHERE seq <= {last};
             CREATE TEMP VIEW participants AS SELECT * FROM main.participants WHERE 0;"
        )).unwrap();
        let activation = Vault::begin_activation(&store, &ids, &c).unwrap();
        let v = &activation.vault;
        let receipt = v.ice.by_record(&record).unwrap();
        assert!(matches!(&receipt.source.origin, journal::Origin::Direct(_)));
        let b = &receipt.source.binding;
        let held = receipt.evidence(v).unwrap();
        assert_eq!(
            held.local,
            (i >= 2).then(|| description(1, "baseline", true))
        );
        assert_eq!(
            held.answer,
            (i >= 3).then(|| description(2, "answer", true))
        );
        assert_eq!(v.ice.occupied(&b.parent).unwrap(), (1..4).contains(&i));
        assert_eq!(v.ice.head(&b.parent).unwrap().is_some(), i == 4);
        let view = receipt.view().unwrap();
        assert_eq!(
            view.state,
            match i {
                0 => OperationState::Interrupted,
                4 => OperationState::Completed,
                _ => OperationState::Unknown,
            }
        );
        assert_eq!(view.result.is_some(), i == 4);
        let state = receipt.lock().unwrap();
        assert_eq!(state.attempt_seq, (i > 0).then_some(sequence[1]));
        assert_eq!(view.effects.len(), usize::from(i > 0));
        if i > 0 {
            let pair = (
                state.binding.attempt.clone().unwrap(),
                state.binding.effect.clone().unwrap(),
            );
            assert_eq!(view.effects[0].id, pair.1);
            let first_pair = issued.get_or_insert_with(|| pair.clone());
            assert_eq!(&pair, &*first_pair);
        }
    }
}

#[test]
fn protected_sdp_direct_ice_requires_the_exact_preparation_issue_ready_and_audience() {
    use connect_durable::session_journal::{
        SUBJECT_CONNECTION_PREPARATION, SUBJECT_ICE, SUBJECT_NATIVE_COMMAND,
    };
    let (source, ids, record) = committed_ice();
    let db = source.path().join("state.sqlite3");
    let store = Store::open(&db, connect_protocol::Limits::default()).unwrap();
    let open =
        || Connection::open_with_flags(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let full = Vault::begin_activation(&store, &ids, &open()).unwrap();
    let receipt = full.vault.ice.by_record(&record).unwrap();
    let first = receipt.original;
    let origins: Vec<i64> = open().prepare(
        "SELECT seq FROM main.durable_journal_facts WHERE subject_kind IN (?1,?2) AND seq<?3 ORDER BY seq"
    ).unwrap().query_map([SUBJECT_CONNECTION_PREPARATION, SUBJECT_NATIVE_COMMAND, first], |r| r.get(0))
        .unwrap().collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(origins.len(), 4);
    let ready = origins[3];
    let orphan = inventory::root(&db).join(
        full.vault
            .stage(&json!(["uncommitted", "during-recovery"]), DESCRIPTION)
            .unwrap(),
    );
    drop(full);
    // Remove one fact from each causal link. An otherwise valid committed
    // result must not license a missing parent, attempt or observation.
    let mut omitted = origins;
    let c = open();
    let mut statement = c.prepare(
        "SELECT seq FROM main.durable_journal_facts WHERE subject_kind=?1 AND revision BETWEEN 2 AND 4 ORDER BY seq"
    ).unwrap();
    omitted.extend(
        statement
            .query_map([SUBJECT_ICE], |r| r.get::<_, i64>(0))
            .unwrap()
            .map(|n| n.unwrap()),
    );
    assert_eq!(omitted.len(), 7);
    for seq in omitted {
        let c = open();
        c.execute_batch(&format!(
            "CREATE TEMP VIEW durable_journal_facts AS SELECT * FROM main.durable_journal_facts WHERE seq <> {seq}"
        )).unwrap();
        assert!(Vault::activate(&store, &ids, &c).is_err());
        assert!(orphan.exists());
    }
    c.execute_batch(&format!(
        "CREATE TEMP VIEW durable_journal_deliveries AS SELECT * FROM main.durable_journal_deliveries WHERE seq <> {ready}"
    )).unwrap();
    assert!(Vault::activate(&store, &ids, &c).is_err());
    assert!(orphan.exists());
    let reopened = Vault::activate(&store, &ids, &open()).unwrap();
    assert!(!orphan.exists());
    assert_committed_ice(&open(), &reopened, &record);
}

#[test]
fn protected_sdp_committed_ice_backup_restores_exact_proposal_and_answer_and_cleans_orphans() {
    let (source, ids, record) = committed_ice();
    let database = source.path().join("state.sqlite3");
    let extra = json!(["ice-answer", "abandoned"]);
    let staged = Vault::new(&ids, Storage::Disk(inventory::root(&database)))
        .unwrap()
        .stage(&extra, DESCRIPTION)
        .unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    let backup = backup_dir.path().join("backup.sqlite3");
    Store::backup_database(&database, &backup).unwrap();
    Store::protected_sdp_snapshot(&database, Some(&ids), Some(&backup)).unwrap();
    assert!(!inventory::root(&backup).join(&staged).exists());
    assert!(inventory::root(&database).join(&staged).exists());
    drop(source);
    Store::protected_sdp_snapshot(&backup, Some(&ids), None).unwrap();
    let bytes = fs::read(&backup).unwrap();
    for marker in [
        "ControlledIcePassword",
        "a=ice-ufrag:",
        "a=fingerprint:sha-256",
    ] {
        assert!(!bytes
            .windows(marker.len())
            .any(|part| part == marker.as_bytes()));
    }
    let restored_dir = tempfile::tempdir().unwrap();
    let restored = restored_dir.path().join("restored.sqlite3");
    Store::backup_database(&backup, &restored).unwrap();
    Store::protected_sdp_snapshot(&backup, Some(&ids), Some(&restored)).unwrap();
    drop(backup_dir);
    Store::protected_sdp_snapshot(&restored, Some(&ids), None).unwrap();
    let path = inventory::root(&restored);
    let vault = Vault::new(&ids, Storage::Disk(path.clone())).unwrap();
    assert_eq!(vault.stage(&extra, DESCRIPTION).unwrap(), staged);
    drop(vault);
    assert!(Store::protected_sdp_snapshot(&restored, Some(&ids), None).is_err());
    let store = Store::open(&restored, connect_protocol::Limits::default()).unwrap();
    let c = store.connection().unwrap();
    let reopened = Vault::activate(&store, &ids, &c).unwrap();
    assert!(!path.join(staged).exists());
    assert_committed_ice(&c, &reopened, &record);
    Store::protected_sdp_snapshot(&restored, Some(&ids), None).unwrap();
}

#[test]
fn protected_sdp_committed_ice_rejects_crossed_and_missing_objects_before_cleanup() {
    let (source, ids, record) = committed_ice();
    let db = source.path().join("state.sqlite3");
    let root = inventory::root(&db);
    Store::protected_sdp_snapshot(&db, Some(&ids), None).unwrap();
    let wrong = IdCodec::new(&[77; 32]).unwrap();
    assert!(Store::protected_sdp_snapshot(&db, Some(&wrong), None).is_err());
    assert!(Store::protected_sdp_snapshot(&db, None, None).is_err());
    let store = Store::open(&db, connect_protocol::Limits::default()).unwrap();
    let c = store.connection().unwrap();
    let vault = Vault::activate(&store, &ids, &c).unwrap();
    let receipt = vault.ice.by_record(&record).unwrap();
    let proposal = receipt.source.binding.proposed.clone();
    let answer = receipt.lock().unwrap().binding.answer.clone().unwrap();
    let proposal = root.join(proposal);
    let answer = root.join(answer);
    let bytes = fs::read(&answer).unwrap();
    fs::write(&answer, fs::read(&proposal).unwrap()).unwrap();
    assert!(Store::protected_sdp_snapshot(&db, Some(&ids), None).is_err());
    let vault = Vault::new(&ids, Storage::Disk(root.clone())).unwrap();
    let orphan = root.join(vault.stage(&json!(["uncommitted"]), DESCRIPTION).unwrap());
    assert!(Vault::activate(&store, &ids, &c).is_err());
    assert!(orphan.exists());
    fs::write(&answer, bytes).unwrap();
    let held = source.path().join("held");
    fs::rename(&proposal, &held).unwrap();
    assert!(Vault::activate(&store, &ids, &c).is_err());
    assert!(orphan.exists());
    assert!(answer.exists());
    fs::rename(held, proposal).unwrap();
    let reopened = Vault::activate(&store, &ids, &c).unwrap();
    assert!(!orphan.exists());
    assert_committed_ice(&c, &reopened, &record);
    Store::protected_sdp_snapshot(&db, Some(&ids), None).unwrap();
}

#[test]
fn provider_journal_ciphertext_is_private_and_bound_to_one_installation() {
    let tmp = tempfile::tempdir().unwrap();
    let v = disk(tmp.path(), 7);
    let raw = b"https://fixture.invalid/private-control-reference";
    let body = v.seal_provider(raw.to_vec()).unwrap();
    assert!(!body.windows(raw.len()).any(|w| w == raw));
    assert_eq!(v.open_provider(&mut body.clone()).unwrap(), raw);
    assert!(disk(tmp.path(), 8)
        .open_provider(&mut body.clone())
        .is_err());
    let mut altered = body.clone();
    altered[1] ^= 1;
    assert!(v.open_provider(&mut altered).is_err());
    assert!(v.open_provider(&mut body[..NONCE].to_vec()).is_err());
}
