//! A physical SIP cut is already irrevocable when the retained member leaves.
//! The authority fence is immediate. The two Session deltas must replay in order.
use super::*;
use futures_util::FutureExt;

const REMOVE: &str = "remove-retained-during-sip-cut";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_sip_cut_precedes_crossing_roster_withdrawal_on_reactivation() {
    ringing_case(Stop::RevokedRosterPcma).await;
}

pub(super) async fn withdraw(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    retained: &str,
    cut: &Cut,
    db: &rusqlite::Connection,
) {
    let cid = &command.conversation_id;
    let directory = f.server.store.runtime_session_directory(cid).unwrap();
    assert!(directory.resolve(retained).unwrap().member.active);
    let removal = controller.participant_change(
        cid,
        REMOVE,
        Some(directory.revision),
        payload(
            "conversation.participant.remove",
            json!({"participant_id":retained,"reason":"retained membership withdrawn"}),
        ),
    );
    // The removal may wait for the Session receipt. Its authority change must
    // still wake the old generation before we release the physical reply.
    let release = async {
        tokio::time::timeout(Duration::from_secs(2), directory.invalidated())
            .await
            .expect("retained authority was not fenced while the SIP cut was held");
        assert!(!directory.current());
        assert_eq!(cut.sip_readers("codec-source"), Some((false, false)));
        assert!(cut.left().now_or_never().is_none());
        assert_eq!(movement(db, &command.operation_id).len(), 3);
        cut.release();
    };
    let (removed, ()) = tokio::join!(removal, release);
    assert!(matches!(
        removed.unwrap(),
        connect_client::membership::MembershipOutcome::Participant { participant, .. }
            if !participant.active && participant.participant_id == retained
    ));
}

pub(in super::super) struct Proof {
    epoch: String,
    record: String,
    settled: Vec<Value>,
    retained: String,
}

impl Proof {
    pub(super) fn capture(
        f: &Fixture,
        command: &TransitionCommand,
        db: &rusqlite::Connection,
        retained: &str,
        record: &str,
        settled: Vec<Value>,
    ) -> Self {
        assert_eq!(
            settled[4]["Finish"]["withdrawn_cut"],
            settled[2]["Issue"]["effect"]
        );
        let proof = Self {
            epoch: f.server.store.runtime_epoch().to_owned(),
            record: record.to_owned(),
            settled,
            retained: retained.to_owned(),
        };
        proof.check_order(db, command);
        proof
    }

    fn check_order(&self, db: &rusqlite::Connection, command: &TransitionCommand) {
        // Select the exact movement and its Session, not adjacent global rows.
        let mut query = db
            .prepare(
                "SELECT m.seq, finished.seq, w.seq, w.body
                 FROM durable_journal_facts a
                 JOIN durable_journal_facts m ON m.tenant_k=a.tenant_k
                   AND m.conversation_k=a.conversation_k AND m.subject_kind=26 AND m.mutation_id=?2
                 JOIN durable_journal_facts finished ON finished.tenant_k=a.tenant_k
                   AND finished.subject_kind=a.subject_kind AND finished.subject_k=a.subject_k
                   AND finished.kind=6
                   AND json_type(CAST(finished.body AS TEXT),'$.change.Finish')='object'
                 JOIN durable_journal_facts w ON w.tenant_k=a.tenant_k
                   AND w.conversation_k=a.conversation_k AND w.session_k=a.session_k
                   AND w.subject_kind=7 AND w.mutation_id GLOB 'withdraw-*'
                 WHERE a.subject_kind=12 AND a.mutation_id=?1",
            )
            .unwrap();
        let mut rows = query
            .query([command.operation_id.as_str(), REMOVE])
            .unwrap();
        let row = rows
            .next()
            .unwrap()
            .expect("missing ordered Session withdrawal");
        let (remove, finish, withdrawal): (i64, i64, i64) = (
            row.get(0).unwrap(),
            row.get(1).unwrap(),
            row.get(2).unwrap(),
        );
        assert!(remove < finish && finish < withdrawal);
        let body: Value = serde_json::from_slice(&row.get::<_, Vec<u8>>(3).unwrap()).unwrap();
        assert_eq!(body["session"], command.session_id);
        assert_eq!(body["participant"], self.retained);
        assert_eq!(body["base_revision"], command.expected_revision + 1);
        assert_eq!(body["revision"], command.expected_revision + 2);
        assert!(rows.next().unwrap().is_none(), "duplicate withdrawal");
    }

    pub(in super::super) async fn reopen(
        self,
        config: CanonicalServerConfig,
        command: &TransitionCommand,
        key: &connect_store::IssuedCredential,
        phone: &PeerSip,
    ) {
        let db = rusqlite::Connection::open_with_flags(
            &config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let host = RunningCanonicalServer::start(config).await.unwrap();
        assert_ne!(host.store.runtime_epoch(), self.epoch);
        let directory = host
            .store
            .runtime_session_directory(&command.conversation_id)
            .unwrap();
        assert!(directory.current());
        assert!(directory.resolve(&self.retained).is_err());
        let view = unless_busy(|| {
            host.store
                .session_view(&key.id, &command.conversation_id, &command.session_id)
        })
        .unwrap();
        // With both devices gone, reconnect grace can additionally end the
        // Session. A recovered end consumes exactly one more revision.
        assert_eq!(
            view.topology_revision,
            command.expected_revision + 2 + u64::from(view.state == "ended")
        );
        let original = host
            .service
            .replace_operation_for_test(
                &key.id,
                OperationAction::Get {
                    operation_id: command.operation_id.clone(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.record_id, self.record);
        assert_eq!(original.state, OperationState::Unknown);
        assert!(original.result.is_none());
        self.check_order(&db, command);
        assert_eq!(movement(&db, &command.operation_id), self.settled);
        assert_eq!(
            host.service
                .canonical_runtime_snapshot()
                .unwrap()
                .connections,
            0
        );
        assert_eq!(phone.unique(), 1);
        host.shutdown().await.unwrap();
    }
}
