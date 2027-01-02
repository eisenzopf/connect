//! TX-016 and TX-017: files and their pieces.
use super::*;
use connect_client::{application::ApplicationOperation, ClientError};
use connect_protocol::{messages::MessageAudience, Operation, Outcome};
use sha2::{Digest, Sha256};

struct File<'a> {
    app: &'a mut ApplicationClient,
    cid: String,
}
impl File<'_> {
    async fn run(
        &mut self,
        operation: Operation,
    ) -> Result<connect_protocol::Artifact, ClientError> {
        match self
            .app
            .execute(ApplicationOperation::try_from(operation).unwrap())
            .await?
        {
            Outcome::Artifact(value) => Ok(value),
            other => panic!("{other:?}"),
        }
    }
    fn begin(&self, id: &str, to: &str, content: &[u8]) -> Operation {
        Operation::ArtifactBegin {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            to: MessageAudience::Participants(vec![to.into()]),
            name: format!("{id}.bin"),
            media_type: "application/octet-stream".into(),
            size: content.len() as u64,
            sha256: hex::encode(Sha256::digest(content)),
            expires_at: None,
        }
    }
    fn piece(&self, id: &str, file: &str, offset: u64, data: &[u8]) -> Operation {
        Operation::ArtifactAppend {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            artifact_id: file.into(),
            offset,
            data: base64::engine::general_purpose::STANDARD.encode(data),
        }
    }
    fn finish(&self, id: &str, file: &str) -> Operation {
        Operation::ArtifactFinish {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            artifact_id: file.into(),
        }
    }
    fn delete(&self, id: &str, file: &str) -> Operation {
        Operation::ArtifactDelete {
            request_id: id.into(),
            conversation_id: self.cid.clone(),
            artifact_id: file.into(),
        }
    }
    fn bytes(&self, file: &str) -> Operation {
        Operation::ArtifactGet {
            conversation_id: self.cid.clone(),
            artifact_id: file.into(),
            offset: 0,
            limit: 5,
        }
    }
    fn inspect(&self, file: &str) -> Operation {
        Operation::ArtifactInspect {
            conversation_id: self.cid.clone(),
            artifact_id: file.into(),
        }
    }
}

/// Each decision about a file is one append. Repeats, other bytes for a piece
/// that is already there, and people without the right write nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_costs_one_append_per_decision_and_repeats_are_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let outsider = person(&f, "outsider");
    let host_config = device(&f, &f.client.identity_id, 101);
    let guest_config = device(&f, &peer, 102);
    let outsider_config = device(&f, &outsider, 103);
    let host = connect(&host_config).await;
    let room = host
        .create_conversation(
            vec![peer.parse().unwrap(), outsider.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("files"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let to = participant(&room, &peer).await.as_str().to_owned();
    let cid = room.id().as_str().to_owned();
    let mut app = application(&f, &host_config.credential).await;
    let mut guest = application(&f, &guest_config.credential).await;
    let mut outsider = application(&f, &outsider_config.credential).await;
    meter.calibrate(&f.server.store);
    let mut mine = File {
        app: &mut app,
        cid: cid.clone(),
    };
    let mut theirs = File {
        app: &mut guest,
        cid: cid.clone(),
    };
    let mut nobody = File {
        app: &mut outsider,
        cid: cid.clone(),
    };
    let content = b"twelve bytes";

    let begin = mine.begin("file", &to, content);
    let file = meter
        .step("TX-016/JRN-041 begin", &[1], mine.run(begin.clone()))
        .await
        .unwrap()
        .id;
    let again = meter
        .step("TX-016 replay of a begin", &[], mine.run(begin.clone()))
        .await
        .unwrap();
    assert_eq!(again.id, file);
    let first = mine.piece("piece-1", &file, 0, &content[..5]);
    let got = meter
        .step("TX-017/JRN-044 first piece", &[1], mine.run(first.clone()))
        .await
        .unwrap();
    assert_eq!(got.received, 5);
    let got = meter
        .step("TX-017 replay of a piece", &[], mine.run(first.clone()))
        .await
        .unwrap();
    assert_eq!(got.received, 5);
    // A refusal of a new request is an answer of its own and is saved.
    for (what, appends, operation) in [
        (
            "TX-017 refusal of other bytes in the same request",
            &[][..],
            mine.piece("piece-1", &file, 0, b"other"),
        ),
        (
            "TX-017 saved refusal of a piece over another",
            &[1],
            mine.piece("piece-over", &file, 2, b"lve"),
        ),
        (
            "TX-017 saved refusal of a piece behind a gap",
            &[1],
            mine.piece("piece-gap", &file, 9, b"tes"),
        ),
        (
            "TX-016 saved refusal to publish half a file",
            &[1],
            mine.finish("half", &file),
        ),
    ] {
        let result = meter.step(what, appends, mine.run(operation)).await;
        because(result, "\"conflict\"");
    }
    let foreign = nobody.piece("foreign-piece", &file, 5, &content[5..]);
    let result = meter
        .step(
            "TX-017 refusal of another person's piece",
            &[],
            nobody.run(foreign),
        )
        .await;
    because(result, "forbidden");
    // The named recipient may see that a file is coming, but none of its bytes.
    let coming = theirs.inspect(&file);
    assert_eq!(theirs.run(coming).await.unwrap().state, "uploading");
    let early = theirs.bytes(&file);
    let early = meter
        .step(
            "TX-017 refusal of bytes before the publication",
            &[],
            theirs
                .app
                .execute(ApplicationOperation::try_from(early).unwrap()),
        )
        .await;
    because(early, "forbidden");
    let foreign = nobody.finish("foreign-publish", &file);
    let result = meter
        .step(
            "TX-016 refusal to publish another person's file",
            &[],
            nobody.run(foreign),
        )
        .await;
    because(result, "forbidden");
    let last = mine.piece("piece-2", &file, 5, &content[5..]);
    meter
        .step("TX-017/JRN-044 last piece", &[1], mine.run(last.clone()))
        .await
        .unwrap();
    let finish = mine.finish("publish", &file);
    meter
        .step("TX-016/JRN-042 publish", &[2], mine.run(finish.clone()))
        .await
        .unwrap();
    meter
        .step(
            "TX-016 replay of a publication",
            &[],
            mine.run(finish.clone()),
        )
        .await
        .unwrap();
    let shown = theirs.inspect(&file);
    theirs.run(shown).await.unwrap();
    let hidden = nobody.inspect(&file);
    because(nobody.run(hidden).await, "forbidden");

    // Wrong bytes are never published.
    let begin_wrong = mine.begin("wrong", &to, b"right");
    let wrong = mine.run(begin_wrong).await.unwrap().id;
    let bytes = mine.piece("wrong-piece", &wrong, 0, b"wrong");
    mine.run(bytes).await.unwrap();
    let publish = mine.finish("wrong-publish", &wrong);
    let result = meter
        .step(
            "TX-016 saved refusal of bytes with another digest",
            &[1],
            mine.run(publish),
        )
        .await;
    // The refusal reaches the caller under its own name, and the journal has it.
    because(result, "digest-mismatch");
    let journal = rusqlite::Connection::open(&f.config.database).unwrap();
    let saved: u32 = journal
        .query_row(
            "SELECT count(*) FROM durable_journal_facts
             WHERE instr(CAST(body AS TEXT), 'digest-mismatch')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(saved, 1);
    drop(journal);
    let hidden = theirs.bytes(&wrong);
    because(
        theirs
            .app
            .execute(ApplicationOperation::try_from(hidden).unwrap())
            .await,
        "forbidden",
    );

    // The same through an upload link: each piece has its own receipt there too,
    // and a repeat on the direct route finds it. The key that a link is sealed
    // with is read from the installation each time, never the journal.
    let open = mine.begin("linked", &to, content);
    let linked = mine.run(open).await.unwrap().id;
    let ask = Operation::ArtifactUploadLink {
        conversation_id: cid.clone(),
        artifact_id: linked.clone(),
        expires_in: 300,
    };
    let issue = mine
        .app
        .execute(ApplicationOperation::try_from(ask).unwrap());
    let Outcome::ArtifactLink(link) = meter
        .step_reading("TX-017 idle upload link", &[], 1, issue)
        .await
        .unwrap()
    else {
        panic!("an upload link")
    };
    let through = |id: &str, offset: u64, data: &[u8]| Operation::ArtifactLinkAppend {
        request_id: id.into(),
        conversation_id: cid.clone(),
        artifact_id: linked.clone(),
        link: link.path.clone(),
        offset,
        data: base64::engine::general_purpose::STANDARD.encode(data),
    };
    for (what, appends, reads, offset, data) in [
        (
            "TX-017/JRN-044 first piece through a link",
            &[1][..],
            3,
            0,
            &content[..5],
        ),
        (
            "TX-017 replay of a piece through a link",
            &[],
            1,
            0,
            &content[..5],
        ),
        (
            "TX-017/JRN-044 last piece through a link",
            &[1],
            3,
            5,
            &content[5..],
        ),
    ] {
        let piece = through(&format!("linked-{offset}"), offset, data);
        meter
            .step_reading(what, appends, reads, mine.run(piece))
            .await
            .unwrap();
    }
    let direct = mine.piece("linked-0", &linked, 0, &content[..5]);
    let got = meter
        .step(
            "TX-017 replay of a linked piece on the direct route",
            &[],
            mine.run(direct),
        )
        .await
        .unwrap();
    assert_eq!(got.received, 5, "the first receipt again");
    host.close(options()).await.unwrap();
    drop((app, guest, outsider));
    let f = restart(f).await;
    let mut app = application(&f, &host_config.credential).await;
    let mut guest = application(&f, &guest_config.credential).await;
    let mut mine = File {
        app: &mut app,
        cid: cid.clone(),
    };
    let mut theirs = File {
        app: &mut guest,
        cid,
    };
    for (what, operation) in [
        ("TX-016 replay of a begin after a restart", begin),
        ("TX-017 replay of a piece after a restart", last),
        ("TX-016 replay of a publication after a restart", finish),
    ] {
        meter.step(what, &[], mine.run(operation)).await.unwrap();
    }
    let delete = mine.delete("delete", &file);
    meter
        .step("TX-016/JRN-042 delete", &[2], mine.run(delete.clone()))
        .await
        .unwrap();
    meter
        .step("TX-016 replay of a deletion", &[], mine.run(delete))
        .await
        .unwrap();
    let gone = theirs.bytes(&file);
    because(
        theirs
            .app
            .execute(ApplicationOperation::try_from(gone).unwrap())
            .await,
        "forbidden",
    );
    f.server.shutdown().await.unwrap();
}
