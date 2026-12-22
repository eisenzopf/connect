//! Public signed offers, negotiated Streams and actual media on three new QUIC peers.
use super::*;
use connect_protocol::events::SnapshotItem;
use rusqlite::{Connection, OpenFlags};
use sdk::{Direction, Medium, NonEmpty, OfferedStream, StreamSelector};
use std::future::Future;

#[path = "reconnect/media.rs"]
mod media;
#[path = "reconnect/observer.rs"]
pub(super) mod observer;

struct Peer {
    client: Client,
    connection: sdk::Connection,
    stream: sdk::Stream,
    evidence: Value,
}

fn one<T>(first: T) -> NonEmpty<T> {
    NonEmpty {
        first,
        rest: vec![],
    }
}
fn mutation(id: String) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

fn original_binding(record: &str, connection: &str) -> String {
    let observed = planner::observe().counts(record);
    let [(id, physical)] = observed.offer_custody.as_slice() else {
        panic!("expected one activation of the original native offer {record}")
    };
    assert_eq!(id, connection);
    physical.clone()
}

// Capture the committed phases before client shutdown can retire a good
// connection. This is a single failure diagnostic, never a retry or evidence
// that substitutes for the original signed result.
fn timeout_trace(db: &Connection, operation: &str, id: &str) -> rusqlite::Result<()> {
    let mut q = db.prepare(
        "SELECT o.seq,f.seq,f.kind,f.revision,
           json_extract(json_extract(CAST(o.body AS TEXT),'$.change.Device.Accept.event.data_json'),'$.record_id'),
           json_extract(json_extract(CAST(f.body AS TEXT),'$.change.Device.Result.event.data_json'),'$.state'),
           json_extract(CAST(f.body AS TEXT),'$.change.Device.Public.generation')
         FROM durable_journal_facts o JOIN durable_journal_facts f
           ON f.original_seq=o.seq AND f.subject_kind=o.subject_kind AND f.subject_k=o.subject_k
         WHERE o.subject_kind=13 AND o.kind=2 AND o.mutation_id=?1
           AND json_extract(CAST(o.body AS TEXT),'$.change.Device.Accept.seed.connection')=?2
         ORDER BY f.seq",
    )?;
    let mut rows = q.query([operation, id])?;
    let mut phases = Vec::new();
    let mut custody = None;
    while let Some(row) = rows.next()? {
        if let Some(record) = row.get::<_, Option<String>>(4)? {
            custody = Some(
                planner::observe()
                    .counts(&record)
                    .offer_custody
                    .iter()
                    .filter(|(connection, _)| connection == id)
                    .count(),
            );
        }
        let state = row.get::<_, Option<String>>(5)?.filter(|state| {
            matches!(
                state.as_str(),
                "completed" | "failed" | "cancelled" | "unknown"
            )
        });
        phases.push(json!({
            "original":row.get::<_, i64>(0)?, "seq":row.get::<_, i64>(1)?,
            "kind":row.get::<_, i64>(2)?, "revision":row.get::<_, i64>(3)?,
            "state":state, "generation":row.get::<_, Option<i64>>(6)?
        }));
    }
    eprintln!(
        "reconnect-timeout {}",
        json!({"phases":phases,"custody":custody})
    );
    Ok(())
}

async fn open(
    config: CanonicalClientConfig,
    room: &str,
    participant: &str,
    old_id: &str,
    direction: Direction,
    db: &Connection,
    data: &Value,
) -> Peer {
    let peer = try_open(
        config,
        room,
        participant,
        old_id,
        direction,
        db,
        data,
        "fresh",
    )
    .await
    .unwrap_or_else(|e| panic!("open reconnect {old_id}: {e:?} {:?}", e.problem));
    assert_eq!(peer.evidence["negotiated_direction"], json!(direction));
    peer
}

async fn try_open(
    config: CanonicalClientConfig,
    room: &str,
    participant: &str,
    old_id: &str,
    direction: Direction,
    db: &Connection,
    data: &Value,
    prefix: &str,
) -> sdk::Result<Peer> {
    let id = format!("{prefix}-{old_id}");
    let voice = format!("{id}-voice");
    let offer = format!("offer-{id}");
    let client = Client::connect(config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let session = client
        .conversation_by_id(room.parse().unwrap())
        .session_by_id(SID.parse().unwrap());
    let receipt = session
        .offer_connection(
            id.parse().unwrap(),
            one(OfferedStream {
                id: voice.parse().unwrap(),
                kind: Medium::Audio,
                direction,
                codecs: one("g.711-mu".into()),
            }),
            mutation(offer.clone()),
        )
        .await;
    let (stage, receipt) = match receipt {
        Ok(operation) => ("operation.wait", operation.wait(options()).await),
        Err(error) => ("offer_connection", Err(error)),
    };
    let receipt = match receipt {
        Ok(receipt) => receipt,
        Err(error) => {
            if error.kind == sdk::ErrorKind::Deadline {
                eprintln!(
                    "reconnect-timeout stage={stage} observed={:?}",
                    error.observation.as_ref().map(|s| (&s.state, s.revision))
                );
                if timeout_trace(db, &offer, &id).is_err() {
                    eprintln!("reconnect-timeout phases unavailable");
                }
            }
            client.close(options()).await.unwrap();
            return Err(error);
        }
    };
    let connection = receipt.value;
    let record = receipt.snapshot.record_id.unwrap();
    let selected = connection
        .native_negotiation()
        .unwrap()
        .expect("fresh peer owns its signed native negotiation");
    let [binding] = selected.streams.as_slice() else {
        panic!("expected one negotiated PCMU stream")
    };
    assert_eq!(binding.id.as_str(), voice);
    assert_eq!(binding.codec["name"], "pcmu");
    assert_eq!(binding.codec["params"]["payload_type"], 0);
    assert!(binding.stream_local_id.is_some());
    // Read the connection and this signer's Session appearance from the same
    // signed cut. A local negotiation on its own cannot establish either role
    // or current authority after restart.
    let conversation = client.conversation_by_id(room.parse().unwrap());
    let mut events = conversation.events(None, options());
    let signed = events.snapshot().await.unwrap().expect("fresh signed cut");
    events.close().await.unwrap();
    assert_eq!(signed.conversation.id.as_str(), room);
    let connection_view = signed
        .connections
        .iter()
        .find(|v| &v.id == connection.id())
        .expect("signer can see its own offered connection");
    let mut appearances = signed.facts.iter().filter_map(|item| match item {
        SnapshotItem::SessionParticipant(p)
            if p.session_id == SID && p.participant_id == participant =>
        {
            Some(p)
        }
        _ => None,
    });
    let appearance = appearances.next().expect("missing signed membership");
    assert!(appearances.next().is_none());
    assert_eq!(appearance.state, "present");
    assert_eq!(
        appearance.membership_epoch,
        connection_view.membership_epoch
    );
    assert_eq!(connection_view.id.as_str(), id);
    assert_eq!(connection_view.state, "ready");
    assert_eq!(
        connection_view.stream_revision,
        Some(selected.stream_revision)
    );
    assert_eq!(
        connection.receipt_stream_revision(),
        connection_view.stream_revision
    );
    assert_eq!(connection_view.session_id.as_str(), SID);
    assert_eq!(connection_view.conversation_id.as_str(), room);
    assert_eq!(connection_view.participant_id.as_str(), participant);
    assert_eq!(connection_view.device_id.as_str(), config.device_id);
    assert_eq!(connection_view.generation, 1);
    assert!(connection_view.replaces.is_none());
    // Compare the independent journal snapshot with the exact process-local
    // Core identities. Public results do not include private media addresses.
    let (snapshot, old, fresh) = journal::Journal::reconnect(db, old_id, &id);
    let prior = &old.admission;
    let current = &fresh.admission;
    assert_ne!(old_id, id);
    assert_eq!(fresh.owner, old.owner);
    assert_eq!(fresh.record, record.as_str());
    assert_ne!(fresh.record, old.record);
    assert_eq!(current["operation"], offer);
    assert_eq!(current["issuer"], config.identity_id);
    assert_eq!(current["device"], config.device_id);
    assert_eq!(current["participant"], participant);
    assert_eq!(current["conversation"], room);
    assert_eq!(current["epoch"], json!(connection_view.membership_epoch));
    assert_eq!(current["generation"], connection_view.generation);
    for key in [
        "issuer",
        "session",
        "conversation",
        "participant",
        "epoch",
        "endpoint",
    ] {
        assert_eq!(prior[key], current[key], "changed offer binding {key}");
    }
    assert_eq!(current["endpoint"], connection_view.endpoint_id.as_str());
    let old_physical = match old_id {
        "candidate" => data["runtime_connections"][0].as_str().unwrap().to_owned(),
        "successor" => data["runtime_connections"][1].as_str().unwrap().to_owned(),
        "retained" => data["runtime_connections"][2].as_str().unwrap().to_owned(),
        "fresh-candidate" => original_binding(&old.record, old_id),
        _ => panic!("not one of the original handoff's physical attachments"),
    };
    if let Some(physical) = old.physical {
        assert_eq!(
            old_physical, physical,
            "prepared custody did not own this handoff"
        );
    }
    let fresh_physical = original_binding(&fresh.record, &id);
    assert!(!old_physical.is_empty() && !fresh_physical.is_empty());
    assert_ne!(old_physical, fresh_physical);
    let roster = snapshot.roster();
    let membership = roster.present(participant);
    assert_eq!(membership["epoch"], current["epoch"]);
    assert_eq!(membership["identity"], current["issuer"]);
    let role = &membership["role"];
    let presence = &membership["presence"];
    assert_eq!(role, &json!(appearance.role));
    assert_eq!(presence, &json!(appearance.state));
    let stream = connection.stream_by_id(voice.parse().unwrap());
    let evidence = json!({
        "participant":participant, "identity":config.identity_id, "endpoint":connection_view.endpoint_id.as_str(),
        "membership_epoch":connection_view.membership_epoch, "device":config.device_id, "old_connection":old_id,
        "new_connection":id, "old_runtime_connection":old_physical, "new_runtime_connection":fresh_physical, "old_stream":format!("{old_id}-voice"), "new_stream":voice,
        "signed_stream_revision":selected.stream_revision.get(),
        "offer_operation":offer, "offer_record":record.as_str(), "generation":connection_view.generation,
        "requested_direction":direction, "negotiated_direction":binding.direction, "current_session_role":role, "current_presence":presence, "codec":binding.codec, "stream_local_id":binding.stream_local_id
    });
    Ok(Peer {
        client,
        connection,
        stream,
        evidence,
    })
}

async fn subscribe(peer: &Peer, sources: &[&Peer], operation: String) -> Value {
    try_subscribe(peer, sources, operation)
        .await
        .unwrap_or_else(|e| {
            let recorded = e.observation.as_ref().map(|s| {
                let code = s.problem.as_ref()?.get("code")?;
                Some(match code {
                    Value::String(value)
                        if value.len() <= 64
                            && value
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')) =>
                    {
                        value.clone()
                    }
                    Value::Number(value) => value.to_string(),
                    _ => return None,
                })
            });
            panic!(
                "signed reconnect subscription {e:?} code={:?} recorded={:?}",
                e.problem.as_ref().map(|p| p.code),
                recorded.flatten()
            )
        })
}
async fn try_subscribe(peer: &Peer, sources: &[&Peer], operation: String) -> sdk::Result<Value> {
    let selector = |p: &Peer| StreamSelector::Stream(p.stream.id().clone());
    let selectors = NonEmpty {
        first: selector(sources[0]),
        rest: sources[1..].iter().map(|p| selector(p)).collect(),
    };
    let id = operation;
    let revision = peer
        .connection
        .native_negotiation()
        .unwrap()
        .unwrap()
        .stream_revision;
    let result = peer
        .connection
        .subscribe(selectors, revision, mutation(id.clone()))
        .await?
        .wait(options())
        .await?;
    assert_eq!(result.value.connection.id(), peer.connection.id());
    assert_eq!(result.value.connection_generation, 1);
    assert_eq!(
        result.value.stream_revision,
        peer.connection
            .native_negotiation()
            .unwrap()
            .unwrap()
            .stream_revision
    );
    Ok(
        json!({"operation":id,"record":result.snapshot.record_id.unwrap().as_str(),"receiver":peer.connection.id().as_str(),
           "subscribed_streams":sources.iter().map(|p|p.stream.id().as_str()).collect::<Vec<_>>(),"stream_revision":result.value.stream_revision.get()}),
    )
}

pub(super) async fn fresh_audio(
    root: &Path,
    server: &RunningCanonicalServer,
    data: &Value,
    outgoing_direction: Direction,
    verify_original: impl Future<Output = Value>,
) -> (Value, Value) {
    let room = data["room"].as_str().unwrap();
    let config: CanonicalServerConfig = serde_json::from_value(data["server"].clone()).unwrap();
    let database =
        Connection::open_with_flags(&config.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let epoch = server.store.runtime_epoch();
    assert_ne!(epoch, data["prior_runtime"].as_str().unwrap());
    let retained = serde_json::from_value(data["retained_client"].clone()).unwrap();
    let outgoing = read_when_ready(root, "candidate-request").await;
    let incoming = read_when_ready(root, "successor-request").await;
    let r = open(
        retained,
        room,
        data["retained_pid"].as_str().unwrap(),
        "retained",
        Direction::Sendrecv,
        &database,
        data,
    )
    .await;
    let b = open(
        serde_json::from_value(outgoing["client"].clone()).unwrap(),
        room,
        data["from"].as_str().unwrap(),
        "candidate",
        outgoing_direction,
        &database,
        data,
    )
    .await;
    let d = open(
        serde_json::from_value(incoming["client"].clone()).unwrap(),
        room,
        data["to"].as_str().unwrap(),
        "successor",
        Direction::Sendrecv,
        &database,
        data,
    )
    .await;
    drop(database);
    let select = |p: &Peer| format!("select-{}", p.connection.id().as_str());
    assert_eq!(b.evidence["current_session_role"], "participant");
    for source in [&r, &d] {
        assert_ne!(source.evidence["current_session_role"], "observer");
        assert_eq!(
            source.evidence["negotiated_direction"],
            json!(Direction::Sendrecv)
        );
    }
    let retained_selection = match outgoing_direction {
        Direction::Recvonly => subscribe(&r, &[&d], select(&r)).await,
        Direction::Sendrecv => subscribe(&r, &[&d, &b], select(&r)).await,
        _ => unreachable!("unsupported outgoing reconnect direction"),
    };
    let mut subscriptions = vec![
        retained_selection,
        subscribe(&d, &[&r], select(&d)).await,
        subscribe(&b, &[&r, &d], select(&b)).await,
    ];
    // R already selects B. D initially selects R alone. Only this additional
    // signed operation enables delivery of B's newly admitted Stream to D.
    let select_outgoing_at_d = async {
        if outgoing_direction == Direction::Sendrecv {
            Some(subscribe(&d, &[&b], "add-outgoing-at-successor".into()).await)
        } else {
            None
        }
    };
    let (audio, original, added) = media::verify(
        [&r.stream, &b.stream, &d.stream],
        outgoing_direction,
        select_outgoing_at_d,
        verify_original,
    )
    .await;
    if let Some(receipt) = added {
        subscriptions.push(receipt);
    }
    let receipt = json!({"session":SID,"conversation":room,"previous_runtime":data["prior_runtime"],"fresh_runtime":epoch,
            "peers":[r.evidence,b.evidence,d.evidence],"subscriptions":subscriptions,"media":audio});
    for peer in [r, b, d] {
        peer.client.close(options()).await.unwrap();
    }
    (receipt, original)
}
