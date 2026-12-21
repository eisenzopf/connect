//! Public signed offers, negotiated Streams and actual media on three new QUIC peers.
use super::*;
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

async fn open(
    config: CanonicalClientConfig,
    room: &str,
    participant: &str,
    old_id: &str,
    direction: Direction,
    db: &Connection,
    runtime: &str,
) -> Peer {
    let peer = try_open(
        config,
        room,
        participant,
        old_id,
        direction,
        db,
        runtime,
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
    runtime: &str,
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
    let receipt = match receipt {
        Ok(operation) => operation.wait(options()).await,
        Err(error) => Err(error),
    };
    let receipt = match receipt {
        Ok(receipt) => receipt,
        Err(error) => {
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
    let connection_view = connection.refresh(options()).await.unwrap();
    assert_eq!(connection_view.session_id.as_str(), SID);
    assert_eq!(connection_view.conversation_id.as_str(), room);
    assert_eq!(connection_view.participant_id.as_str(), participant);
    assert_eq!(connection_view.device_id.as_str(), config.device_id);
    assert_eq!(connection_view.generation, 1);
    assert!(connection_view.replaces.is_none());
    // Read the two actual installations' connection identities independently. Snapshots
    // alone cannot prove a fresh media binding or acceptance on the new listener.
    let snapshot = journal::Journal::scan(db);
    let old = snapshot.offer(old_id, false);
    let fresh = snapshot.offer(&id, true);
    let prior = &old["change"]["admit"]["admission"];
    let current = &fresh["change"]["admit"]["admission"];
    assert_ne!(old_id, id);
    assert_eq!(fresh["record"], record.as_str());
    assert_ne!(fresh["record"], old["record"]);
    assert_eq!(current["operation"], offer);
    assert_eq!(current["issuer"], config.identity_id);
    assert_eq!(current["device"], config.device_id);
    assert_eq!(current["participant"], participant);
    assert_eq!(current["conversation"], room);
    assert_eq!(current["epoch"], json!(connection_view.membership_epoch));
    assert_eq!(current["generation"], connection_view.generation);
    assert_eq!(current["runtime"], runtime);
    for key in [
        "tenant",
        "issuer",
        "session",
        "conversation",
        "participant",
        "epoch",
    ] {
        assert_eq!(prior[key], current[key], "changed offer binding {key}");
    }
    let old_offer = &prior["source"]["offer"];
    let new_offer = &current["source"]["offer"];
    assert_eq!(old_offer["endpoint"], new_offer["endpoint"]);
    assert_eq!(new_offer["endpoint"], connection_view.endpoint_id.as_str());
    let old_physical = old_offer["core"].as_str().unwrap();
    let fresh_physical = new_offer["core"].as_str().unwrap();
    assert!(!old_physical.is_empty() && !fresh_physical.is_empty());
    assert_ne!(old_physical, fresh_physical);
    let roster = snapshot.roster();
    let membership = roster.present(participant);
    assert_eq!(membership["epoch"], current["epoch"]);
    assert_eq!(membership["identity"], current["issuer"]);
    let role = &membership["role"];
    let presence = &membership["presence"];
    let stream = connection.stream_by_id(voice.parse().unwrap());
    let evidence = json!({
        "participant":participant, "identity":config.identity_id, "endpoint":connection_view.endpoint_id.as_str(),
        "membership_epoch":connection_view.membership_epoch, "device":config.device_id, "old_connection":old_id,
        "new_connection":id, "old_runtime_connection":old_physical, "new_runtime_connection":fresh_physical, "old_stream":format!("{old_id}-voice"), "new_stream":voice,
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
        .unwrap_or_else(|e| panic!("signed reconnect subscription: {e:?} {:?}", e.problem))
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
        epoch,
    )
    .await;
    let b = open(
        serde_json::from_value(outgoing["client"].clone()).unwrap(),
        room,
        data["from"].as_str().unwrap(),
        "candidate",
        outgoing_direction,
        &database,
        epoch,
    )
    .await;
    let d = open(
        serde_json::from_value(incoming["client"].clone()).unwrap(),
        room,
        data["to"].as_str().unwrap(),
        "successor",
        Direction::Sendrecv,
        &database,
        epoch,
    )
    .await;
    drop(database);
    let select = |p: &Peer| format!("select-{}", p.connection.id().as_str());
    let retained_selection = match outgoing_direction {
        Direction::Recvonly => subscribe(&r, &[&d], select(&r)).await,
        Direction::Sendrecv => {
            assert_eq!(b.evidence["current_session_role"], "participant");
            subscribe(&r, &[&d, &b], select(&r)).await
        }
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
