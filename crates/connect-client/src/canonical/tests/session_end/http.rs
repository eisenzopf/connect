//! Echo the actual HTTP request ID, original operation and Session scope.
use super::*;
use crate::application::tests::{configuration, read_at};
use connect_protocol::canonical_http::PROFILE;
use tokio::{io::AsyncWriteExt, net::TcpListener};

async fn submit(case: Case, sibling: bool) -> Result<Outcome> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = CanonicalHttpClient::open(configuration(listener.local_addr().unwrap()))
        .await
        .unwrap();
    let peer = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = Envelope::parse(&read_at(&mut stream, "/v2/commands").await).unwrap();
        sent(&request);
        let frame = |kind, payload| {
            let mut frame = envelope(kind, payload);
            for field in ["cid", "sid", "operation_id"] {
                frame[field] = request.original()[field].clone();
            }
            if sibling {
                frame["sid"] = json!("sibling");
            }
            frame["in_reply_to"] = json!(request.id());
            frame
        };
        let reply = json!({"profile":PROFILE,"request_id":request.id(),"envelopes":[
            frame("operation.updated", update(case)), frame("ack",json!({}))
        ]});
        let bytes = serde_json::to_vec(&reply).unwrap();
        let header = format!(
            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            bytes.len()
        );
        stream.write_all(header.as_bytes()).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(client.session_command(command()), peer).0
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn http_session_end_recognizes_only_its_confirmed_session() {
    completed(submit(Case::Completed, false).await);
    assert!(matches!(
        submit(Case::Completed, true).await,
        Err(ClientError::Protocol)
    ));
    assert!(matches!(
        submit(Case::Active, false).await,
        Err(ClientError::Protocol)
    ));
}

#[tokio::test]
async fn http_session_end_preserves_unknown_and_problem() {
    observed(
        submit(Case::Observed(State::Unknown), false).await,
        State::Unknown,
    );
}
