//! Preserve distinct live stream observations while coalescing repeated
//! notices for the same resource exactly as the physical reader promises.
use super::*;

fn opened(stream: &str, local: u64) -> Envelope {
    let mut value = envelope(
        "stream.opened",
        json!({"stream":{
            "strm_id":stream,"kind":"audio","codec":{"name":"opus","clock_rate":48000},
            "direction":"sendrecv","stream_local_id":local,"opened_at":chrono::Utc::now()
        }}),
    );
    value["cid"] = json!("conv_one");
    value["sid"] = json!("session_one");
    value["connid"] = json!("source_one");
    Envelope::from_value(value).unwrap()
}

#[test]
fn different_logical_streams_on_one_connection_preserve_each_latest_opening() {
    let mut inbox = Inbox::default();
    let first = opened("microphone", 1);
    let auxiliary = opened("auxiliary", 2);
    let latest = opened("microphone", 1);
    inbox.push(first).unwrap();
    inbox.push(auxiliary.clone()).unwrap();
    inbox.push(latest.clone()).unwrap();
    assert_eq!(inbox.frames.len(), 2);
    for expected in [auxiliary, latest] {
        assert_eq!(
            inbox.next().unwrap().unwrap().original(),
            expected.original()
        );
    }
    assert!(inbox.next().unwrap().is_none());
    assert_eq!(inbox.bytes, 0);
}

#[test]
fn closures_remain_distinct_from_openings_and_from_other_streams() {
    let closed = |stream: &str| {
        let mut value = envelope(
            "stream.closed",
            json!({
                "strm_id":stream, "reason_code":200, "reason":"stopped",
                "closed_at":chrono::Utc::now()
            }),
        );
        value["cid"] = json!("conv_one");
        value["sid"] = json!("session_one");
        value["connid"] = json!("source_one");
        Envelope::from_value(value).unwrap()
    };
    let mut inbox = Inbox::default();
    let first = opened("microphone", 1);
    let auxiliary = closed("auxiliary");
    let latest = closed("microphone");
    inbox.push(first.clone()).unwrap();
    inbox.push(closed("microphone")).unwrap();
    inbox.push(auxiliary.clone()).unwrap();
    inbox.push(latest.clone()).unwrap();
    for expected in [first, auxiliary, latest] {
        assert_eq!(
            inbox.next().unwrap().unwrap().original(),
            expected.original()
        );
    }
    assert!(inbox.next().unwrap().is_none());
    assert_eq!(inbox.bytes, 0);
}

#[test]
fn a_verified_withdrawal_fences_queued_frames_even_at_the_inbox_limit() {
    for limit in [1, MAX_BATCH_FRAMES] {
        let mut inbox = Inbox::default();
        for i in 0..limit {
            inbox
                .push_verified(opened(&format!("stream_{i}"), i as u64 + 1), false)
                .unwrap();
        }
        assert!(inbox.native_failure.is_none());
        let bye = Envelope::from_value(envelope("auth.bye", json!({"reason":"revoked"}))).unwrap();
        let result = inbox.push_verified(bye, true);
        if limit == MAX_BATCH_FRAMES {
            assert!(matches!(result, Err(ClientError::Authentication)));
        } else {
            result.unwrap();
        }
        assert!(matches!(
            inbox.native_failure,
            Some(ClientError::Authentication)
        ));
    }
}
