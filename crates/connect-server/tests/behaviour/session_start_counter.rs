//! Check ordering independently of QUIC scheduling.
use super::*;

fn ack(request: &str) -> Value {
    json!({"type":"ack","in_reply_to":request})
}

fn joined(via: &str) -> Value {
    json!({"type":"session.participant.joined","cid":"room","sid":SESSION,
           "payload":{"via_connection":via}})
}

fn started() -> Value {
    json!({"type":"session.started","cid":"room","sid":SESSION,"payload":{}})
}

#[test]
fn a_wrong_ack_never_closes_an_otherwise_complete_activation() {
    let mut pending = activation::Barrier::new("room", SLOW, "heartbeat".into());
    for frame in [joined("host-conn"), started(), joined("guest-conn")] {
        assert_eq!(pending.observe(&frame), Ok(false));
    }
    assert!(pending.observe(&ack("older")).is_err());
    assert_eq!(pending.observe(&ack("heartbeat")), Ok(true));
}

#[test]
fn early_ack_does_not_admit_duplicate_or_unrelated_facts() {
    let mut pending = activation::Barrier::new("room", SLOW, "heartbeat".into());
    for frame in [ack("heartbeat"), started(), joined("host-conn")] {
        assert_eq!(pending.observe(&frame), Ok(false));
    }
    for frame in [
        ack("heartbeat"),
        started(),
        joined("host-conn"),
        joined(SLOW),
    ] {
        assert!(pending.observe(&frame).is_err());
    }
    for key in [
        "cid",
        "sid",
        "operation_id",
        "in_reply_to",
        "connid",
        "type",
    ] {
        let mut stale = joined("guest-conn");
        stale[key] = json!("wrong");
        assert!(pending.observe(&stale).is_err());
    }
    let mut quality =
        json!({"type":"connection.quality","cid":"room","sid":SESSION,"connid":"host-conn"});
    assert!(pending.observe(&quality).is_err());
    quality["connid"] = json!(SLOW);
    assert_eq!(pending.observe(&quality), Ok(false));
    assert!(pending
        .observe(&json!({"type":"capability.advertise","cid":"room","sid":SESSION,"connid":SLOW}))
        .is_err());
    assert_eq!(pending.observe(&joined("guest-conn")), Ok(true));
}
