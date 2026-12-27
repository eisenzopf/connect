//! Recognize only the typed snapshots with no remaining SDK consumer.
//! UCTP keeps unknown optional fields in the original JSON. Check their
//! presence without reserializing a payload on each quality interval.
use super::*;

const READY: &[&str] = &["strm_id", "kind", "codec", "direction", "stream_local_id"];
const QUALITY: &[&str] = &[
    "strm_id",
    "loss_pct",
    "jitter_ms",
    "rtt_ms",
    "mos",
    "bitrate_bps",
    "packets_sent",
    "packets_received",
];

fn only(value: &Value, fields: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|name| fields.contains(&name.as_str())))
}
fn rows(value: &Value, fields: &[&str]) -> bool {
    value
        .as_array()
        .is_some_and(|array| array.iter().all(|row| only(row, fields)))
}

/// The server gave the call back after a private consultation. The typed SDK has
/// no reader for this news. It settles nothing, so nobody waits for it either.
fn returning(frame: &Envelope) -> bool {
    let original = frame.original();
    let p = &original["payload"];
    frame.kind() == "operation.updated"
        && frame.scope(Scope::Reply).is_none()
        && frame.expected_revision().is_none()
        && only(
            original,
            &[
                "v",
                "type",
                "id",
                "ts",
                "cid",
                "sid",
                "operation_id",
                "payload",
                "signature",
            ],
        )
        && only(
            p,
            &[
                "operation_id",
                "record_id",
                "state",
                "revision",
                "consultation",
            ],
        )
        && only(
            &p["consultation"],
            &["state", "connection_id", "remote_continuing"],
        )
        && p["consultation"]["state"] == "returning"
}

/// Somebody answered an invitation of this client. The application learns it from
/// the Session and its events, so the typed SDK has no reader for this news.
fn answered(frame: &Envelope) -> bool {
    let fields: &[&str] = match frame.kind() {
        "session.accept" => &["by", "capabilities_answer"],
        "session.reject" => &["by", "reason_code", "reason"],
        _ => return false,
    };
    frame.scope(Scope::Conversation).is_some()
        && frame.scope(Scope::Session).is_some()
        && frame.scope(Scope::Operation).is_some()
        && frame.scope(Scope::Reply).is_some()
        && only(
            frame.original(),
            &[
                "v",
                "type",
                "id",
                "ts",
                "cid",
                "sid",
                "operation_id",
                "in_reply_to",
                "payload",
                "signature",
            ],
        )
        && only(&frame.original()["payload"], fields)
}

pub(super) fn consumed(frame: &Envelope) -> bool {
    if returning(frame) || answered(frame) {
        return true;
    }
    if frame.scope(Scope::Reply).is_some()
        || frame.scope(Scope::Operation).is_some()
        || frame.expected_revision().is_some()
        || frame.scope(Scope::Conversation).is_none()
        || frame.scope(Scope::Session).is_none()
        || !only(
            frame.original(),
            &[
                "v",
                "type",
                "id",
                "ts",
                "cid",
                "sid",
                "connid",
                "payload",
                "signature",
            ],
        )
    {
        return false;
    }
    // The codec and capability catalogs are opaque JSON by contract. All
    // other structured fields must belong to the current payload schema.
    let p = &frame.original()["payload"];
    match (frame.scope(Scope::Connection), frame.kind()) {
        (Some(_), "capability.advertise") => {
            only(p, &["by_participant", "capabilities", "trigger"])
        }
        (Some(_), "connection.quality") => {
            only(p, &["interval_ms", "streams"]) && rows(&p["streams"], QUALITY)
        }
        (Some(_), "connection.ready") => only(p, &["streams"]) && rows(&p["streams"], READY),
        (Some(_), "stream.opened") => {
            only(p, &["stream"])
                && only(
                    &p["stream"],
                    &[
                        "strm_id",
                        "kind",
                        "codec",
                        "direction",
                        "stream_local_id",
                        "opened_at",
                    ],
                )
        }
        (None, "session.participant.joined") => {
            only(p, &["participant", "via_connection"])
                && only(
                    &p["participant"],
                    &[
                        "participant_id",
                        "identity_id",
                        "kind",
                        "role",
                        "display_name",
                        "joined_at",
                    ],
                )
        }
        (None, "session.participant.left") => only(p, &["participant_id", "left_at", "reason"]),
        // The end and its record are journal facts. The SDK reads those facts;
        // these copies only tell a direct reader sooner.
        (None, "session.ended") => only(p, &["ended_at", "by", "reason_code", "reason"]),
        (None, "recording.vcon-ready") => {
            only(p, &["vcon_handle", "encrypted", "signed_by"])
                && only(&p["vcon_handle"], &["uuid", "revision"])
        }
        (None, "session.started") => {
            only(
                p,
                &[
                    "started_at",
                    "participants_present",
                    "active_connections",
                    "negotiated_capabilities",
                ],
            ) && rows(
                &p["active_connections"],
                &["connid", "participant_id", "transport"],
            )
        }
        _ => false,
    }
}
