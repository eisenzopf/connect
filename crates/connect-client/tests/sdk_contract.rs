//! ALIGN-045. Compile one participant consumer against both the target and
//! the public native client. Execute the wire-to-SDK capability conversion.
#[path = "../../../contracts/sdk-api/rust/contract.rs"]
mod target;
include!("../../../contracts/sdk-api/rust/participant_surface.rs");

pub mod portable {
    use super::target::*;

    // Exhaustive by design. The native cursor is outside the shared contract.
    pub fn snapshot_fields(snapshot: ConversationSnapshot) {
        let ConversationSnapshot {
            id: _,
            revision: _,
            participants: _,
            closed: _,
        } = snapshot;
    }

    pub async fn declared<A: Api>(
        client: &impl ParticipantClient<A>,
        room: &A::Conversation,
        call: &A::Session,
        wait: RequestOptions,
        options: MutationOptions,
        value: Json,
        reject: bool,
    ) -> Result<()> {
        participant_surface!(
            client,
            room,
            call,
            wait,
            options,
            value,
            reject,
            A::Session,
            SessionDecision<A::Session>
        )
    }
}

use connect_client::sdk::*;
use connect_protocol::session_control::SessionView;
use serde_json::{json, Value as Json};

pub async fn shipped(
    client: &Client,
    room: &Conversation,
    call: &Session,
    wait: RequestOptions,
    options: MutationOptions,
    value: Json,
    reject: bool,
) -> Result<()> {
    participant_surface!(
        client,
        room,
        call,
        wait,
        options,
        value,
        reject,
        Session,
        SessionDecision
    )
}

// Only the native binding promises these concrete names and convenience fields.
pub fn native_only(client: &Client, room: ConversationSnapshot, envelope: ValidatedEnvelope) {
    let _: Capabilities = client.capabilities();
    let _: RawCanonical = client.raw();
    let ConversationSnapshot {
        id: _,
        revision: _,
        participants: _,
        closed: _,
        cursor,
    } = room;
    let _: String = cursor;
    let _: &str = envelope.kind();
    let _: Json = envelope.to_json();
}

fn snapshot(offer: Option<Json>) -> Result<SessionSnapshot> {
    let mut wire = json!({
        "id": "session", "conversation_id": "room", "state": "active",
        "media": ["audio"], "intent": null, "codec_preferences": [], "is_main": true,
        "revision": 2, "topology_revision": 3, "created_at": 1, "updated_at": 2,
        "ended_reason": null
    });
    if let Some(value) = offer {
        wire["capabilities_offer"] = value;
    }
    let view: SessionView = serde_json::from_value(wire).unwrap();
    SessionSnapshot::try_from(view)
}

#[test]
fn absent_and_null_offers_grant_no_capabilities() {
    for offer in [None, Some(Json::Null)] {
        assert_eq!(snapshot(offer).unwrap().capabilities_offer, None);
    }
}

#[test]
fn explicit_objects_are_preserved_and_non_objects_are_refused() {
    for offer in [json!({}), json!({"audio":["opus"]})] {
        let actual = snapshot(Some(offer.clone())).unwrap().capabilities_offer;
        assert_eq!(actual, Some(offer));
    }
    for value in [json!(false), json!(1), json!("audio"), json!([])] {
        assert_eq!(snapshot(Some(value)).unwrap_err().kind, ErrorKind::Protocol);
    }
}
