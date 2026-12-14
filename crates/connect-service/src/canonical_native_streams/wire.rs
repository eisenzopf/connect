//! Parse one complete signed wire intent before dispatch.
use super::*;

pub(crate) fn intent(e: &Envelope) -> Result<Intent> {
    let command = match e.kind() {
        "stream.subscribe" => Command::Subscribe,
        "stream.unsubscribe" => Command::Unsubscribe,
        "connection.end" => Command::End,
        "message.send" => Command::Data,
        "capability.advertise" => Command::Advertise,
        "dtmf.send" => Command::Dtmf,
        "connection.update" => {
            if !matches!(e.payload(),rvoip_uctp::v2::Payload::ConnectionUpdate(u)
                if matches!(u.action, rvoip_uctp::v2::payloads::ConnectionUpdateAction::CodecRenegotiate | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Quality | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Hold | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Resume | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Mute | rvoip_uctp::v2::payloads::ConnectionUpdateAction::Unmute | rvoip_uctp::v2::payloads::ConnectionUpdateAction::IceRestart))
            {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "Native connection update action is not installed",
                ));
            }
            Command::Update
        }
        _ => return Err(Error::forbidden()),
    };
    if e.scope(Scope::Reply).is_some() {
        return Err(Error::forbidden());
    }
    let required = |scope| {
        e.scope(scope).map(str::to_owned).ok_or_else(|| {
            Error::new(
                "invalid-request",
                "Native stream command scopes are required",
            )
        })
    };
    let wire = Intent {
        operation_id: required(Scope::Operation)?,
        conversation_id: required(Scope::Conversation)?,
        session_id: required(Scope::Session)?,
        connection_id: required(Scope::Connection)?,
        expected_revision: e.expected_revision(),
        by_participant: e.original()["payload"][if command == Command::Data {
            "from"
        } else {
            "by_participant"
        }]
        .as_str()
        .map(str::to_owned),
        command,
        payload: e.original()["payload"].clone(),
    };
    wire.validate()?;
    Ok(wire)
}
