//! What one present person may use in a Session, and what a new publication
//! takes away from it.
use super::{Generation, Member, Withdrawals};
use crate::EstablishedRtpFormat;
use connect_protocol::session_control::SessionView;
use serde_json::Value;
use std::collections::BTreeMap;

const MEDIA: [&str; 4] = ["audio", "video", "screen", "data"];

/// The usable RTP formats. A lifetime spans every publication that keeps the
/// format, and a format that returns later starts a new one.
pub(super) type Formats = BTreeMap<EstablishedRtpFormat, Generation>;

pub(super) fn formats(
    session: &SessionView,
    accepted: Option<&Value>,
    before: &Formats,
) -> Formats {
    let (Some(offered), Some(accepted)) = (&session.capabilities_offer, accepted) else {
        return Formats::new();
    };
    EstablishedRtpFormat::enabled(&session.media, offered, accepted)
        .into_iter()
        .map(|format| {
            let lifetime = before.get(&format).cloned().unwrap_or_default();
            (format, lifetime)
        })
        .collect()
}

pub(super) fn withdraw(before: &Formats, after: &Formats, withdrawals: &mut Withdrawals) {
    for (format, lifetime) in before {
        if !after.contains_key(format) {
            withdrawals.invalidate(lifetime);
        }
    }
}

/// Reliable Data is authorized for each message, apart from RTP.
pub(crate) fn data(media: &[String], offered: Option<&Value>, accepted: &Value) -> bool {
    let supports = |capabilities: &Value| {
        capabilities["data"]
            .as_array()
            .is_some_and(|names| names.iter().any(|name| name == "reliable-ordered"))
    };
    media.iter().any(|medium| medium == "data")
        && offered.is_some_and(supports)
        && supports(accepted)
}

/// Whether this person may still use every medium and format as before.
pub(super) fn keeps(
    before: &SessionView,
    prior: &Member,
    after: &SessionView,
    next: &Member,
) -> bool {
    let none = Formats::new();
    let kept = formats(after, next.accepted.as_deref(), &none);
    let may_send = |session: &SessionView, member: &Member| {
        member.accepted.as_deref().is_some_and(|accepted| {
            data(
                &session.media,
                session.capabilities_offer.as_ref(),
                accepted,
            )
        })
    };
    formats(before, prior.accepted.as_deref(), &none)
        .keys()
        .all(|format| kept.contains_key(format))
        && (!may_send(before, prior) || may_send(after, next))
}

/// Whether the change can be judged format by format and message by message.
/// Any other change to what this person may use ends the whole appearance.
pub(super) fn comparable(
    before: &SessionView,
    prior: &Member,
    after: &SessionView,
    next: &Member,
) -> bool {
    let known = |medium: &String| MEDIA.contains(&medium.as_str());
    match (
        &before.capabilities_offer,
        prior.accepted.as_deref(),
        &after.capabilities_offer,
        next.accepted.as_deref(),
    ) {
        (Some(offered), Some(accepted), Some(new_offered), Some(new_accepted)) => {
            before
                .media
                .iter()
                .all(|medium| known(medium) || after.media.contains(medium))
                && undescribed_kept(offered, new_offered)
                && undescribed_kept(accepted, new_accepted)
        }
        (offered, accepted, new_offered, new_accepted) => {
            offered == new_offered
                && accepted == new_accepted
                && before
                    .media
                    .iter()
                    .all(|medium| after.media.contains(medium))
        }
    }
}

/// Capabilities outside the four media have no rule here, so they must stay.
fn undescribed_kept(before: &Value, after: &Value) -> bool {
    match before {
        Value::Object(fields) => fields
            .iter()
            .filter(|(name, _)| !MEDIA.contains(&name.as_str()))
            .all(|(name, value)| after.get(name) == Some(value)),
        other => other == after,
    }
}
