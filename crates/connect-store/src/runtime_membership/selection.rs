//! Named subscription selectors must still refer to an eligible member.
//! This is a capability check, never permission to receive a physical route.
use super::*;
use crate::OfferAudience;
use connect_protocol::native_streams::Intent;

impl Index {
    pub(crate) fn validate_selectors(
        &self,
        actor: &Actor,
        wire: &Intent,
        audience: &OfferAudience,
        defaults: &[String],
    ) -> Result<()> {
        self.inspect_for(&wire.session_id, true, |session| {
            let view = &session.view.session;
            if view.conversation_id != wire.conversation_id || !session.view.is_open() {
                return Err(Error::forbidden());
            }
            let selectors = wire.payload["subscriptions"]
                .as_array()
                .ok_or_else(Error::forbidden)?;
            let original = audience
                .control_memberships()
                .ok_or_else(Error::forbidden)?;
            for selector in selectors {
                let Some(id) = selector["from_participant"].as_str() else {
                    continue;
                };
                let member = session
                    .original
                    .get(id)
                    .filter(|m| m.active && m.present_role.is_some())
                    .ok_or_else(|| Error::new("not-found", "Subscription source is unavailable"))?;
                // Somebody the original offer names must be the same member
                // still. Somebody it doesn't name joined later: the selection
                // is allowed, and gets a source once that member's own offer
                // addresses this receiver.
                let named = audience.recipients().binary_search(&member.identity);
                let current = match named {
                    Ok(index) => original
                        .get(index)
                        .is_some_and(|(pid, epoch)| pid == id && *epoch == member.epoch),
                    Err(_) => original.iter().all(|(pid, _)| pid != id),
                };
                if !actor.permits_recipient(&member.identity) || !current {
                    return Err(Error::forbidden());
                }
                let (Some(offer), Some(answer)) = (&view.capabilities_offer, &member.accepted)
                else {
                    continue;
                };
                let allows = |kind: &String| {
                    view.media.contains(kind)
                        && crate::session_control::supports(
                            offer,
                            answer,
                            std::slice::from_ref(kind),
                        )
                };
                let compatible = match selector["kinds"].as_array() {
                    Some(kinds) => kinds
                        .iter()
                        .all(|v| v.as_str().is_some_and(|k| allows(&k.to_owned()))),
                    None => defaults.iter().any(allows),
                };
                if !compatible {
                    return Err(Error::new(
                        "incompatible-capabilities",
                        "Subscription capabilities have no usable intersection",
                    ));
                }
            }
            Ok(())
        })?
        .ok_or_else(Error::forbidden)
    }
}
