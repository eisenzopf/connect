//! Authenticate the original endpoint pair and audience before accepting
//! either a live capture or a recovered encrypted observation.
use super::*;
use connect_protocol::transitions::id;
use std::collections::HashSet;

pub(in crate::incoming_contacts) fn validate(
    new: &voice::NewCapture,
    account: &str,
    payload: &Value,
) -> Result<()> {
    if new.provider != "telnyx"
        || payload
            .as_object()
            .is_none_or(|p| p.len() != 6 || !p.contains_key("occurred_at"))
        || payload["kind"] != "sms"
        || payload["provider_id"] != new.provider_id
        || payload["body"].as_str().is_none_or(|text| {
            text.is_empty() || crate::sms_eligibility::control_kind(text).is_some()
        })
        || (!payload["occurred_at"].is_null()
            && payload["occurred_at"]
                .as_i64()
                .is_none_or(|at| at <= 0 || at > new.at.saturating_add(60)))
    {
        return Err(invalid());
    }
    let mut routes = HashSet::new();
    for candidate in &new.candidates {
        let v = &candidate.view;
        let s: Snapshot =
            serde_json::from_value(candidate.source.clone()).map_err(|_| invalid())?;
        let binding = &s.binding;
        let route = &s.route;
        let policy = &s.policy;
        let target = &binding["target"];
        let source = &binding["source"];
        let member = s
            .audience
            .iter()
            .find(|m| m.identity_id == candidate.identity_id)
            .ok_or_else(conflict)?;
        for name in [
            &v.route_id,
            &v.conversation_id,
            &v.endpoint_id,
            &v.participant_id,
            &candidate.identity_id,
            &route.credential_id,
            &policy.account_credential_id,
        ] {
            id(name)?;
        }
        let mut participants = HashSet::new();
        if candidate.clone().seal()?.view.id != v.id
            || encoded(candidate)?.len() > 32768
            || !routes.insert(&v.route_id)
            || !route.enabled
            || route.id != v.route_id
            || route.connector != new.provider
            || route.identity_id != candidate.identity_id
            || route.conversation_id != v.conversation_id
            || payload["from"] != route.target
            || route.source.as_deref().is_none_or(|to| payload["to"] != to)
            || policy.route_id != route.id
            || policy.connector != new.provider
            || policy.transport != connect_protocol::provisioning::EndpointTransport::Sms
            || policy.endpoint_id != v.endpoint_id
            || policy.secret_reference != account
            || binding["account_owner"] != new.owner
            || binding["route"] != serde_json::to_value(route).map_err(|_| invalid())?
            || binding["member"] != serde_json::to_value(member).map_err(|_| invalid())?
            || target["id"] != v.endpoint_id
            || target["identity"] != candidate.identity_id
            || target["address"] != payload["from"]
            || source["address"] != payload["to"]
            || source["identity"] != new.owner
            || policy
                .source_endpoint_id
                .as_deref()
                .is_none_or(|id| source["id"] != id)
            || [target, source].iter().any(|ep| {
                ep["owner"] != new.owner
                    || ep["tenant"] != new.tenant
                    || ep["secret_ref"] != account
                    || ep["transport"] != "sms"
            })
            || member.participant_id != v.participant_id
            || member.membership_epoch != v.membership_epoch
            || s.audience.iter().any(|m| {
                !m.active
                    || m.membership_epoch == 0
                    || m.conversation_id != v.conversation_id
                    || !participants.insert(&m.participant_id)
            })
            || (new.reason != "resource_conflict"
                && (s.consent.is_none() != (new.reason == "ineligible")))
        {
            return Err(conflict());
        }
    }
    Ok(())
}
