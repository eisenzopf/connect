//! Account-scoped private routing before any common Session admission. Call
//! identity is immutable; discovery state/control metadata are observations.
use super::*;
use crate::incoming_contacts::{self as contacts, Candidate};
use connect_protocol::incoming_contacts::*;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    pub(super) ingress: ProviderVoiceIngressPolicy,
    pub(super) binding: Binding,
    pub(super) since: i64,
}
struct Selection {
    candidates: Vec<Candidate>,
    historical: usize,
}
fn select(c: &Connection, scan: &ProviderVoiceScan, r: &InboundVoiceReceipt) -> Result<Selection> {
    // Retained withdrawn/dormant routes still make a late call ambiguous. A
    // different owner cannot turn the same actual configured account into a
    // second resource namespace.
    let rows = journal::routes::matches(c, &scan.ingress.policy, &r.call.caller)?;
    if rows.len() > 64 {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming voice candidate budget exhausted",
        ));
    }
    let historical = rows.len();
    let mut candidates = vec![];
    for (p, b, since) in rows {
        if b.route_owner_id != scan.binding.route_owner_id {
            return Err(Error::new(
                "provider-binding-conflict",
                "Incoming provider account has conflicting ownership",
            ));
        }
        match current(c, &scan.worker, &p, &b) {
            Ok(()) if since <= r.call.created_at => {}
            Ok(()) => continue,
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "forbidden" | "unauthorized" | "conversation-closed"
                ) =>
            {
                continue
            }
            Err(e) => return Err(e),
        }
        let member = &b.target;
        candidates.push(
            Candidate {
                view: IncomingContactCandidate {
                    id: String::new(),
                    route_id: p.id.clone(),
                    conversation_id: p.conversation_id.clone(),
                    endpoint_id: p.policy.endpoint_id.clone(),
                    participant_id: member.participant_id.clone(),
                    membership_epoch: member.membership_epoch,
                },
                identity_id: member.identity_id.clone(),
                source: serde_json::to_value(Snapshot {
                    ingress: p,
                    binding: b,
                    since,
                })
                .map_err(|_| Error::storage())?,
            }
            .seal()?,
        );
    }
    Ok(Selection {
        candidates,
        historical,
    })
}

pub(super) fn scopes(
    c: &Connection,
    scan: &ProviderVoiceScan,
    receipts: &[InboundVoiceReceipt],
) -> Result<Vec<AuthorityScope>> {
    current(c, &scan.worker, &scan.ingress, &scan.binding)?;
    let mut scopes = scope_set(c, &scan.ingress, &scan.binding, crate::AuthorityMode::Write)?;
    for r in receipts {
        for candidate in select(c, scan, r)?.candidates {
            let s: Snapshot =
                serde_json::from_value(candidate.source).map_err(|_| Error::storage())?;
            scopes.extend(scope_set(
                c,
                &s.ingress,
                &s.binding,
                crate::AuthorityMode::Write,
            )?);
        }
    }
    Ok(scopes)
}

pub(super) struct Admission {
    pub hold: String,
    pub candidate: Candidate,
    pub existing: Option<String>,
}
pub(super) fn admit(
    c: &Connection,
    store: &Store,
    scan: &ProviderVoiceScan,
    r: &InboundVoiceReceipt,
    batch: &mut journal::incoming::Batch,
) -> Result<Option<Admission>> {
    let selected = select(c, scan, r)?;
    if selected.candidates.is_empty() {
        return Ok(None);
    }
    let reason = if selected.candidates.len() > 1 {
        IncomingContactReason::AmbiguousRoute
    } else if selected.historical > 1 {
        IncomingContactReason::HistoricalOverlap
    } else {
        IncomingContactReason::Routed
    };
    let payload = json!({"kind":"voice","provider_id":r.call.provider_id,"assistant_id":r.call.assistant_id,"phone_number_id":r.call.phone_number_id,"caller":r.call.caller,"created_at":r.call.created_at});
    let event = contacts::encoded(
        &json!({"resource":payload,"state":r.call.state,"verification":r.verification,"control_url":r.call.control_url,"ended_reason":r.call.ended_reason}),
    )?;
    let hold = contacts::capture_voice(
        c,
        &contacts::Capture {
            source: contacts::Source {
                kind: IncomingContactKind::Voice,
                provider: &scan.ingress.policy.provider,
                account_reference: &scan.ingress.policy.route_reference,
                credential_id: &scan.ingress.policy.route_credential_id,
                binding: json!({"route_owner_id":scan.binding.route_owner_id,"account_reference":scan.ingress.policy.route_reference}),
            },
            provider_id: &r.call.provider_id,
            event_id: &r.event_id,
            event_digest: &hex::encode(Sha256::digest(event.as_bytes())),
            payload,
            candidates: selected.candidates,
            reason,
        },
        store,
        batch,
    )?;
    let (candidate, existing) = {
        let original = journal::incoming::with_contacts(c, |base| {
            batch.contacts.hold(base, &hold).ok_or_else(Error::storage)
        })?
        .ok_or_else(Error::storage)?;
        if original.owner != scan.binding.route_owner_id {
            return Err(Error::forbidden());
        }
        if original.rejected {
            return Ok(None);
        }
        if let Some((candidate, call)) = original.delivered {
            (candidate, Some(call))
        } else {
            // Never narrow a held original to the last surviving route.
            if original.reason != "routed" {
                return Ok(None);
            }
            let [candidate]: [Candidate; 1] = original
                .candidates
                .try_into()
                .map_err(|_| Error::storage())?;
            (candidate, None)
        }
    };
    let s: Snapshot =
        serde_json::from_value(candidate.source.clone()).map_err(|_| Error::storage())?;
    if s.ingress != scan.ingress {
        return Ok(None);
    }
    current(c, &scan.worker, &s.ingress, &s.binding)?;
    if s.binding != scan.binding || s.since > r.call.created_at {
        return Err(Error::forbidden());
    }
    Ok(Some(Admission {
        hold,
        candidate,
        existing,
    }))
}

pub(super) fn delivered(
    c: &Connection,
    store: &Store,
    scan: &ProviderVoiceScan,
    a: &Admission,
    call: &str,
    provider_id: &str,
    batch: &mut journal::incoming::Batch,
) -> Result<()> {
    let actor = actor_from_connection(c, &scan.ingress.policy.route_credential_id)?;
    if actor.identity_id != scan.binding.route_owner_id
        || actor.credential_id != scan.ingress.policy.route_credential_id
    {
        return Err(Error::forbidden());
    }
    let operation = format!("icvoice_{}", hex::encode(Sha256::digest(a.hold.as_bytes())));
    let intent = contacts::encoded(
        &json!({"contact_id":a.hold,"candidate_id":a.candidate.view.id,"expected_revision":0}),
    )?;
    {
        let tenant = journal::incoming::with_contacts(c, |base| {
            batch
                .contacts
                .hold(base, &a.hold)
                .map(|h| h.tenant)
                .ok_or_else(Error::storage)
        })?
        .ok_or_else(Error::storage)?;
        if contacts::replay(
            c,
            &actor,
            &tenant,
            &operation,
            "incoming-contact.voice-auto",
            &intent,
        )? {
            return Err(conflict());
        }
    }
    bind(
        c,
        store,
        a,
        call,
        &actor,
        &operation,
        "incoming-contact.voice-auto",
        &intent,
        &request(scan, provider_id).session_id,
        batch,
    )
    .map(drop)
}
#[allow(clippy::too_many_arguments)]
pub(super) fn bind(
    c: &Connection,
    store: &Store,
    a: &Admission,
    call: &str,
    actor: &crate::Actor,
    operation: &str,
    kind: &str,
    intent: &str,
    session_id: &str,
    batch: &mut journal::incoming::Batch,
) -> Result<IncomingContact> {
    journal::incoming::with_contacts(c, |base| {
        batch.contacts.decide(
            base,
            &a.hold,
            actor,
            operation,
            kind,
            intent,
            Some((&a.candidate, call, session_id)),
            crate::now(),
            store.limits().operation_receipts,
        )
    })?
    .ok_or_else(Error::forbidden)
}
