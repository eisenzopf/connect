use super::*;
use serde_json::Value;
use std::collections::HashSet;
use std::fmt::Write;

impl Seed {
    pub(super) fn validate(&self, owner: PrincipalKey, digest: &[u8; 32]) -> Result<()> {
        let subjects = &self.subjects;
        if subjects.is_empty()
            || subjects.len() > 256
            || !subjects.windows(2).all(|p| p[0] < p[1])
            || subjects.binary_search(&self.issuer).is_err()
            || self.epoch == 0
            || self.epoch > i64::MAX as u64
        {
            return Err(BAD);
        }
        for id in subjects {
            check::id(id, "device subject")?;
        }
        if self.command == Command::ConnectionOffer {
            if self.reserve != Some(1 + subjects.len() as u16)
                || &crate::offer_audience_digest(&self.request, subjects) != digest
            {
                return Err(BAD);
            }
        } else if self.delivery.is_some() || self.reserve.is_some() {
            return Err(BAD);
        }
        if self.target.is_some() != self.delivery.is_some() {
            return Err(BAD);
        }
        if let Some((endpoint, device)) = &self.target {
            check::id(endpoint, "device endpoint")?;
            check::id(device, "device ID")?;
        }
        if let Some(addresses) = &self.delivery {
            if addresses.len() != subjects.len() {
                return Err(BAD);
            }
            let mut principals = HashSet::new();
            let mut participants = HashSet::new();
            for (who, address) in subjects.iter().zip(addresses) {
                check::id(&address.participant, "device participant")?;
                if address.principal <= 0
                    || address.epoch == 0
                    || address.epoch > i64::MAX as u64
                    || !principals.insert(address.principal)
                    || !participants.insert(&address.participant)
                    || (who == &self.issuer
                        && (address.principal != owner.key
                            || address.participant != self.participant
                            || address.epoch != self.epoch))
                {
                    return Err(BAD);
                }
            }
        }
        Ok(())
    }
    pub(super) fn owner(
        &self,
        ids: &crate::IdCodec,
        row: &OperationRecord,
        p: &Projection,
    ) -> Result<Delivery> {
        let kind = match self.command {
            Command::ConnectionOffer => "connection.offer",
            Command::ConnectionEnd => "connection.end",
            Command::ConnectionUpdate => "connection.update",
            Command::StreamSubscribe => "stream.subscribe",
            Command::StreamUnsubscribe => "stream.unsubscribe",
            Command::StreamReconcile => "stream.reconcile",
            Command::CapabilityAdvertise => "capability.advertise",
            _ => return Err(BAD),
        };
        let state = match row.state {
            OperationState::Accepted => "accepted",
            OperationState::Succeeded => "completed",
            OperationState::Unknown => "unknown",
            OperationState::Failed => "failed",
            OperationState::Cancelled => "cancelled",
            _ => return Err(BAD),
        };
        let data: Value = serde_json::from_str(&p.data_json).map_err(|_| BAD)?;
        let source: Value = serde_json::from_str(&p.source_json).map_err(|_| BAD)?;
        let id = ids.encode(row.op);
        let accepted = row.state == OperationState::Accepted;
        let Some(fields) = data.as_object() else {
            return Err(BAD);
        };
        if fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "record_id"
                    | "operation_id"
                    | "session_id"
                    | "connection_id"
                    | "command_type"
                    | "runtime_operation"
                    | "accepted_revision"
                    | "state"
                    | "code"
                    | "offer_subjects"
                    | "control_binding"
                    | "control_memberships"
            )
        }) || (fields.contains_key("control_binding")
            != (accepted && self.command != Command::ConnectionOffer))
            || (fields.contains_key("control_memberships")
                && (!accepted || self.command == Command::ConnectionOffer))
            || data["code"] != serde_json::json!(row.code.map(failure))
        {
            return Err(BAD);
        }

        if p.conversation_id != self.conversation
            || p.recipient != self.issuer
            || p.participant != self.participant
            || p.epoch != self.epoch
            || p.revision != row.revision
            || p.kind
                != if accepted {
                    "operation_accepted"
                } else {
                    "operation_updated"
                }
            || p.event_id != format!("rt-{id}-{}-0", row.revision)
            || data["operation_id"].as_str().map(str::as_bytes) != Some(row.operation_id.as_slice())
            || data["record_id"] != id
            || data["state"] != state
            || data["runtime_operation"] != true
            || data["session_id"] != self.session
            || data["connection_id"] != self.connection
            || data["command_type"] != kind
            || data["accepted_revision"] != row.accepted_revision
            || (accepted && data["offer_subjects"] != serde_json::json!(self.subjects))
            || (!accepted && data.get("offer_subjects").is_some())
            || source
                != serde_json::json!({"kind":"operation-ledger","correlation_id":data["operation_id"]})
        {
            return Err(BAD);
        }
        Ok(Delivery {
            recipient_k: row.owner.key,
            membership_epoch: Some(self.epoch as i64),
            projection: 1,
        })
    }

    pub(super) fn lifetime(
        &self,
        ids: &crate::IdCodec,
        row: &OperationRecord,
        generation: u64,
        revision: u64,
        events: &[(i64, Projection)],
    ) -> Result<Vec<Delivery>> {
        let addresses = self.delivery.as_ref().ok_or(BAD)?;
        let (endpoint, device) = self.target.as_ref().ok_or(BAD)?;
        if addresses.len() != events.len() || addresses.is_empty() {
            return Err(BAD);
        }
        let state = if generation == 1 { "ready" } else { "retired" };
        let stream_revision = if generation == 1 {
            let outcome: Value =
                serde_json::from_slice(row.outcome.as_deref().ok_or(BAD)?).map_err(|_| BAD)?;
            Some(
                outcome["stream_revision"]
                    .as_u64()
                    .filter(|r| (1..=9_007_199_254_740_991).contains(r))
                    .ok_or(BAD)?,
            )
        } else {
            None
        };
        let record = ids.encode(row.op);
        let mut deliveries = Vec::with_capacity(addresses.len());
        let mut common = None;
        for (i, ((k, p), address)) in events.iter().zip(addresses).enumerate() {
            let data: Value = serde_json::from_str(&p.data_json).map_err(|_| BAD)?;
            let source: Value = serde_json::from_str(&p.source_json).map_err(|_| BAD)?;
            let digest = Sha256::new()
                .chain_update(b"connect:offer:delivery:v1\0")
                .chain_update(record.as_bytes())
                .chain_update(state.as_bytes())
                .chain_update((i as u64).to_be_bytes())
                .finalize();
            let mut event = String::from("evt_");
            for b in &digest[..16] {
                write!(event, "{b:02x}").map_err(|_| BAD)?
            }
            let c = &data["connection"];
            if c["stream_revision"] != serde_json::json!(stream_revision)
                || !c["replaces"].is_null()
                || c["device_id"].as_str() != Some(device.as_str())
                || c["endpoint_id"].as_str() != Some(endpoint.as_str())
                || *k != address.principal
                || p.event_id != event
                || p.conversation_id != self.conversation
                || p.recipient != self.subjects[i]
                || p.participant != address.participant
                || p.epoch != address.epoch
                || p.kind != format!("connection_{state}")
                || p.revision != revision
                || source
                    != serde_json::json!({"kind":"connect-native-runtime","correlation_id":self.connection})
                || data["session_id"] != self.session
                || data["connection_id"] != self.connection
                || data["source_kind"] != "session"
                || data["source_id"] != self.session
                || data["participant_id"] != self.participant
                || data["identity_id"] != self.issuer
                || data.get("record_id").is_some()
                || (if *k == row.owner.key {
                    data["operation_id"].as_str().map(str::as_bytes)
                        != Some(row.operation_id.as_slice())
                } else {
                    data.get("operation_id").is_some()
                })
                || c["connection_id"] != self.connection
                || c["session_id"] != self.session
                || c["participant_id"] != self.participant
                || c["membership_epoch"] != self.epoch
                || c["generation"] != generation
                || c["revision"] != revision
                || c["state"] != state
                || common.as_ref().is_some_and(|v| v != c)
            {
                return Err(BAD);
            }
            if common.is_none() {
                common = Some(c.clone());
            }
            deliveries.push(Delivery {
                recipient_k: *k,
                membership_epoch: Some(address.epoch as i64),
                projection: 2,
            });
        }
        deliveries.sort_unstable_by_key(|d| d.recipient_k);
        Ok(deliveries)
    }
}
