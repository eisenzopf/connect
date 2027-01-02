//! Recording the result of an already issued handoff conveys no new media grant.
//! Read the immutable preparation and the confirmed offer, never a SQL projection.
use super::*;

#[derive(Deserialize)]
struct Leg<'a> {
    connection_id: &'a str,
    runtime_connection_id: &'a str,
    participant_id: &'a str,
    membership_epoch: u64,
    generation: u64,
    endpoint_id: &'a str,
    credential_id: &'a str,
    key_id: &'a str,
    device_id: &'a str,
}

pub(in crate::transitions) fn confirms_handoff_leg(
    c: &Connection,
    basis: &native_control::Admission,
    request: &TransitionRequest,
    runtime: &str,
    source: &Value,
    leaving: bool,
) -> Result<bool> {
    // Core confirmed the switch, so every leg was there for it. One that ended
    // since, by leaving, a revocation or a lost connection, can't undo it.
    if crate::peer_authority::is_phone(source) {
        return Ok(basis.runtime == runtime
            && basis.expected == request.expected_revision
            && !leaving
            && (Store::recorded_sip_live(c, source, runtime)?
                || Store::recorded_sip_departure(c, source, runtime)?));
    }
    let leg = Leg::deserialize(source).map_err(err)?;
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    if !owner.current()
        || basis.runtime != runtime
        || basis.expected != request.expected_revision
        || basis
            .connections
            .get(leg.connection_id)
            .is_some_and(|g| *g != leg.generation)
        || crate::runtime_membership::topology::withdrawn(
            &owner,
            leg.connection_id,
            leg.generation,
        )?
    {
        return Ok(false);
    }
    // The Session owner holds an ordinary public leg, which was never prepared.
    // Somebody who is being removed loses it first, and it ends a moment later.
    // In this order of asking, no moment in between is missed.
    let member = (leg.participant_id, leg.membership_epoch);
    if crate::peer_authority::held_port_was_ready(
        c,
        &request.session_id,
        leg.connection_id,
        leg.runtime_connection_id,
        leg.generation,
        member,
    )? || crate::peer_authority::held_port_ended(
        c,
        &request.session_id,
        leg.connection_id,
        leg.runtime_connection_id,
    )? {
        let same = basis
            .members
            .get(leg.participant_id)
            .is_none_or(|(_, epoch)| *epoch == leg.membership_epoch);
        return Ok(owner.current() && same);
    }
    if crate::peer_authority::held_port_live(
        c,
        &request.session_id,
        leg.connection_id,
        leg.runtime_connection_id,
        leg.generation,
        member,
    )?
    .is_some()
    {
        return Ok(false);
    }
    let Some(prepared) = crate::connection_control::preparation::get(c, leg.connection_id)? else {
        return Ok(false);
    };
    let v = &prepared.value;
    if prepared.tenant != basis.tenant
        || prepared.runtime_connection_id != leg.runtime_connection_id
        || prepared.endpoint != leg.endpoint_id
        || v.connection_id != leg.connection_id
        || v.session_id != request.session_id
        || v.conversation_id != request.conversation_id
        || v.generation != leg.generation
        || v.participant_id != leg.participant_id
        || v.membership_epoch != leg.membership_epoch
        || v.endpoint_id != leg.endpoint_id
        || basis
            .members
            .get(leg.participant_id)
            .is_some_and(|(id, epoch)| id != &prepared.owner || *epoch != leg.membership_epoch)
    {
        return Ok(false);
    }
    let index = commands(&owner).ok_or_else(Error::storage)?;
    crate::authority_facts::used_process_state();
    // Same lock order as credential publication. Never clone the whole stream
    // snapshot or scan unrelated Sessions while confirming one selected leg.
    let entries = index.entries.read().map_err(err)?;
    let Some(media) = entries.media.get(leg.connection_id) else {
        return Ok(false);
    };
    let Some(cmd) = entries.records.get(&media.parent) else {
        return Ok(false);
    };
    let a = &cmd.base;
    if a.issuer != prepared.owner
        || a.tenant != prepared.tenant
        || a.operation != prepared.operation_id
        || a.session != v.session_id
        || a.conversation != v.conversation_id
        || !matches!(&a.source, Source::Offer {preparation, ..} if preparation == &prepared.record)
    {
        return Ok(false);
    }
    let rotations = index.rotations.read().map_err(err)?;
    let binding = rotations.settled(&media.parent)?;
    Ok(owner.current() && leg.confirms(cmd, media, binding, runtime, true))
}

pub(crate) struct VerifiedLeg {
    pub identity: String,
    pub credential: String,
    pub offer: String,
    pub expires: i64,
}

/// Resolve the captured incarnation before applying current authority.
/// A superseded credential may identify the original but cannot grant access.
pub(crate) fn consultation_leg(
    c: &Connection,
    runtime: &str,
    session: &str,
    conversation: &str,
    connection: &str,
    core: &str,
    appearance: (&str, u64),
    generation: u64,
    endpoint: &str,
    device: &str,
    key: &str,
    original: &str,
) -> Result<VerifiedLeg> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let prepared =
        crate::connection_control::preparation::get(c, connection)?.ok_or_else(Error::forbidden)?;
    let v = &prepared.value;
    if prepared.runtime_connection_id != core
        || prepared.endpoint != endpoint
        || v.connection_id != connection
        || v.session_id != session
        || v.conversation_id != conversation
        || v.participant_id != appearance.0
        || v.membership_epoch != appearance.1
        || v.generation != generation
        || v.endpoint_id != endpoint
        || crate::runtime_membership::topology::withdrawn(&owner, connection, generation)?
    {
        return Err(Error::forbidden());
    }
    let index = commands(&owner).ok_or_else(Error::forbidden)?;
    crate::authority_facts::used_process_state();
    let entries = index.entries.read().map_err(err)?;
    let media = entries.media.get(connection).ok_or_else(Error::forbidden)?;
    let command = entries
        .records
        .get(&media.parent)
        .ok_or_else(Error::forbidden)?;
    let a = &command.base;
    if a.issuer != prepared.owner
        || a.tenant != prepared.tenant
        || a.operation != prepared.operation_id
        || a.session != session
        || a.conversation != conversation
        || !matches!(&a.source,Source::Offer{preparation,..} if preparation==&prepared.record)
    {
        return Err(Error::forbidden());
    }
    let rotations = index.rotations.read().map_err(err)?;
    let binding = rotations.settled(&media.parent)?;
    if original != a.credential && !rotations.attributed(&media.parent, original) {
        return Err(Error::forbidden());
    }
    let credential = binding.map_or(a.credential.as_str(), |v| v.credential_id.as_str());
    let leg = Leg {
        connection_id: connection,
        runtime_connection_id: core,
        participant_id: appearance.0,
        membership_epoch: appearance.1,
        generation,
        endpoint_id: endpoint,
        credential_id: credential,
        key_id: key,
        device_id: device,
    };
    if !owner.current() || !leg.confirms(command, media, binding, runtime, false) {
        return Err(Error::forbidden());
    }
    Ok(VerifiedLeg {
        identity: a.issuer.clone(),
        credential: credential.into(),
        offer: media.parent.clone(),
        expires: binding.map_or(a.source_expires, |current| current.source_expires_at),
    })
}

impl Leg<'_> {
    fn confirms(
        &self,
        cmd: &Command,
        media: &Media,
        binding: Option<&epochs::Epoch>,
        runtime: &str,
        may_have_ended: bool,
    ) -> bool {
        let a = &cmd.base;
        let Source::Offer { endpoint, core, .. } = &a.source else {
            return false;
        };
        let (Some(dispatch), [effect]) = (&cmd.dispatch, cmd.record.effects.as_slice()) else {
            return false;
        };
        if cmd.record.record_id != media.parent
            || cmd.record.state != OperationState::Completed
            || cmd.record.cancel_requested
            || dispatch.runtime != runtime
            || dispatch.effect != effect.id
            || effect.correlation_key != media.parent
            || effect.state != EffectState::Confirmed
            || a.runtime != runtime
            || a.connection != self.connection_id
            || a.participant != self.participant_id
            || a.epoch != self.membership_epoch
            || a.generation != self.generation
            || core != self.runtime_connection_id
            || endpoint != self.endpoint_id
            || a.device != self.device_id
            || a.key != self.key_id
        {
            return false;
        }
        let attributed = match binding {
            Some(b) => {
                b.state == "applied"
                    && b.parent_record_id == media.parent
                    && b.runtime_epoch == runtime
                    && b.device_id == self.device_id
                    && b.key_id == self.key_id
                    && b.credential_id == self.credential_id
            }
            None => a.credential == self.credential_id,
        };
        if !attributed {
            return false;
        }
        if cmd.retired {
            // The port can end between the switch and its receipt. Only its
            // own one-step tombstone can witness that race.
            return may_have_ended
                && self.generation.checked_add(1) == Some(media.generation)
                && media.state == "retired"
                && media.runtime.is_none()
                && media.at.is_none()
                && media.readiness.is_none()
                && media.snapshot.is_none();
        }
        media.generation == self.generation
            && media.runtime.as_deref() == Some(runtime)
            && matches!(media.state.as_str(), "ready" | "active")
            && media.readiness.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{admit, begin, finish, fresh, replay, step};
    use super::*;
    use serde_json::json;

    fn confirmed() -> Index {
        let mut index = fresh();
        replay(&mut index, admit());
        let issue = step(&index, begin(), None);
        replay(&mut index, issue);
        let cmd = index.entries.read().unwrap().records["native-root"].clone();
        let details = json!({"stream_revision":1,"streams":["audio"]});
        let stream = json!({"stream_metadata_revision":1,"stream_metadata_generation":1,
            "stream_metadata":[],"stream_metadata_counter":1});
        let media = Media::ready(&cmd, 0, details.clone(), stream);
        let ack = step(
            &index,
            finish(OperationState::Completed, Some(details)),
            Some(media),
        );
        replay(&mut index, ack);
        index
    }

    fn selection() -> Value {
        json!({"connection_id":"candidate","runtime_connection_id":"core",
            "participant_id":"participant","membership_epoch":4,"generation":1,
            "endpoint_id":"endpoint","credential_id":"credential","key_id":"key",
            "device_id":"device","physical_expires_at":200})
    }

    #[test]
    fn handoff_leg_requires_its_completed_offer_and_exact_current_credential_epoch() {
        let index = confirmed();
        let state = index.entries.read().unwrap();
        let cmd = &state.records["native-root"];
        let media = &state.media["candidate"];
        let source = selection();
        let leg = Leg::deserialize(&source).unwrap();
        assert!(leg.confirms(cmd, media, None, "runtime", false));
        assert!(leg.confirms(cmd, media, None, "runtime", true));
        assert!(!leg.confirms(cmd, media, None, "different-runtime", false));
        for field in [
            "connection_id",
            "runtime_connection_id",
            "participant_id",
            "credential_id",
            "key_id",
            "device_id",
            "endpoint_id",
            "membership_epoch",
            "generation",
        ] {
            let mut changed = source.clone();
            changed[field] = if source[field].is_number() {
                json!(9)
            } else {
                json!("other")
            };
            assert!(
                !Leg::deserialize(&changed)
                    .unwrap()
                    .confirms(cmd, media, None, "runtime", false),
                "{field}"
            );
        }
        let mut crossed = cmd.as_ref().clone();
        crossed.record.effects[0].state = EffectState::Unknown;
        assert!(!leg.confirms(&crossed, media, None, "runtime", false));
        crossed.record.effects[0].state = EffectState::Confirmed;
        crossed.dispatch.as_mut().unwrap().effect = "another-effect".into();
        assert!(!leg.confirms(&crossed, media, None, "runtime", false));
        let mut binding = epochs::Epoch {
            id: "bound".into(),
            parent_record_id: "native-root".into(),
            refresh_id: "refresh".into(),
            runtime_epoch: "runtime".into(),
            epoch: 1,
            previous_credential_id: "credential".into(),
            credential_id: "successor".into(),
            key_id: "key".into(),
            device_id: "device".into(),
            source_expires_at: 200,
            stream_revision: 1,
            snapshot_json: "{}".into(),
            created_at: 110,
            started: true,
            state: "applied",
            observed_at: Some(111),
        };
        assert!(!leg.confirms(cmd, media, Some(&binding), "runtime", false));
        let mut next = source.clone();
        next["credential_id"] = json!("successor");
        let refreshed = Leg::deserialize(&next).unwrap();
        assert!(refreshed.confirms(cmd, media, Some(&binding), "runtime", false));
        binding.state = "uncertain";
        assert!(!refreshed.confirms(cmd, media, Some(&binding), "runtime", false));
    }

    #[test]
    fn handoff_leave_accepts_only_its_own_single_generation_retirement() {
        let mut index = confirmed();
        let cmd = index.entries.read().unwrap().records["native-root"].clone();
        let retire = step(
            &index,
            Change::Retire {
                effect: "effect".into(),
            },
            Some(Media::retired(&cmd, 1)),
        );
        replay(&mut index, retire);
        let state = index.entries.read().unwrap();
        let retired = &state.records["native-root"];
        let media = &state.media["candidate"];
        let source = selection();
        let leg = Leg::deserialize(&source).unwrap();
        assert!(leg.confirms(retired, media, None, "runtime", true));
        assert!(!leg.confirms(retired, media, None, "runtime", false));
        assert!(!leg.confirms(&cmd, media, None, "runtime", true));
        let mut altered = media.as_ref().clone();
        altered.generation += 1;
        assert!(!leg.confirms(retired, &altered, None, "runtime", true));
        altered.generation -= 1;
        altered.parent = "different-offer".into();
        assert!(!leg.confirms(retired, &altered, None, "runtime", true));
        altered.parent = media.parent.clone();
        altered.runtime = Some("runtime".into());
        assert!(!leg.confirms(retired, &altered, None, "runtime", true));
    }
}
