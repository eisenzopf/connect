//! Current source planning and original address snapshots. This creates no operation, queue,
//! delivery outcome or media grant. Runtime custody is a separate requirement.
use super::*;
use connect_protocol::{
    membership::{ContentKind, MemberView},
    native_streams::{Command, Intent},
};

pub struct NativeDataProjection {
    pub source: NativeStreamProjection,
    pub message: connect_protocol::native_data::Message,
    /// Fresh addresses before admission; the original frozen snapshots after
    /// admission. Snapshot role/presence fields grant no current delivery right.
    pub recipients: Vec<MemberView>,
    /// Original offered native protocols, not an observed selected engine port.
    pub source_protocols: Vec<String>,
}
impl std::fmt::Debug for NativeDataProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeDataProjection(redacted)")
    }
}
fn denied() -> Error {
    Error::new(
        "unsupported-media-profile",
        "Native data is outside its current source profile",
    )
}
pub(super) fn data_floor(p: &PeerConnectionProjection) -> bool {
    let session = &p.session.session;
    p.endpoint_capabilities.iter().any(|m| m == "data")
        && crate::runtime_membership::data_permitted(
            &session.media,
            session.capabilities_offer.as_ref(),
            &p.accepted_capabilities,
        )
}
fn source(
    c: &Connection,
    intent: &Intent,
    view: &NativeStreamProjection,
    label: &str,
) -> Result<Vec<String>> {
    if intent.command != Command::Data {
        return Err(Error::forbidden());
    }
    let p = &view.connection;
    // Somebody who only listens is a source of nothing, messages included.
    // Admission and the delivery of an admitted message both read this.
    if !connect_protocol::session_control::role_permits_rtp_source(&p.presence_role) {
        return Err(Error::forbidden());
    }
    if !data_floor(p) {
        return Err(denied());
    }
    if intent
        .expected_revision
        .is_some_and(|r| r != view.stream_revision)
    {
        return Err(Error::new(
            "conflict",
            "Native source stream revision conflicts",
        ));
    }
    let streams = p.offer["streams_offered"]
        .as_array()
        .ok_or_else(Error::storage)?;
    let stream = streams
        .iter()
        .find(|s| {
            s["id"] == label
                && s["kind"] == "data"
                && matches!(s["direction"].as_str(), Some("sendonly" | "sendrecv"))
        })
        .ok_or_else(denied)?;
    let declared = p.offer["capabilities"]["data_protocols"]
        .as_array()
        .ok_or_else(denied)?;
    let protocols = stream["codec_preferences"]
        .as_array()
        .ok_or_else(denied)?
        .iter()
        .filter_map(|v| v.as_str())
        .filter(|v| {
            matches!(*v, "text" | "json" | "binary")
                && declared.iter().any(|n| n.as_str() == Some(v))
        })
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if protocols.is_empty() {
        return Err(denied());
    }
    // An original offer may contain rejected streams. Only a real retained
    // readiness observation of this logical label can be a publication source.
    let ready = if let Some(ready) = p
        .session_lifetime
        .data_stream(label, view.stream_revision)?
    {
        ready
    } else if let Some(m) = crate::transitions::native_command::capture(c, &intent.connection_id)? {
        m.generation == p.connection.generation
            && m.parent == view.parent_record_id
            && matches!(m.state.as_str(), "ready" | "active")
            && m.readiness
                .as_ref()
                .and_then(|r| r["streams"].as_array())
                .is_some_and(|s| s.iter().any(|v| v == label))
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM current_native_connections c,json_each(c.readiness_json,'$.streams') stream WHERE c.id=?1 AND c.generation=?2 AND stream.value=?3)",params![intent.connection_id,p.connection.generation,label],|r|r.get(0)).map_err(|_|Error::storage())?
    };
    if !ready {
        return Err(denied());
    }
    Ok(protocols)
}
pub(crate) fn recipients(
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
    view: &NativeStreamProjection,
) -> Result<Vec<MemberView>> {
    let message = connect_protocol::native_data::message(&intent.payload)?;
    source(c, intent, view, &message.label)?;
    data_recipients(c, actor, intent, message.recipients.as_deref())
}

fn data_recipients(
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
    requested: Option<&[String]>,
) -> Result<Vec<MemberView>> {
    if let Some(frozen) = frozen(c, actor, intent)? {
        return Ok(frozen);
    }
    let pids = match requested {
        Some(pids) => pids.to_vec(),
        None => {
            crate::runtime_membership::adapters::ready(
                c,
                &intent.conversation_id,
                &intent.session_id,
            )?;
            let values = crate::runtime_membership::adapters::roster(c, &intent.session_id)?
                .into_iter()
                .map(|m| m.participant)
                .collect::<Vec<_>>();
            if values.len() > 256 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Native data audience exceeds its bounded profile",
                ));
            }
            values
        }
    };
    let mut audience = Vec::with_capacity(pids.len());
    let directory = crate::authority_facts::active_owner(c)
        .map(|owner| owner.session_directories.live(&intent.conversation_id))
        .transpose()?
        .flatten();
    for pid in pids {
        let identity = if let Some(d) = &directory {
            let m = d.resolve(&pid)?;
            if !d.current() || d.closed || !m.member.active || m.member.participant_id != pid {
                return Err(Error::forbidden());
            }
            m.member.identity_id.clone()
        } else {
            let identity:Option<String>=c.query_row("SELECT identity_id FROM participants WHERE conversation_id=?1 AND participant_id=?2 AND active=1",params![intent.conversation_id,pid],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
            identity.ok_or_else(Error::forbidden)?
        };
        let member = crate::audience::member(c, &identity, &intent.conversation_id, true)?;
        let present = crate::runtime_membership::adapters::present(
            c,
            &intent.session_id,
            &member.participant_id,
            member.membership_epoch,
        )?
        .is_some_and(|m| m.identity == identity);
        if !present
            || member.participant_id != pid
            || !actor.permits_recipient(&identity)
            || !crate::audience::visible_to_identity(
                c,
                &identity,
                &intent.conversation_id,
                ContentKind::Session,
                &intent.session_id,
            )?
        {
            return Err(Error::forbidden());
        }
        audience.push(member);
    }
    Ok(audience)
}
/// Historical original address snapshots, never fresh permission. Actual
/// delivery must recheck each current target against these original epochs.
pub(crate) fn frozen(
    c: &Connection,
    actor: &crate::Actor,
    intent: &Intent,
) -> Result<Option<Vec<MemberView>>> {
    if let Some((digest, members)) =
        crate::transitions::native_command::frozen_data(c, actor, &intent.operation_id)?
    {
        if crate::transitions::digest(&serde_json::to_value(intent).map_err(|_| Error::storage())?)?
            .0
            != digest
        {
            return Err(Error::new(
                "conflict",
                "Native data message intent conflicts",
            ));
        }
        if members
            .iter()
            .any(|m| !actor.permits_recipient(&m.identity_id))
        {
            return Err(Error::forbidden());
        }
        return Ok(Some(members));
    }
    let saved:Option<(String,String)>=c.query_row("SELECT d.operation_record_id,o.digest FROM native_data_messages d JOIN operations o ON o.record_id=d.operation_record_id WHERE o.owner_id=?1 AND o.operation_id=?2",params![actor.identity_id,intent.operation_id],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(|_|Error::storage())?;
    let Some((record, hash)) = saved else {
        return Ok(None);
    };
    if crate::transitions::digest(&serde_json::to_value(intent).map_err(|_| Error::storage())?)?.0
        != hash
    {
        return Err(Error::new(
            "conflict",
            "Native data message intent conflicts",
        ));
    }
    let mut q=c.prepare("SELECT member_json FROM native_data_recipients WHERE operation_record_id=?1 ORDER BY participant_id").map_err(|_|Error::storage())?;
    let raw = q
        .query_map([record], |r| r.get::<_, String>(0))
        .map_err(|_| Error::storage())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::storage())?;
    let members = raw
        .into_iter()
        .map(|v| serde_json::from_str::<MemberView>(&v).map_err(|_| Error::storage()))
        .collect::<Result<Vec<_>>>()?;
    if members
        .iter()
        .any(|p| !actor.permits_recipient(&p.identity_id))
    {
        return Err(Error::forbidden());
    }
    Ok(Some(members))
}

impl Store {
    /// Recheck this exact protected native message under its original readers.
    /// Metadata is not a durable publication or a grant to an engine/queue.
    pub fn project_native_data_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeDataProjection> {
        self.project_native_data(credential, proof, false)
    }

    /// A control worker can retry the same exact, side-effect-free projection
    /// when SQL custody is occupied. This never queues on the async worker.
    pub fn try_project_native_data_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<NativeDataProjection> {
        self.project_native_data(credential, proof, true)
    }

    fn project_native_data(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
        nonblocking: bool,
    ) -> Result<NativeDataProjection> {
        let PeerCommand::NativeStream(intent) = &proof.request.command else {
            return Err(Error::forbidden());
        };
        if intent.command != Command::Data {
            return Err(Error::forbidden());
        }
        // Validate and decode the immutable original command outside SQL custody.
        // All current authority checks still inspect the original signed proof.
        intent.validate()?;
        let message = connect_protocol::native_data::message(&intent.payload)?;
        if nonblocking {
            // The physical format check makes no effect. Its short committed
            // read is independent of longer Conversation snapshots, the
            // primary writer and the real-time packet observers.
            let owner = self.runtime_ownership.permit(&self.path)?;
            let mut reader = self.native_data_reader.take(None)?;
            // Bind the reader to this installation's Rust projections: the
            // Session projection and audience checks read them.
            let installed = self.require_runtime_owner()?;
            let _facts = crate::authority_facts::Interval::begin(&reader, Some(&installed));
            let projection =
                self.project_native_data_at(&mut reader, credential, proof, intent, message)?;
            if let Some(owner) = &owner {
                owner.check(&self.path)?;
            }
            Ok(projection)
        } else {
            let mut writer = self.connection()?;
            self.project_native_data_at(&mut writer, credential, proof, intent, message)
        }
    }

    fn project_native_data_at(
        &self,
        c: &mut Connection,
        credential: &str,
        proof: &PeerAuthorityGuard,
        intent: &Intent,
        message: connect_protocol::native_data::Message,
    ) -> Result<NativeDataProjection> {
        let tx = c.transaction().map_err(|_| Error::storage())?;
        self.require_peer_source(&tx, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&tx, credential)?;
        let (view, resources) = super::native_streams::project_validated(
            self,
            &tx,
            &actor,
            &proof.request.device.id,
            &proof.request.key_id,
            intent,
        )?;
        let source_protocols = source(&tx, intent, &view, &message.label)?;
        let recipients = data_recipients(&tx, &actor, intent, message.recipients.as_deref())?;
        let scopes = match super::native_streams::retained_scopes(self, &tx, &actor, intent)? {
            Some(scopes) => scopes,
            None => super::native_streams::projected_scopes(
                self,
                &tx,
                &actor,
                intent,
                &view,
                resources,
                recipients
                    .iter()
                    .map(|member| member.identity_id.clone())
                    .collect(),
            )?,
        };
        if !self.authority_covers(&proof._scopes, &scopes) {
            return Err(Error::forbidden());
        }
        self.require_peer_source(&tx, proof, credential)?;
        Ok(NativeDataProjection {
            source: view,
            message,
            recipients,
            source_protocols,
        })
    }
}
