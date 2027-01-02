//! Authenticated discovery is routing data, never remote principal assurance.
use super::*;
use connect_connector_api::{InboundVoiceReceipt, VoiceQuery};
use serde_json::{json, Value};
mod custody;
mod observed;
mod resolution;
pub use resolution::{
    ProviderIncomingVoiceResolution, ProviderIncomingVoiceResolutionCapture,
    ProviderIncomingVoiceResolutionPreparation, ProviderIncomingVoiceResolutionResult,
};
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderVoiceIngressPolicy {
    pub id: String,
    pub conversation_id: String,
    pub policy: ProviderSessionVoicePolicy,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) caller: MemberView,
    pub(super) target: MemberView,
    pub(super) route_owner_id: String,
    pub(super) endpoint: Value,
    assistant: Value,
}
pub struct ProviderVoiceScan {
    worker: Arc<ProviderSessionVoiceWorker>,
    owner: Arc<InstallationOwnership>,
    ingress: ProviderVoiceIngressPolicy,
    binding: Binding,
    since: i64,
    scanned_until: i64,
    read_from: i64,
    scan_until: i64,
    advance_to: i64,
    present: bool,
    expires: i64,
}
/// How far one read of a round may reach.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ProviderVoiceReach {
    /// Longest span past the cursor, in milliseconds. A round whose provider
    /// answer could not be completed is tried again with half of it.
    pub span_ms: i64,
    /// The operator's round and the round at start also read
    /// [`PROVIDER_VOICE_LOOK_BACK_MS`] before the saved cursor.
    pub look_back: bool,
}
impl ProviderVoiceReach {
    pub const PRESENT: Self = Self {
        span_ms: i64::MAX,
        look_back: false,
    };
    pub const OPERATOR: Self = Self {
        span_ms: i64::MAX,
        look_back: true,
    };
}
/// The cursor stays this far behind the present, so a call the provider
/// lists late is still inside every later read until it is this old.
pub const PROVIDER_VOICE_LAG_MS: i64 = 60_000;
/// What an operator's round reads again before the saved cursor.
pub const PROVIDER_VOICE_LOOK_BACK_MS: i64 = 3_600_000;
/// A round that imported nothing saves its cursor only when it is this far
/// ahead of the saved one, so a restart never reads more than this again.
pub const PROVIDER_VOICE_SAVE_SPAN_MS: i64 = 86_400_000;
/// One round holds at most this much. It is recorded in journal groups of
/// at most 128 receipts and 1 MiB each.
const ROUND_RECEIPTS: usize = 16_384;
const ROUND_BYTES: usize = 16 * 1024 * 1024;
// Each new call takes two facts of its group (invitation and import).
const GROUP_RECEIPTS: usize = connect_durable::session_journal::MAX_FACTS / 2;
const GROUP_BYTES: usize = 1024 * 1024;
pub struct ProviderVoiceScanCapture {
    scan: ProviderVoiceScan,
    receipts: Vec<InboundVoiceReceipt>,
}
pub struct ProviderVoiceImport {
    pub calls: Vec<ProviderSessionVoiceOrigin>,
    pub imported: usize,
    pub scanned_until: i64,
    /// False when the read was shortened and the round has more to read.
    pub present: bool,
}
macro_rules! redacted {($($t:ty),*) => {$(impl std::fmt::Debug for $t {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {f.write_str(concat!(stringify!($t),"(redacted)"))}})*};}
redacted!(
    ProviderVoiceIngressPolicy,
    ProviderVoiceScan,
    ProviderVoiceScanCapture,
    ProviderVoiceImport
);
impl ProviderVoiceScan {
    pub fn current(&self) -> bool {
        self.owner.current() && self.worker.current() && crate::now() < self.expires
    }
    pub fn expires_at(&self) -> i64 {
        self.expires
    }
    pub fn query(&self) -> Result<VoiceQuery> {
        if !self.current() {
            return Err(Error::forbidden());
        }
        Ok(VoiceQuery {
            assistant_id: self.ingress.policy.assistant_id.clone(),
            phone_number_id: self.ingress.policy.phone_number_id.clone(),
            since: self.since,
            scanned_until: self.read_from,
            scan_until: self.scan_until,
        })
    }
    /// The whole answer of one read. It is recorded in journal groups,
    /// oldest calls first, and the cursor moves only with the last group.
    pub fn capture(
        self,
        mut receipts: Vec<InboundVoiceReceipt>,
    ) -> Result<ProviderVoiceScanCapture> {
        validate_within(&receipts, &self.ingress.policy, ROUND_RECEIPTS, ROUND_BYTES)?;
        receipts.sort_by(|a, b| {
            (a.call.created_at, &a.call.provider_id).cmp(&(b.call.created_at, &b.call.provider_id))
        });
        Ok(ProviderVoiceScanCapture {
            scan: self,
            receipts,
        })
    }
}
fn now_ms() -> i64 {
    #[cfg(test)]
    if let Some(second) = crate::test_clock::current() {
        return second.saturating_mul(1000);
    }
    chrono::Utc::now().timestamp_millis()
}
fn encoded_bytes(receipt: &InboundVoiceReceipt) -> usize {
    receipt.call.provider_id.len()
        + receipt.call.assistant_id.len()
        + receipt.call.phone_number_id.len()
        + receipt.call.caller.len()
        + receipt.event_id.len()
        + receipt.call.control_url.as_ref().map_or(0, String::len)
        + receipt.call.ended_reason.as_ref().map_or(0, String::len)
        + 128
}
/// The budget of one journal group; a resolution reads one call under it.
fn validate_batch(
    receipts: &[InboundVoiceReceipt],
    policy: &ProviderSessionVoicePolicy,
) -> Result<()> {
    validate_within(receipts, policy, 256, GROUP_BYTES)
}
fn validate_within(
    receipts: &[InboundVoiceReceipt],
    policy: &ProviderSessionVoicePolicy,
    count: usize,
    budget: usize,
) -> Result<()> {
    if receipts.len() > count {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming provider batch exceeds its bounded receipt budget",
        ));
    }
    let mut bytes = 0usize;
    for receipt in receipts {
        validate(receipt, policy)?;
        bytes = bytes.saturating_add(encoded_bytes(receipt));
    }
    if bytes > budget {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming provider batch exceeds its encoded budget",
        ));
    }
    Ok(())
}
/// Journal groups of one round, each inside the budget of one group.
fn groups(receipts: &[InboundVoiceReceipt]) -> Vec<&[InboundVoiceReceipt]> {
    let mut out = Vec::new();
    let (mut start, mut bytes) = (0, 0usize);
    for (index, receipt) in receipts.iter().enumerate() {
        let next = encoded_bytes(receipt);
        if index > start && (index - start == GROUP_RECEIPTS || bytes + next > GROUP_BYTES) {
            out.push(&receipts[start..index]);
            (start, bytes) = (index, 0);
        }
        bytes += next;
    }
    out.push(&receipts[start..]);
    out
}
fn text(v: &str, max: usize) -> bool {
    !v.is_empty() && v.len() <= max && !v.chars().any(char::is_control)
}
fn validate(receipt: &InboundVoiceReceipt, p: &ProviderSessionVoicePolicy) -> Result<()> {
    let r = &receipt.call;
    if !text(&r.provider_id, 256)
        || !text(&receipt.event_id, 256)
        || !text(&r.caller, 32)
        || r.assistant_id != p.assistant_id
        || r.phone_number_id != p.phone_number_id
        || r.created_at < 0
        || lifecycle::normalized(&r.state) != Some(receipt.state)
        || !matches!(
            receipt.verification,
            Verification::AuthenticatedResponse
                | Verification::Reconciliation
                | Verification::VerifiedCallback
        )
        || r.control_url.as_ref().is_some_and(|v| !text(v, 4096))
        || r.ended_reason
            .as_ref()
            .is_some_and(|v| v.len() > 256 || v.chars().any(char::is_control))
    {
        return Err(invalid());
    }
    Ok(())
}
pub(super) fn endpoint(c: &Connection, id: &str) -> Result<Value> {
    if let Some(e) = crate::connection_control::preparation::endpoint(c, id)? {
        return Ok(
            json!({"id":e.id,"identity_id":e.device.identity,"tenant_id":e.device.tenant,
            "revision":e.revision,"device_id":e.device.spec.id,"device_kind":e.device.spec.kind,
            "device_platform":e.device.spec.platform,"transport":e.transport.as_str(),"address":e.address,
            "capabilities":e.capabilities,"verification":"verified","secret_ref":e.secret_ref,"route_owner_id":e.route_owner}),
        );
    }
    let raw:String=c.query_row("SELECT json_object('id',e.id,'identity_id',e.identity_id,'tenant_id',e.tenant_id,'revision',e.revision,'device_id',e.device_id,'device_kind',d.kind,'device_platform',d.platform,'transport',e.transport,'address',e.address,'capabilities',json(e.capabilities_json),'verification',e.verification_state,'secret_ref',e.secret_ref,'route_owner_id',e.route_owner_id) FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.revoked=0 WHERE e.id=?1",[id],|r|r.get(0)).map_err(|_|Error::forbidden())?;
    serde_json::from_str(&raw).map_err(|_| Error::storage())
}
fn binding(c: &Connection, p: &ProviderVoiceIngressPolicy) -> Result<Binding> {
    id(&p.id)?;
    id(&p.conversation_id)?;
    let (ai, phone) = ownership::binding(c, &p.policy)?;
    let actor = actor_from_connection(c, &p.policy.assistant_credential_id)?;
    let room = crate::conversations::authorized_conversation(c, &actor, &p.conversation_id)?;
    if room.closed {
        return Err(Error::forbidden());
    }
    let caller = crate::audience::member(c, &ai, &p.conversation_id, true)?;
    let target = crate::audience::member(c, &phone, &p.conversation_id, true)?;
    if caller.role == "observer"
        || target.role == "observer"
        || caller.identity_id == target.identity_id
    {
        return Err(Error::forbidden());
    }
    for key in [
        &p.policy.assistant_credential_id,
        &p.policy.endpoint_credential_id,
        &p.policy.route_credential_id,
    ] {
        let actor = actor_from_connection(c, key)?;
        if !actor.permits_recipient(&ai) || !actor.permits_recipient(&phone) {
            return Err(Error::forbidden());
        }
    }
    let route = actor_from_connection(c, &p.policy.route_credential_id)?;
    Ok(Binding {
        caller,
        target,
        route_owner_id: route.identity_id,
        endpoint: endpoint(c, &p.policy.endpoint_id)?,
        assistant: endpoint(c, &p.policy.assistant_endpoint_id)?,
    })
}
fn scope_set(
    c: &Connection,
    p: &ProviderVoiceIngressPolicy,
    b: &Binding,
    mode: crate::AuthorityMode,
) -> Result<Vec<AuthorityScope>> {
    let mut scopes = crate::authority_admission::conversation_scopes(c, &p.conversation_id, mode)?;
    scopes.push(AuthorityScope::identity(&b.route_owner_id, mode)?);
    Ok(scopes)
}
fn current(
    c: &Connection,
    role: &ProviderSessionVoiceWorker,
    p: &ProviderVoiceIngressPolicy,
    b: &Binding,
) -> Result<()> {
    if binding(c, p)? != *b {
        return Err(Error::forbidden());
    }
    journal::routes::current(c, p, b, &role.id)?
        .map(drop)
        .ok_or_else(Error::forbidden)
}
impl ProviderVoiceScan {
    /// The Session of this incoming call, with each of its two people.
    fn people(&self, receipt: &InboundVoiceReceipt) -> [(String, String); 2] {
        let session = request(self, &receipt.call.provider_id).session_id;
        [&self.binding.caller, &self.binding.target]
            .map(|member| (session.clone(), member.participant_id.clone()))
    }
}

fn request(scan: &ProviderVoiceScan, provider: &str) -> session_control::Request {
    let key = hex::encode(Sha256::digest(format!(
        "{}\0{}\0{}\0{}\0{}",
        scan.ingress.id,
        scan.ingress.policy.provider,
        scan.ingress.policy.route_reference,
        scan.binding.route_owner_id,
        provider
    )));
    session_control::Request {
        operation_id: format!("pinvite_{key}"),
        conversation_id: scan.ingress.conversation_id.clone(),
        session_id: format!("pinsession_{key}"),
        by_participant: Some(scan.binding.caller.participant_id.clone()),
        expected_revision: None,
        action: session_control::Action::Invite {
            participants: vec![scan.binding.target.participant_id.clone()],
            medium: "voice".into(),
            intent: "incoming-call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    }
}

/// The second append has one addressed import and one private decision per
/// distinct automatic invitation. Its cursor rides on the first import. Check
/// this group before committing custody or releasing any Session command.
#[derive(Default)]
struct ImportBudget {
    shared_bytes: Option<usize>,
    bytes: usize,
}

impl ImportBudget {
    fn reserve(
        &mut self,
        count: usize,
        scan: &ProviderVoiceScan,
        receipt: &InboundVoiceReceipt,
        admission: &custody::Admission,
        installation: &str,
        runtime: &str,
    ) -> Result<()> {
        use connect_durable::session_journal::{MAX_BATCH_BYTES, MAX_DELIVERIES, MAX_FACTS};
        let full = || {
            Error::new(
                "capacity-exceeded",
                "Incoming voice imports exceed journal capacity",
            )
        };
        // This initial invitation addresses the caller and one target. Only
        // the import has deliveries. Repeated observations reuse the pair.
        let audience = [&scan.binding.caller, &scan.binding.target];
        if count > MAX_FACTS / 2 || count > MAX_DELIVERIES / audience.len() {
            return Err(full());
        }
        let encoded = |result: serde_json::Result<Vec<u8>>| {
            result
                .map(|bytes| bytes.len())
                .map_err(|_| Error::storage())
        };
        let common = if let Some(bytes) = self.shared_bytes {
            bytes
        } else {
            // The complete binding bounds the two endpoint projections plus
            // caller and target. Their audience copies are separate. Include
            // both sealed envelopes and the duplicated decision references.
            let bytes = encoded(serde_json::to_vec(&(
                &scan.ingress,
                &scan.binding,
                audience,
                &scan.ingress.policy.assistant_credential_id,
                &scan.ingress.policy.route_credential_id,
                &scan.binding.route_owner_id,
                &scan.binding.endpoint["tenant_id"],
                &scan.ingress.id,
                installation,
                installation,
                runtime,
            )))?;
            self.shared_bytes = Some(bytes);
            bytes
        };
        let r = &receipt.call;
        let invite = request(scan, &r.provider_id);
        let intent = serde_json::to_string(&json!({
            "contact_id": admission.hold,
            "candidate_id": admission.candidate.view.id,
            "expected_revision": 0,
        }))
        .map_err(|_| Error::storage())?;
        // Count the escaped bytes. The provider ID appears in the answer,
        // its observation and the private decision. The intent is nested JSON.
        let variable = encoded(serde_json::to_vec(&(
            &invite,
            &invite.session_id,
            [&r.provider_id; 3],
            &r.control_url,
            &r.ended_reason,
            &receipt.event_id,
            receipt.state,
            receipt.verification,
            &admission.hold,
            &admission.candidate.view.id,
            &intent,
            (count == 1).then_some((&scan.ingress.id, scan.scanned_until, scan.scan_until)),
        )))?;
        // Allow 1 KiB for JSON labels and tags, 512 bytes for numeric fields
        // and the predecessor hash, and 512 for generated SHA-256 identifiers.
        // Each fact also pays the nonce/tag, mutation name and Fact::append_bytes
        // framing. All potentially long strings above use the wire encoder.
        const METADATA: usize = 1024 + 512 + 512 + 2 * (28 + 80 + 160);
        self.bytes = self
            .bytes
            .saturating_add(common)
            .saturating_add(variable)
            .saturating_add(METADATA + 32 * audience.len());
        if self.bytes > MAX_BATCH_BYTES {
            return Err(full());
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Store {
    /// Test only: a route as it is after `ms` of quiet time.
    pub fn rewind_provider_voice_route_for_test(&self, id: &str, ms: i64) -> Result<()> {
        let c = self.connection()?;
        journal::test_route_rewind(&c, id, ms)
    }
    /// Test only: the cursor in memory and the saved cursor.
    pub fn provider_voice_route_cursors_for_test(&self, id: &str) -> Result<(i64, i64)> {
        let c = self.connection()?;
        journal::test_route_cursors(&c, id)
    }
}
impl Store {
    pub fn configure_provider_voice_ingress(
        &self,
        role: &Arc<ProviderSessionVoiceWorker>,
        p: ProviderVoiceIngressPolicy,
    ) -> Result<()> {
        role.require(self)?;
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let b = binding(&c, &p)?;
                scope_set(&c, &p, &b, crate::AuthorityMode::Read)
            },
        )?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        role.require(self)?;
        let b = binding(&tx, &p)?;
        if !self.authority_covers(&held, &scope_set(&tx, &p, &b, crate::AuthorityMode::Read)?) {
            return Err(Error::forbidden());
        }
        if journal::installed(&tx).is_none() {
            return Err(Error::forbidden());
        }
        journal::routes::configure(self, tx, role, p, b)
    }
    pub fn begin_provider_voice_scan(
        &self,
        role: &Arc<ProviderSessionVoiceWorker>,
        p: &ProviderVoiceIngressPolicy,
        manifest: &Manifest,
    ) -> Result<ProviderVoiceScan> {
        self.begin_provider_voice_scan_within(role, p, manifest, ProviderVoiceReach::PRESENT)
    }
    /// One read of a round. Its upper bound is the present, or the cursor
    /// plus the given span. The cursor it may reach stays
    /// [`PROVIDER_VOICE_LAG_MS`] behind the present.
    pub fn begin_provider_voice_scan_within(
        &self,
        role: &Arc<ProviderSessionVoiceWorker>,
        p: &ProviderVoiceIngressPolicy,
        manifest: &Manifest,
        reach: ProviderVoiceReach,
    ) -> Result<ProviderVoiceScan> {
        if reach.span_ms < 1000 {
            return Err(invalid());
        }
        role.require(self)?;
        self.require_provider_account()?;
        role.before_dispatch()?;
        manifest.validate().map_err(|_| invalid())?;
        if manifest.name != p.policy.provider
            || manifest.address != connect_connector_api::AddressKind::E164Pair
            || !manifest
                .operations
                .contains(&ConnectorOperation::VoiceDiscover)
        {
            return Err(Error::new(
                "unsupported-connector-operation",
                "Incoming discovery is not declared",
            ));
        }
        let c = self.connection()?;
        let b = binding(&c, p)?;
        let (since, scanned) =
            journal::routes::current(&c, p, &b, &role.id)?.ok_or_else(Error::forbidden)?;
        let now = now_ms();
        let upper = now.min(scanned.saturating_add(reach.span_ms)).max(scanned);
        let advance_to = upper
            .min(now.saturating_sub(PROVIDER_VOICE_LAG_MS))
            .max(scanned);
        let read_from = if reach.look_back {
            journal::routes::saved(&c, p)?
                .ok_or_else(Error::forbidden)?
                .saturating_sub(PROVIDER_VOICE_LOOK_BACK_MS)
                .max(since.saturating_mul(1000))
                .min(scanned)
        } else {
            scanned
        };
        let mut expires = crate::now() + i64::from(p.policy.timeout_seconds);
        for credential in [
            &p.policy.assistant_credential_id,
            &p.policy.endpoint_credential_id,
            &p.policy.route_credential_id,
        ] {
            expires = expires.min(actor_from_connection(&c, credential)?.expires_at);
        }
        Ok(ProviderVoiceScan {
            worker: role.clone(),
            owner: self.require_runtime_owner()?,
            ingress: p.clone(),
            binding: b,
            since,
            scanned_until: scanned,
            read_from,
            scan_until: upper,
            advance_to,
            present: upper >= now,
            expires,
        })
    }
    /// Record authenticated contact custody before asking the Session owner
    /// to issue a deterministic invitation. On replay the same original joins
    /// the same receipt. Only an admitted invitation can advance the cursor.
    pub fn record_provider_voice_scan(
        &self,
        captured: &ProviderVoiceScanCapture,
    ) -> Result<ProviderVoiceImport> {
        let groups = groups(&captured.receipts);
        let last = groups.len() - 1;
        let mut result = ProviderVoiceImport {
            calls: vec![],
            imported: 0,
            scanned_until: captured.scan.scanned_until,
            present: captured.scan.present,
        };
        for (index, receipts) in groups.into_iter().enumerate() {
            // The cursor moves only with the last group, so it never passes
            // a call of this answer that is not recorded yet.
            let group = self.project_voice_scan(&captured.scan, receipts, true, index == last)?;
            result.imported += group.imported;
            result.scanned_until = group.scanned_until;
            for origin in group.calls {
                if !result.calls.iter().any(|o| o.id() == origin.id()) {
                    result.calls.push(origin);
                }
            }
        }
        Ok(result)
    }
    fn project_voice_scan(
        &self,
        scan: &ProviderVoiceScan,
        receipts: &[InboundVoiceReceipt],
        issue: bool,
        last: bool,
    ) -> Result<ProviderVoiceImport> {
        self.require_provider_account()?;
        scan.worker.require(self)?;
        // Resolve before taking the Store connection. Installation identity
        // is immutable and may need its first read on this handle.
        let installation = if issue && !receipts.is_empty() {
            self.installation_id()?
        } else {
            String::new()
        };
        // The invitation comes first and opens the Session. Only then can
        // somebody in it have a role, and only then is the call saved.
        let _roles = if issue {
            None
        } else {
            self.provider_calls(
                receipts
                    .iter()
                    .flat_map(|receipt| scan.people(receipt))
                    .collect(),
            )?
        };
        let held = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                custody::scopes(&c, scan, receipts)
            },
        )?;
        let mut c = self.connection_with_authority(&held)?;
        if receipts.is_empty() && last {
            // An answer without a call has nothing to save. Decide that with
            // reads alone and move the cursor in memory, so that a round
            // beside running calls takes no write lock. Only a cursor that
            // must be saved goes on to the transaction, which checks again.
            scan.worker.require(self)?;
            current(&c, &scan.worker, &scan.ingress, &scan.binding)?;
            if !self.authority_covers(&held, &custody::scopes(&c, scan, receipts)?) {
                return Err(Error::forbidden());
            }
            let (_, cursor) =
                journal::routes::current(&c, &scan.ingress, &scan.binding, &scan.worker.id)?
                    .ok_or_else(Error::forbidden)?;
            if cursor != scan.scanned_until {
                return Err(conflict());
            }
            let reached =
                match journal::routes::Cursor::advance(&scan.ingress.id, cursor, scan.advance_to) {
                    Some(advance) => journal::routes::reached(self, &advance, || scan.current())?,
                    None => scan.current() || return Err(Error::forbidden()),
                };
            if reached {
                return Ok(ProviderVoiceImport {
                    calls: vec![],
                    imported: 0,
                    scanned_until: scan.advance_to,
                    present: scan.present,
                });
            }
        }
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        scan.worker.require(self)?;
        current(&tx, &scan.worker, &scan.ingress, &scan.binding)?;
        if !self.authority_covers(&held, &custody::scopes(&tx, scan, receipts)?) {
            return Err(Error::forbidden());
        }
        let (_, cursor) =
            journal::routes::current(&tx, &scan.ingress, &scan.binding, &scan.worker.id)?
                .ok_or_else(Error::forbidden)?;
        if cursor != scan.scanned_until {
            return Err(conflict());
        }
        let target = if last { scan.advance_to } else { cursor };
        let advance = journal::routes::Cursor::advance(&scan.ingress.id, cursor, target);
        let mut batch = journal::incoming::Batch::new(&tx, advance)?;
        let mut calls = vec![];
        let mut invitations = std::collections::BTreeSet::new();
        let mut budget = ImportBudget::default();
        let (retained, active) = batch.counts()?;
        let mut needed = 0u64;
        let mut imported = 0;
        for receipt in receipts {
            validate(receipt, &scan.ingress.policy)?;
            let r = &receipt.call;
            if r.created_at < scan.since
                || r.created_at.saturating_mul(1000) > scan.scan_until
                || scan.binding.endpoint.get("address").and_then(Value::as_str)
                    != Some(r.caller.as_str())
            {
                continue;
            }
            let existing = batch.existing(
                &scan.ingress.policy,
                &scan.binding.route_owner_id,
                &r.provider_id,
            )?;
            if existing
                .as_ref()
                .is_some_and(|(_, _, direction)| direction != "inbound")
            {
                return Err(Error::new(
                    "provider-binding-conflict",
                    "Incoming provider resource already has another binding",
                ));
            }
            let Some(admission) = custody::admit(&tx, self, scan, receipt, &mut batch)? else {
                continue;
            };
            let call_id = if let Some((id, ingress, direction)) = existing {
                if admission.existing.as_deref() != Some(id.as_str())
                    || ingress.as_deref() != Some(scan.ingress.id.as_str())
                    || direction != "inbound"
                {
                    return Err(Error::new(
                        "provider-binding-conflict",
                        "Incoming provider resource already has another binding",
                    ));
                }
                id
            } else {
                if admission.existing.is_some() {
                    return Err(Error::storage());
                }
                if issue {
                    if invitations.insert(r.provider_id.clone()) {
                        needed += u64::from(!State::Voice(receipt.state).terminal());
                        if retained.saturating_add(invitations.len() as u64)
                            > self.limits.operation_receipts
                            || active.saturating_add(needed) > self.limits.connections as u64
                        {
                            return Err(Error::new(
                                "capacity-exceeded",
                                "Incoming provider call budget exhausted",
                            ));
                        }
                        budget.reserve(
                            invitations.len(),
                            scan,
                            receipt,
                            &admission,
                            &installation,
                            self.runtime_epoch(),
                        )?;
                    }
                    continue;
                }
                let id = observed::insert(&tx, self, scan, receipt, &mut batch)?;
                custody::delivered(&tx, self, scan, &admission, &id, &r.provider_id, &mut batch)?;
                imported += 1;
                id
            };
            if !calls
                .iter()
                .any(|o: &ProviderSessionVoiceOrigin| o.id() == call_id)
            {
                calls.push(observed::origin(&tx, self, scan, call_id, &batch)?);
            }
        }
        if !invitations.is_empty() {
            // Persist private custody before releasing the authority fences
            // for Session admission. Leave the scan cursor at its old value.
            batch.commit_before_invitations(self, tx, || scan.current())?;
            drop(c);
            drop(held);
            for id in invitations {
                scan.worker.require(self)?;
                if !scan.current() {
                    return Err(Error::forbidden());
                }
                self.run_routed_session_command(
                    &scan.ingress.policy.assistant_credential_id,
                    request(scan, &id),
                )?;
            }
            return self.project_voice_scan(scan, receipts, false, last);
        }
        batch.commit(self, tx, || scan.current())?;
        Ok(ProviderVoiceImport {
            calls,
            imported,
            scanned_until: target,
            present: scan.present,
        })
    }
}
