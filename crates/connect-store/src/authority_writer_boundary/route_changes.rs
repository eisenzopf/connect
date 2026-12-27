//! Exact candidate stop notifications on coordinated Store writes.
use super::*;
mod credential;

mod private;

pub(super) const CHANGE: &str = "connect_store_established_route_change_v1";
const CHANGE_RTP: &str = "connect_store_established_rtp_change_v1";
const INSERT_CHANGE: &str = "connect_store_pending_insert_route_change_v1";
const INSERT_CHANGE_RTP: &str = "connect_store_pending_insert_rtp_change_v1";
const INSERT_OUTCOME: &str = "connect_store_established_insert_outcome_v1";
const MAX_CHANGES: usize = 16_384;

/// The persistent route-change hook knows an endpoint ID, but a previously
/// unverified endpoint has no entry to resolve its device from. Supply that
/// tuple through the same callback, only when entering a native profile.
/// AFTER avoids phantom changes on ignored inserts or upserts.
pub(crate) fn install_endpoint_triggers(connection: &Connection) -> Result<()> {
    credential::install_signed_metadata(connection)?;
    let verified =
        "NEW.verification_state='verified' AND NEW.transport IN ('quic','webtransport','webrtc')";
    let stage = format!(
        "SELECT {CHANGE}('native-endpoint:' || NEW.transport, NEW.id,
                json_array(NEW.device_id,NEW.tenant_id,NEW.identity_id));"
    );
    connection
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_native_endpoint_insert
         AFTER INSERT ON main.endpoints WHEN {verified}
         BEGIN {stage} END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_native_endpoint_verify
         AFTER UPDATE OF verification_state,device_id,tenant_id,identity_id,transport,id ON main.endpoints
         WHEN {verified} AND (OLD.verification_state!='verified' OR OLD.id IS NOT NEW.id
         OR OLD.device_id IS NOT NEW.device_id OR OLD.tenant_id IS NOT NEW.tenant_id
         OR OLD.identity_id IS NOT NEW.identity_id OR OLD.transport IS NOT NEW.transport)
         BEGIN {stage} END;"
        ))
        .map_err(|_| Error::storage())
}

impl State {
    pub(super) fn register_established_changes(
        self: &Arc<Self>,
        connection: &Connection,
    ) -> Result<()> {
        credential::register(connection)?;
        for (function, arity, pending) in [
            (CHANGE, 3, false),
            (CHANGE_RTP, 5, false),
            (INSERT_CHANGE, 3, true),
            (INSERT_CHANGE_RTP, 5, true),
        ] {
            let state = self.clone();
            connection
                .create_scalar_function(
                    function,
                    arity,
                    FunctionFlags::SQLITE_UTF8,
                    move |context| {
                        let relation: String = context.get(0)?;
                        // Reuse the existing typed row footprint, even when
                        // no RTP route or handoff owner is currently enrolled.
                        if matches!(
                            relation.as_str(),
                            "owner-session" | "session" | "session-participant"
                        ) {
                            let sid: String = context.get(1)?;
                            if let Ok(mut slot) = state.slot.lock() {
                                slot.pending_changes.session(sid);
                            }
                        }
                        if matches!(
                            relation.as_str(),
                            "participant" | "endpoint" | "owner-endpoint" | "conversation"
                        ) {
                            if let Ok(mut slot) = state.slot.lock() {
                                slot.pending_changes.session_authority = true;
                            }
                        }
                        // The membership index also needs legacy connection
                        // enrollment changes when no handoff is outstanding.
                        if relation.starts_with("owner-")
                            && state
                                .registry
                                .upgrade()
                                .is_some_and(|r| r.session_owners.is_empty())
                        {
                            let enrolled = relation == "owner-session"
                                && state.slot.lock().is_ok_and(|slot| {
                                    slot.owner
                                        .as_ref()
                                        .is_some_and(|o| o.memberships.installed())
                                });
                            if !enrolled {
                                return Ok(1);
                            }
                        }
                        let id: String = context.get(1)?;
                        let subject: Option<String> = context.get(2)?;
                        let key = if arity == 5 {
                            let medium: String = context.get(3)?;
                            let codec: Option<String> = context.get(4)?;
                            established::Key::rtp(
                                &relation,
                                &id,
                                subject.as_deref(),
                                &medium,
                                codec.as_deref(),
                            )
                        } else {
                            established::Key::new(&relation, &id, subject.as_deref())
                        };
                        state.record_established_change(key, pending)
                    },
                )
                .map_err(|_| Error::storage())?;
        }
        let state = self.clone();
        connection
            .create_scalar_function(
                INSERT_OUTCOME,
                1,
                FunctionFlags::SQLITE_UTF8,
                move |context| {
                    let inserted: bool = context.get(0)?;
                    let accepted = state.slot.lock().is_ok_and(|mut slot| {
                        if !slot.active || slot.failed || slot.owner.is_none() {
                            return false;
                        }
                        let pending = std::mem::take(&mut slot.established_insert_changes);
                        if inserted {
                            for key in pending {
                                if !record_key(&mut slot.established_changes, key) {
                                    return false;
                                }
                            }
                        }
                        true
                    });
                    owner_required(accepted)
                },
            )
            .map_err(|_| Error::storage())?;
        Ok(())
    }

    fn record_established_change(
        &self,
        key: established::Key,
        pending: bool,
    ) -> rusqlite::Result<i64> {
        let accepted = self.slot.lock().is_ok_and(|mut slot| {
            if !slot.active || slot.failed || slot.owner.is_none() {
                return false;
            }
            let changes = if pending {
                &mut slot.established_insert_changes
            } else {
                &mut slot.established_changes
            };
            record_key(changes, key)
        });
        owner_required(accepted)
    }

    /// A journal append has no row trigger to confirm the suspended keys.
    /// Record the same dependencies for both suspension and settlement under
    /// the writer lock. A rollback only discards the current transaction.
    fn stage_journal_change(&self, key: established::Key) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active
            || slot.failed
            || slot.owner.is_none()
            || !record_key(&mut slot.established_changes, key.clone())
        {
            return Err(Error::storage());
        }
        slot.journal_owner_changes.stage(key)?;
        Ok(())
    }

    pub(crate) fn stage_native_epoch(&self, parent: &str, epoch: u64) -> Result<()> {
        self.stage_journal_change(established::Key::new(
            "credential-epoch",
            parent,
            Some(&epoch.to_string()),
        ))
    }
    pub(crate) fn stage_native_retirement(&self, id: &str) -> Result<()> {
        self.stage_journal_change(established::Key::new("connection", id, None))
    }

    /// The Session gains or loses a live connection on the older path. No row
    /// trigger reports that, and no handoff owner depends on this key.
    pub(crate) fn stage_native_enrollment(&self, session: &str) -> Result<()> {
        self.stage_journal_change(established::Key::new("native-enrollment", session, None))
    }

    /// A first verification can make previously unique native selection
    /// ambiguous even though the endpoint has no prior verified entry.
    pub(crate) fn stage_native_profile(
        &self,
        profile: &str,
        endpoint: &str,
        device: &str,
        tenant: &str,
        identity: &str,
    ) -> Result<()> {
        if matches!(profile, "quic" | "webtransport" | "webrtc") {
            // The same shape as the row trigger's json_array.
            let subject = serde_json::json!([device, tenant, identity]).to_string();
            self.stage_journal_change(established::Key::new(
                &format!("native-endpoint:{profile}"),
                endpoint,
                Some(&subject),
            ))?;
        }
        Ok(())
    }
    pub(crate) fn stage_provisioning(&self, relation: &str, id: &str) -> Result<()> {
        if !matches!(relation, "identity" | "device" | "endpoint" | "signing-key") {
            return Err(Error::storage());
        }
        self.stage_journal_change(established::Key::new(relation, id, None))?;
        // The journal has no endpoint UPDATE to trigger this notice.
        if relation == "endpoint" {
            self.slot
                .lock()
                .map_err(|_| Error::storage())?
                .pending_changes
                .session_authority = true;
        }
        Ok(())
    }

    // Match the exact operation-only trigger. A fresh command always needs
    // updated grants, while physical listener custody has narrower loss rules.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn stage_credential_operations(
        &self,
        id: &str,
        old: &[String],
        new: &[String],
    ) -> Result<()> {
        if old == new {
            return Ok(());
        }
        let reason = credential::changed_operations(old, new);
        // Physical pins, signed invocations and the selected native handoff
        // have independent dependencies on the same credential.
        self.record_established_change(established::Key::new("credential", id, reason), false)
            .map_err(|_| Error::storage())?;
        if self.handoff_scope_lost(id, old, new)? {
            self.slot
                .lock()
                .map_err(|_| Error::storage())?
                .journal_owner_changes
                .stage(established::Key::new("credential", id, None))?;
        }
        self.stage_journal_change(established::Key::new("signed-credential", id, None))
    }

    /// The native owner freezes the original offer and subscription, the
    /// outgoing observation, the incoming handoff and the signed command.
    /// Losing unrelated metadata access cannot undo that selection. Keep
    /// the full dependency for delegation, whose consent binds the whole
    /// operation list, including any permissions inherited from an issuer.
    #[cfg(any(test, feature = "test-support"))]
    fn handoff_scope_lost(&self, id: &str, old: &[String], new: &[String]) -> Result<bool> {
        let owner = self
            .slot
            .lock()
            .map_err(|_| Error::storage())?
            .owner
            .clone();
        if let Some(writer) = owner.as_ref().and_then(|o| o.session_writer.get()) {
            if writer
                .originals
                .credentials
                .get(id)?
                .is_some_and(|g| g.consent.is_some())
            {
                return Ok(true);
            }
        }
        if new.iter().any(|op| op == "*") {
            return Ok(false);
        }
        let issuer = old.iter().any(|op| op == "credential.delegate");
        Ok(old.iter().any(|op| {
            !new.contains(op)
                && (issuer
                    || matches!(
                        op.as_str(),
                        "*" | "connection.offer"
                            | "stream.subscribe"
                            | "session.observation"
                            | "session.handoff"
                    ))
        }))
    }

    /// Journal revocations use the same suspension and rollback boundary
    /// as physical credentials. Invalidate both media and signed invocations.
    pub(crate) fn stage_credential_revoke(&self, id: &str) -> Result<()> {
        for relation in ["credential", "signed-credential"] {
            self.stage_journal_change(established::Key::new(relation, id, None))?;
        }
        Ok(())
    }

    /// History access changes must wake authorization readers on commit.
    /// No participant generation changed, so the current Session and its
    /// native media remain valid. Rollback clears the pending notice.
    pub(crate) fn stage_history_access(&self, cid: &str) -> Result<()> {
        self.stage_given_content(cid)?;
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active || slot.failed || slot.owner.is_none() {
            return Err(Error::storage());
        }
        slot.pending_changes.session_authority = true;
        Ok(())
    }

    /// A model may lose something it was already given in this Conversation.
    pub(crate) fn stage_given_content(&self, cid: &str) -> Result<()> {
        self.stage_journal_change(established::Key::given_content(cid))
    }

    /// The installed grant reducer has no participant UPDATE to trigger these
    /// invalidations. Use the same precommit suspension and rollback settlement.
    pub(crate) fn stage_membership(&self, cid: &str, affected: &[&str]) -> Result<()> {
        self.stage_journal_change(established::Key::new("conversation-view", cid, None))?;
        for id in affected {
            self.stage_journal_change(established::Key::new("participant", id, None))?;
        }
        self.slot
            .lock()
            .map_err(|_| Error::storage())?
            .pending_changes
            .session_authority = true;
        Ok(())
    }

    /// The attempt fact replaces the former binding INSERT and the applied
    /// observation UPDATE. Reproduce their exact precommit route suspension.
    /// Only one movement may be staged by a writer. The rollback hook removes
    /// the pending owner key on any failed append.
    pub(crate) fn stage_handoff_attempt(
        &self,
        session: &str,
        record: &str,
        reserve: bool,
        consultation: Option<&str>,
    ) -> Result<()> {
        let key = if reserve {
            established::Key::new("owner-move", session, Some(record))
        } else if let Some(id) = consultation {
            established::Key::new("private-consultation", id, None)
        } else {
            return Ok(());
        };
        self.stage_journal_change(key)
    }

    /// What a public assistant was given, or how its provider call stands.
    pub(crate) fn stage_assistant_context(&self, instance: &str) -> Result<()> {
        self.stage_journal_change(established::Key::assistant_context(instance))
    }

    /// The commit that opens a private consultation also ends every installed
    /// route between its caller and anyone but the consulted person.
    pub(crate) fn stage_private_context(&self, primary: &str) -> Result<()> {
        self.stage_journal_change(established::Key::new("private-context", primary, None))
    }

    /// The commit that records a handoff also ends every installed route
    /// between someone it leaves out of its audience and anyone else.
    pub(crate) fn stage_outside_audience(&self, bystander: &str) -> Result<()> {
        for relation in ["private-context", "handoff-audience"] {
            self.stage_journal_change(established::Key::new(relation, bystander, None))?;
        }
        Ok(())
    }

    /// Expiry, refusal and cancellation invalidate exactly the original,
    /// including an admitted handoff that never reached reservation.
    pub(crate) fn stage_handoff_control(&self, record: &str) -> Result<()> {
        let key = established::Key::new("owner-operation", record, None);
        self.stage_journal_change(key)
    }

    /// A journal-owned revision carries the former readiness UPDATE's
    /// dependency key through the same suspension and rollback boundary.
    pub(crate) fn stage_observed_stream(&self, id: &str) -> Result<()> {
        let key = established::Key::new("owner-connection", id, None);
        self.stage_journal_change(key)
    }

    /// The Core cut already confirmed these exact retiring attachments.
    /// Suspend established routes before making the journal visible.
    pub(crate) fn stage_departure(&self, sid: &str, retired: &[(String, u64)]) -> Result<()> {
        let session = established::Key::new("owner-session", sid, None);
        self.stage_journal_change(session)?;
        for (id, _) in retired {
            self.stage_journal_change(established::Key::new("connection", id, None))?;
        }
        Ok(())
    }

    pub(crate) fn before_commit(&self) -> bool {
        let Ok(mut slot) = self.slot.lock() else {
            return true;
        };
        slot.journal_owner_changes.next_transaction();
        if slot.birth.is_some() || slot.phase_ledger.is_some() || slot.history.is_some() {
            return true;
        }
        let slot = &mut *slot;
        // The ordered worker may resume as soon as SQLite releases the
        // writer lock, before this Store unit reports its notifications.
        if let Some(owner) = &slot.owner {
            owner.facts().session_budget().preempt();
        } else if slot.state_change.is_some() {
            // Change::begin covers this guard's first unowned commit.
            // A worker may have drawn new permits after that transaction.
            crate::authority_facts::unowned_commit();
        }
        if slot.state_change.is_none() {
            // Before the new state can be seen, not after.
            slot.state_change = Some(crate::authority_facts::Change::begin(slot.owner.clone()));
        }
        let rooms = match slot.journal_order() {
            Some(order) => {
                if order.propose(slot.connection).is_err() {
                    return true;
                }
                let Ok(rooms) = order.take_lost(slot.connection) else {
                    return true;
                };
                rooms
            }
            None => Vec::new(),
        };
        for room in rooms {
            let key = established::Key::room_content(room);
            if !record_key(&mut slot.established_changes, key) {
                return true;
            }
        }
        slot.propose_debit();
        slot.pending_changes.commit(&mut slot.committed_changes);
        let mut changes = std::mem::take(&mut slot.established_changes);
        if changes.is_empty() {
            slot.journal_owner_changes.propose();
            return false;
        }
        let (dtmf_only, native_operations) = if changes.iter().any(established::Key::peer_binding) {
            store_changes::push(&mut slot.committed_changes, StoreChange::PeerAuthority);
            established::Key::normalize_credentials(&mut changes)
        } else {
            Default::default()
        };
        let Some(registry) = self.registry.upgrade() else {
            return true;
        };
        if let Some(owner) = &slot.owner {
            if owner
                .credential_generations
                .invalidate(&changes, &dtmf_only, &native_operations)
                .is_err()
            {
                return true;
            }
            if owner
                .memberships
                .suspend(&changes, &mut slot.membership_changes)
                .is_err()
            {
                return true;
            }
        }
        if registry
            .endpoints
            .suspend(&changes, &mut slot.endpoint_changes)
            .is_err()
        {
            return true;
        }
        if registry
            .session_owners
            .suspend_affected(&changes, &mut slot.owner_suspended)
            .is_err()
        {
            return true;
        }
        // No SQL, file admission, or route revalidation runs from commit_hook.
        // A failed or uncertain commit leaves exact affected epochs suspended
        // until the still-owned SQL Unit resolves the actual state on exit.
        if registry
            .established
            .suspend(&changes, &mut slot.established_suspended)
            .is_err()
        {
            return true;
        }
        slot.journal_owner_changes.propose();
        false
    }
}

impl JournalOwnerChanges {
    fn stage(&mut self, key: established::Key) -> Result<()> {
        self.next_transaction();
        if self.confirmed.contains(&key) {
            return Ok(());
        }
        if self.confirmed.len() + self.staged.len() >= MAX_CHANGES && !self.staged.contains(&key) {
            return Err(Error::storage());
        }
        self.staged.insert(key);
        Ok(())
    }
}

fn record_key(changes: &mut BTreeSet<established::Key>, key: established::Key) -> bool {
    if changes.len() >= MAX_CHANGES && !changes.contains(&key) {
        return false;
    }
    changes.insert(key);
    true
}

fn owner_required(accepted: bool) -> rusqlite::Result<i64> {
    if accepted {
        return Ok(1);
    }
    Err(rusqlite::Error::UserFunctionError(Box::new(
        std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "Current installation owner is required for authority changes",
        ),
    )))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MediaCeiling {
    Legacy,
    Session,
    Rtp,
    SelectedRtp,
    PrivateRtp,
    CredentialRtp,
}

impl MediaCeiling {
    fn selected(self) -> bool {
        matches!(
            self,
            Self::SelectedRtp | Self::PrivateRtp | Self::CredentialRtp
        )
    }
}

const RTP_MEDIA: &str = "('audio','video','screen')";

type Fact = (
    &'static str,
    &'static str,
    Option<&'static str>,
    &'static [&'static str],
);
fn fact(table: &str, media_ceiling: MediaCeiling) -> Option<Fact> {
    Some(match table {
        "identities" => (
            "identity",
            "id",
            None,
            &["id", "tenant_id", "kind", "revoked"],
        ),
        "credentials" => (
            "credential",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "operations",
                "recipients",
                "expires_at",
                "issued_at",
                "verifier",
                "revoked",
            ],
        ),
        "credential_signing_keys" => (
            "credential",
            "credential_id",
            None,
            &["credential_id", "key_id"],
        ),
        "user_delegations" => (
            "credential",
            "credential_id",
            None,
            &["credential_id", "issuer_credential_id", "user_identity_id"],
        ),
        "client_enrollments" => (
            "enrollment",
            "id",
            None,
            &[
                "id",
                "credential_id",
                "key_id",
                "device_id",
                "endpoint_id",
                "request_json",
                "intent_digest",
                "state",
                "issued_at",
            ],
        ),
        "peer_signing_keys" => (
            "signing-key",
            "key_id",
            None,
            &[
                "key_id",
                "identity_id",
                "tenant_id",
                "device_id",
                "algorithm",
                "public_key",
                "not_before",
                "expires_at",
                "revoked",
            ],
        ),
        "devices" => (
            "device",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "tenant_id",
                "kind",
                "platform",
                "revoked",
            ],
        ),
        "endpoints" => (
            "endpoint",
            "id",
            None,
            &[
                "id",
                "identity_id",
                "tenant_id",
                "device_id",
                "transport",
                "address",
                "capabilities_json",
                "verification_state",
                "revision",
                "route_owner_id",
                "secret_ref",
            ],
        ),
        "conversations" => ("conversation", "id", None, &["id", "tenant_id", "closed"]),
        "participants" => (
            "participant",
            "participant_id",
            None,
            &[
                "conversation_id",
                "identity_id",
                "participant_id",
                "tenant_id",
                "kind",
                "role",
                "membership_epoch",
                "active",
            ],
        ),
        "sessions" => (
            "session",
            "id",
            None,
            &[
                "id",
                "conversation_id",
                "initiator_id",
                "participant_id",
                "state",
                "media",
                "audience_mode",
            ],
        ),
        "session_control" if media_ceiling != MediaCeiling::Legacy => (
            "session",
            "session_id",
            None,
            &["session_id", "capabilities_json"],
        ),
        "session_participants" => (
            "session-participant",
            "session_id",
            Some("participant_id"),
            &[
                "session_id",
                "participant_id",
                "membership_epoch",
                "state",
                "role",
            ],
        ),
        "session_presence_capabilities" => (
            "session-participant",
            "session_id",
            Some("participant_id"),
            &[
                "session_id",
                "participant_id",
                "membership_epoch",
                "capabilities_json",
            ],
        ),
        "resource_audiences" => (
            "session-participant",
            "id",
            Some("participant_id"),
            &["kind", "id", "participant_id", "membership_epoch"],
        ),
        "connections" => (
            "connection",
            "id",
            None,
            &[
                "id",
                "session_id",
                "participant_id",
                "identity_id",
                "endpoint_id",
                "membership_epoch",
                "generation",
                "state",
                "observed_runtime_id",
                "replaces",
            ],
        ),
        "connection_offers" => (
            "connection",
            "connection_id",
            None,
            &[
                "connection_id",
                "runtime_connection_id",
                "operation_id",
                "credential_id",
                "offer_json",
            ],
        ),
        "native_private_content_floors" => (
            "connection",
            "connection_id",
            None,
            &["connection_id", "operation_record_id", "is_candidate"],
        ),
        "native_connection_lifetimes" => (
            "offer",
            "operation_record_id",
            None,
            &[
                "operation_record_id",
                "connection_id",
                "runtime_epoch",
                "generation",
                "retired",
            ],
        ),
        "native_offer_operations" => (
            "offer",
            "operation_record_id",
            None,
            &[
                "operation_record_id",
                "effect_started",
                "effect_id",
                "attempt_id",
                "attempt_runtime",
                "generation",
            ],
        ),
        "native_media_credential_bindings" => (
            "offer",
            "parent_record_id",
            None,
            &[
                "parent_record_id",
                "runtime_epoch",
                "epoch",
                "credential_id",
                "key_id",
                "device_id",
                "source_expires_at",
                "state",
            ],
        ),
        "operations" => (
            "offer",
            "record_id",
            None,
            &[
                "record_id",
                "connection_id",
                "state",
                "cancel_requested",
                "tombstoned",
                "expires_at",
            ],
        ),
        "operation_effects" => (
            "offer",
            "operation_record_id",
            None,
            &["id", "operation_record_id", "state"],
        ),
        _ => return None,
    })
}

fn row_relevant(table: &str, row: &str) -> String {
    match table {
        "operations" => format!("{row}.command_type IN ('connection.offer','enrollment.complete')"),
        "operation_effects" => format!("{row}.provider='native-media'"),
        "resource_audiences" => format!("{row}.kind='session'"),
        "native_media_credential_bindings" => format!("{row}.state IN ('applied','uncertain')"),
        _ => "1".into(),
    }
}

// A new absent canonical row cannot change established authority. These are
// the three fresh physical-cut projection births. A colliding INSERT still
// reaches the existing-row notification below, and a stopped publication
// still announces its retired lifetime/update before committing.
fn ordinary_insert_is_relevant(table: &str) -> &'static str {
    match table {
        "connections" | "connection_offers" => "0",
        "native_connection_lifetimes" => "NEW.retired!=0",
        _ => "1",
    }
}

fn loses_values(field: &str, wildcard: bool, rtp_only: bool) -> String {
    let wildcard = if wildcard {
        " OR replacement.value='*'"
    } else {
        ""
    };
    let media = if rtp_only {
        format!("original.value IN {RTP_MEDIA} AND ")
    } else {
        String::new()
    };
    format!(
        "EXISTS(SELECT 1 FROM json_each(OLD.{field}) original WHERE {media}NOT EXISTS(SELECT 1 FROM json_each(NEW.{field}) replacement WHERE replacement.value IS original.value{wildcard}))"
    )
}
fn normalized_codec(value: &str) -> String {
    format!(
        "CASE lower({value}) WHEN 'pcmu' THEN 'g.711-mu' WHEN 'pcma' THEN 'g.711-a' ELSE lower({value}) END"
    )
}

fn loses_codec(field: &str, rtp_only: bool) -> String {
    let media = if rtp_only {
        format!("original_medium.key IN {RTP_MEDIA} AND ")
    } else {
        String::new()
    };
    format!(
        "EXISTS(SELECT 1 FROM json_each(OLD.{field}) original_medium
           JOIN json_each(CASE WHEN original_medium.type='array' THEN original_medium.value ELSE '[]' END) original
           WHERE {media}original.type='text' AND NOT EXISTS(
             SELECT 1 FROM json_each(NEW.{field}) desired_medium
             JOIN json_each(CASE WHEN desired_medium.type='array' THEN desired_medium.value ELSE '[]' END) desired
             WHERE desired_medium.key IS original_medium.key AND desired.type='text'
               AND {desired} IS {original}))",
        desired = normalized_codec("desired.value"),
        original = normalized_codec("original.value"),
    )
}

fn rtp_column(table: &str) -> Option<(&'static str, bool)> {
    match table {
        "endpoints" => Some(("capabilities_json", false)),
        "sessions" => Some(("media", false)),
        "session_control" | "session_presence_capabilities" => Some(("capabilities_json", true)),
        _ => None,
    }
}

fn update_changes(table: &str, fields: &[&str], media_ceiling: MediaCeiling) -> String {
    let rtp_only = media_ceiling == MediaCeiling::Rtp;
    fields.iter()
        .filter(|field| !media_ceiling.selected()
            || rtp_column(table).is_none_or(|(rtp, _)| rtp != **field))
        .map(|field| match (table, *field) {
        ("credentials", "operations" | "recipients") => loses_values(field, true, false),
        ("endpoints", "capabilities_json") => loses_values(field, false, rtp_only),
        ("sessions", "media") if media_ceiling != MediaCeiling::Legacy => loses_values(field, false, rtp_only),
        ("session_control" | "session_presence_capabilities", "capabilities_json") if media_ceiling != MediaCeiling::Legacy => loses_codec(field, rtp_only),
        ("credentials" | "peer_signing_keys", "expires_at") => "NEW.expires_at<OLD.expires_at".into(),
        ("peer_signing_keys", "not_before") => "NEW.not_before>OLD.not_before".into(),
        ("connections", "state") => "OLD.state IS NOT NEW.state AND NOT (OLD.state IN ('ready','active') AND NEW.state IN ('ready','active'))".into(),
        ("sessions", "state") => "OLD.state IS NOT NEW.state AND NOT (OLD.state IN ('accepted','ready','active') AND NEW.state IN ('accepted','ready','active'))".into(),
        _ => format!("OLD.{field} IS NOT NEW.{field}"),
    }).map(|expression| format!("({expression})")).collect::<Vec<_>>().join(" OR ")
}

/// Enumerate only deleted canonical RTP media or codecs. An UPSERT uses the
/// same exact delta against its collision row before SQLite chooses the branch.
fn selected_rtp_losses(
    table: &str,
    fact: Fact,
    prior: &str,
    from: &str,
    matching: &str,
    notify: &str,
) -> String {
    let Some((field, codecs)) = rtp_column(table) else {
        return String::new();
    };
    let (relation, id, subject, _) = fact;
    let subject = subject.map_or_else(|| "NULL".into(), |field| format!("{prior}.{field}"));
    if codecs {
        let original = normalized_codec("original.value");
        let desired = normalized_codec("desired.value");
        format!(
            "SELECT {notify}('{relation}',{prior}.{id},{subject},original_medium.key,{original})
               FROM {from}json_each({prior}.{field}) original_medium
               JOIN json_each(CASE WHEN original_medium.type='array' THEN original_medium.value ELSE '[]' END) original
               WHERE ({matching}) AND original_medium.key IN {RTP_MEDIA} AND original.type='text'
                 AND NOT EXISTS(SELECT 1 FROM json_each(NEW.{field}) desired_medium
                   JOIN json_each(CASE WHEN desired_medium.type='array' THEN desired_medium.value ELSE '[]' END) desired
                   WHERE desired_medium.key IS original_medium.key AND desired.type='text'
                     AND {desired} IS {original});"
        )
    } else {
        format!(
            "SELECT {notify}('{relation}',{prior}.{id},{subject},original.value,NULL)
               FROM {from}json_each({prior}.{field}) original
               WHERE ({matching}) AND original.value IN {RTP_MEDIA}
                 AND NOT EXISTS(SELECT 1 FROM json_each(NEW.{field}) desired WHERE desired.value IS original.value);"
        )
    }
}

/// This is appended after the existing footprint checks. No-op UPDATE and
/// ordinary metadata columns cannot announce an established-route change.
pub(super) fn sql(
    table: &str,
    action: &str,
    collision_rows: Option<&str>,
    media_ceiling: MediaCeiling,
    sip_scope: bool,
) -> String {
    if media_ceiling == MediaCeiling::CredentialRtp && table == "native_media_credential_bindings" {
        return credential_epoch_sql(action, collision_rows);
    }
    let scoped = if matches!(
        media_ceiling,
        MediaCeiling::PrivateRtp | MediaCeiling::CredentialRtp
    ) {
        private::sql(table, action)
    } else {
        String::new()
    };
    let Some(fact @ (relation, id, subject, fields)) = fact(table, media_ceiling) else {
        return scoped;
    };
    let record = |row: &str, notify: &str| {
        let subject = if sip_scope && table == "credentials" && action == "update" {
            credential::subject(fields)
        } else {
            subject.map_or_else(|| "NULL".into(), |field| format!("{row}.{field}"))
        };
        format!("{notify}('{relation}',{row}.{id},{subject})")
    };
    let changes = update_changes(table, fields, media_ceiling);
    let selected = media_ceiling.selected() && rtp_column(table).is_some();
    let mut result = match action {
        "insert" => {
            // Birth cannot remove permission, and BEFORE INSERT also runs
            // on an UPSERT whose existing row is checked separately.
            let extra = ordinary_insert_is_relevant(table);
            let relevant = row_relevant(table, "NEW");
            if selected {
                format!("SELECT {INSERT_OUTCOME}(0);")
            } else if extra == "1" {
                format!("SELECT {} WHERE {relevant};", record("NEW", CHANGE))
            } else {
                format!(
                    "SELECT {} WHERE ({relevant}) AND ({extra});",
                    record("NEW", CHANGE)
                )
            }
        }
        "delete" => format!(
            "SELECT {} WHERE {};",
            record("OLD", CHANGE),
            row_relevant(table, "OLD")
        ),
        "update" => format!(
            "SELECT {} WHERE ({changes}) AND {};SELECT {} WHERE ({changes}) AND {};",
            record("OLD", CHANGE),
            row_relevant(table, "OLD"),
            record("NEW", CHANGE),
            row_relevant(table, "NEW")
        ),
        _ => return String::new(),
    };
    if selected && action == "update" {
        result.push_str(&selected_rtp_losses(
            table, fact, "OLD", "", "1", CHANGE_RTP,
        ));
    }
    if table == "resource_audiences" {
        // Restricted recipient ceilings also depend on new Session members.
        // An unrestricted already-authorized peer has no such dependency.
        for row in match action {
            "insert" => &["NEW"][..],
            "delete" => &["OLD"][..],
            _ => &["OLD", "NEW"][..],
        } {
            let changed = if action == "update" {
                format!(" AND ({changes})")
            } else {
                String::new()
            };
            result.push_str(&format!(
                "SELECT {CHANGE}('session-audience',{row}.id,NULL) WHERE {}{changed};",
                row_relevant(table, row)
            ));
        }
    }
    if let Some(collisions) = collision_rows {
        let endpoint_collision = (selected && table == "endpoints").then(|| {
            // Footprint validation covers every possible partial unique-key
            // victim. Publication names only rows the index can actually evict.
            format!(
                "({collisions}) AND (existing.id IS NEW.id OR
                (existing.verification_state!='revoked' AND NEW.verification_state!='revoked'))"
            )
        });
        let collisions = endpoint_collision.as_deref().unwrap_or(collisions);
        let changed = if selected {
            format!(" AND ({})", changes.replace("OLD.", "existing."))
        } else {
            String::new()
        };
        result.push_str(&format!(
            "SELECT {} FROM \"{table}\" existing WHERE ({collisions}) AND {}{changed};",
            record(
                "existing",
                if selected && action == "insert" {
                    INSERT_CHANGE
                } else {
                    CHANGE
                }
            ),
            row_relevant(table, "existing")
        ));
        if selected {
            result.push_str(&selected_rtp_losses(
                table,
                fact,
                "existing",
                &format!("\"{table}\" existing,"),
                collisions,
                if action == "insert" {
                    INSERT_CHANGE_RTP
                } else {
                    CHANGE_RTP
                },
            ));
        }
    }
    result.push_str(&scoped);
    result
}

/// An INSERT collision is only an erased authority row if SQLite actually
/// inserts a replacement. An UPSERT UPDATE announces its real OLD/NEW delta,
/// while DO NOTHING or OR IGNORE never promote the prospective victim keys.
/// There are no inserting callbacks or trigger inserts in the guarded tables.
pub(super) fn selected_insert_completion(table: &str, credential_epochs: bool) -> Option<String> {
    (rtp_column(table).is_some()
        || (credential_epochs && table == "native_media_credential_bindings"))
        .then(|| format!("SELECT {INSERT_OUTCOME}(1);"))
}

fn credential_epoch_sql(action: &str, collisions: Option<&str>) -> String {
    // The retained ledger only admits Prepared INSERT, immutable updates
    // and no DELETE. Applied replaces the predecessor's authority; the
    // same newly observed epoch is already installed and must not suspend.
    match action {
        "update" => format!(
            "SELECT {CHANGE}('credential-epoch',NEW.parent_record_id,CAST(NEW.epoch-1 AS TEXT))
             WHERE OLD.state IS NOT NEW.state AND NEW.state IN ('applied','uncertain');
             SELECT {CHANGE}('credential-epoch',NEW.parent_record_id,CAST(NEW.epoch AS TEXT))
             WHERE OLD.state IS NOT NEW.state AND NEW.state IN ('refused','uncertain');"
        ),
        "insert" => {
            let mut sql = format!("SELECT {INSERT_OUTCOME}(0);");
            if let Some(collisions) = collisions {
                sql.push_str(&format!(
                    "SELECT {INSERT_CHANGE}('credential-epoch',existing.parent_record_id,
                    CAST(existing.epoch AS TEXT)) FROM native_media_credential_bindings existing
                    WHERE ({collisions});"
                ));
            }
            sql
        }
        _ => String::new(),
    }
}
