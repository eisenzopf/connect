//! One current descriptor per physical origin. Authorization comes from
//! the issuing peer and the two current memberships, never the descriptor.
use super::*;
use connect_protocol::native_capabilities::Advertisement;
use connect_protocol::native_streams::Command;
use serde_json::Value;

pub(super) struct Current {
    record: String,
    receipt: Advertisement,
}

impl PreparedControl {
    pub fn require_advertisement(&self, receipt: &Advertisement) -> Result<()> {
        let wire = self.intent();
        receipt.validate()?;
        if wire.command != Command::Advertise
            || receipt.connection_id != self.origin().connection_id()
            || receipt.connection_generation != self.origin().generation()
            || receipt.stream_revision != self.stream_revision()
            || wire.expected_revision != Some(self.stream_revision())
            || receipt.by_participant != self.origin().participant_id()
            || !receipt.matches(&wire.payload)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(super) fn catalog_result(&self, row: &OperationRecord) -> Result<Arc<Current>> {
        if row.command != connect_durable::Command::CapabilityAdvertise {
            return Err(Error::forbidden());
        }
        let receipt: Advertisement =
            serde_json::from_slice(row.outcome.as_deref().ok_or_else(Error::forbidden)?)
                .map_err(|_| Error::forbidden())?;
        self.require_advertisement(&receipt)?;
        Ok(Arc::new(Current {
            record: self.committed_record(row)?,
            receipt,
        }))
    }

    pub(super) fn committed_record(&self, row: &OperationRecord) -> Result<String> {
        let writer = self
            .origin()
            .owner
            .upgrade()
            .and_then(|owner| owner.session_writer.get()?.durable.upgrade())
            .ok_or_else(Error::forbidden)?;
        Ok(writer.ids().encode(row.op))
    }
}

impl Active {
    /// A current grant cannot admit a later incarnation of a named member.
    pub(in crate::peer_authority::connection_media) fn admits_descriptor_peer(
        &self,
        member: &connect_protocol::membership::MemberView,
    ) -> bool {
        self.data_ready() && self.audience.addressed_to(member)
    }
}

impl NativeMediaOrigin {
    fn require_descriptor_peers(&self, target: &Self) -> Result<()> {
        let receiver = target.session_active().ok_or_else(Error::forbidden)?;
        let sender = self.session_active().ok_or_else(Error::forbidden)?;
        sender.actor.require("capability.advertise")?;
        if Arc::ptr_eq(receiver, sender)
            || !sender.admits_descriptor_peer(&receiver.view.session.actor)
            || !receiver.admits_descriptor_peer(&sender.view.session.actor)
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    /// Reject an ineligible destination before its queue can retain a private
    /// descriptor. This passive filter supplies no grant for a later send.
    pub fn session_descriptor_candidate(&self, target: &Self) -> bool {
        self.owner.ptr_eq(&target.owner)
            && self.session_id() == target.session_id()
            && self.conversation_id() == target.conversation_id()
            && self.credential_matches()
            && target.credential_matches()
            && self.require_descriptor_peers(target).is_ok()
            && self.owner.upgrade().is_some_and(|owner| {
                owner.current() && require_private_scope(&owner, target, self).is_ok()
            })
    }

    /// None means this is not a Session-issued source.
    pub fn session_advertisement_current(&self, record: &str, payload: &Value) -> Option<bool> {
        let source = self.session_active()?;
        Some(
            self.credential_matches()
                && source.data_ready()
                && source
                    .catalog
                    .load()
                    .as_ref()
                    .is_some_and(|item| item.record == record && item.receipt.matches(payload)),
        )
    }
}

impl Store {
    pub(in crate::peer_authority::connection_media) fn session_capability_read(
        &self,
        target: &NativeMediaOrigin,
        source: &NativeMediaOrigin,
        record: &str,
        payload: &Value,
    ) -> Result<NativeMediaRead> {
        source.require_descriptor_peers(target)?;
        let read = self.session_media_read(target, Some(source), None)?;
        if !read.current()
            || read.target().connection.state != "ready"
            || source.session_advertisement_current(record, payload) != Some(true)
        {
            return Err(Error::forbidden());
        }
        Ok(read)
    }
}
