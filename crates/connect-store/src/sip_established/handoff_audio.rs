//! Audio between a kept phone and the devices of one exact handoff. The route
//! is prepared while everything is still unchanged and stays silent until the
//! host's own switch shows it. Its right is the handoff record, not the
//! original invitation of the phone.
use super::*;
use crate::peer_authority::NativeInstalledHandoffSeal;

#[derive(Clone)]
pub struct SipHandoffRequest {
    pub phone: SipCutPeer,
    pub native: Arc<NativeMediaOrigin>,
    pub native_audio: EstablishedRtpFormat,
    /// Whether the device is heard by the phone, or the other way round.
    pub phone_receives: bool,
}

impl SipHandoffRequest {
    fn capture(
        &self,
        store: &Store,
        c: &Connection,
        owner: &Arc<InstallationOwnership>,
        handoff: &NativeInstalledHandoffSeal,
    ) -> Result<Checked> {
        let peer = store.established_sip_peer_handed(
            c,
            &self.native,
            owner,
            &self.native_audio,
            handoff,
            self.phone.connection_id(),
            self.phone_receives,
        )?;
        let phone = self.phone.facts(store, c, Some(&peer))?;
        let may_receive = if self.phone_receives {
            phone.may_receive
        } else {
            peer.may_subscribe
        };
        if !may_receive || !connect_protocol::session_control::role_permits_rtp_source(&phone.role)
        {
            return Err(Error::forbidden());
        }
        Ok(Checked {
            phone,
            peer: Some(peer),
        })
    }
}

impl Store {
    /// The original Started attempt and its held read authorize staging only,
    /// like the device routes of the same switch. The host keeps every result
    /// invisible until that switch is published.
    pub fn stage_native_handoff_sip_cut(
        &self,
        attempt: &crate::NativeHandoffAdmission,
        read: &crate::NativeHandoffRead,
        requests: &[SipHandoffRequest],
    ) -> Result<Vec<SipCutPermit>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        if !read.current() || read.context().operation_record_id != attempt.record_id() {
            return Err(Error::forbidden());
        }
        let mut reader = self.snapshot_reader.take_for_handoff_cut(None)?;
        let owner = self.require_runtime_owner()?;
        let _facts = crate::authority_facts::Interval::begin(&reader, Some(&owner));
        let c = reader.transaction().map_err(|_| Error::storage())?;
        let handoff = Arc::new(attempt.installed_seal(self, &c)?);
        let mut seen = BTreeSet::new();
        let permits = requests
            .iter()
            .map(|request| {
                let phone = request.phone.connection_id();
                let native = request.native.connection_id();
                let pair = if request.phone_receives {
                    read.sip_send(phone, native)
                } else {
                    read.sip_receive(native, phone)
                };
                let (_, held) = pair.ok_or_else(Error::forbidden)?;
                let checked = Arc::new(request.capture(self, &c, &owner, &handoff)?);
                let peer = checked.peer.as_ref().ok_or_else(Error::forbidden)?;
                if !seen.insert((native, request.phone_receives, &request.native_audio))
                    || !held.current()
                    || peer.view.runtime_connection_id != held.target().runtime_connection_id
                    || !self.authority_covers(held.interval(), &checked.phone.scopes)
                    || !self.authority_covers(held.interval(), &peer.scopes)
                {
                    return Err(Error::forbidden());
                }
                let (request, handoff) = (request.clone(), handoff.clone());
                let binding = self.publish_sip_checked(
                    &owner,
                    checked.clone(),
                    (),
                    move |store, c, owner| request.capture(store, c, owner, &handoff),
                )?;
                Ok(SipCutPermit { binding, checked })
            })
            .collect::<Result<Vec<_>>>()?;
        c.commit().map_err(|_| Error::storage())?;
        if !read.current() {
            return Err(Error::forbidden());
        }
        Ok(permits)
    }
}
