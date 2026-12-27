//! Fresh selection only. An already accepted operation keeps its exact
//! endpoint, even if a sibling is subsequently verified for the device.
use super::*;

/// devices.id is the primary key. The endpoint's composite foreign key
/// also fixes the tenant and identity, both checked on every lookup.
#[derive(Default)]
pub(super) struct Profiles {
    devices: [HashMap<String, Members>; 3],
    entering: HashMap<String, BTreeSet<(usize, String, Owner)>>,
}

/// The tenant and identity that a device belongs to.
type Owner = (String, String);

#[derive(Default)]
struct Members {
    verified: Vec<Arc<VerifiedEndpoint>>,
    pending: Vec<Owner>,
}

fn transport(name: &str) -> Option<usize> {
    match name {
        "quic" => Some(0),
        "webtransport" => Some(1),
        "webrtc" => Some(2),
        _ => None,
    }
}

impl Profiles {
    pub(super) fn insert(&mut self, endpoint: &Arc<VerifiedEndpoint>) {
        if let Some(index) = transport(endpoint.transport.as_str()) {
            self.devices[index]
                .entry(endpoint.device.clone())
                .or_default()
                .verified
                .push(endpoint.clone());
        }
    }

    pub(super) fn remove(&mut self, endpoint: &Arc<VerifiedEndpoint>) {
        if let Some(index) = transport(endpoint.transport.as_str()) {
            self.update(index, &endpoint.device, |members| {
                members.verified.retain(|e| !Arc::ptr_eq(e, endpoint));
            });
        }
    }

    /// An endpoint may be edited more than once in a single SQL unit.
    /// Reserve each affected profile until the latest ticket settles.
    pub(super) fn suspend(&mut self, id: &str, device: &str, profile: &str, owner: Owner) {
        let Some(index) = transport(profile) else {
            return;
        };
        if self.entering.entry(id.to_owned()).or_default().insert((
            index,
            device.to_owned(),
            owner.clone(),
        )) {
            self.devices[index]
                .entry(device.to_owned())
                .or_default()
                .pending
                .push(owner);
        }
    }

    pub(super) fn release(&mut self, id: &str) {
        if let Some(affected) = self.entering.remove(id) {
            for (index, device, owner) in affected {
                self.update(index, &device, |members| {
                    if let Some(at) = members.pending.iter().position(|o| *o == owner) {
                        members.pending.swap_remove(at);
                    }
                });
            }
        }
    }

    fn update(&mut self, index: usize, device: &str, change: impl FnOnce(&mut Members)) {
        if let Some(members) = self.devices[index].get_mut(device) {
            change(members);
            if members.pending.is_empty() && members.verified.is_empty() {
                self.devices[index].remove(device);
            }
        }
    }
}

impl EndpointDirectory {
    /// Select one verified transport for the authenticated device in memory.
    /// A request must separately prove its signed device and resource grants.
    pub fn native(
        &self,
        tenant: &str,
        identity: &str,
        device: &str,
        profile: &EndpointTransport,
    ) -> Result<Arc<VerifiedEndpoint>> {
        // Nothing to wait for: only a new verification grants an endpoint.
        let missing = || Error::new("forbidden", "This Device has no verified native endpoint");
        let changing = || Error::new("authority-busy", "Device endpoint verification is pending");
        let index = transport(profile.as_str()).ok_or_else(Error::forbidden)?;
        let registry = self
            .0
            .upgrade()
            .filter(|r| !r.stopped())
            .ok_or_else(Error::forbidden)?;
        let entries = registry
            .endpoints
            .0
            .get()
            .ok_or_else(Error::storage)?
            .read()
            .map_err(|_| Error::storage())?;
        let members = entries.native.devices[index]
            .get(device)
            .ok_or_else(missing)?;
        // Only the device's own person may learn that a check is running.
        if members.verified.is_empty()
            && members
                .pending
                .iter()
                .any(|(t, i)| t == tenant && i == identity)
        {
            return Err(changing());
        }
        let first = members
            .verified
            .first()
            .filter(|e| e.tenant == tenant && e.identity == identity)
            .ok_or_else(missing)?;
        if !members.pending.is_empty() {
            return Err(changing());
        }
        // Keep suspended siblings in the count. During a revoke neither
        // the pending commit nor its possible rollback may select a peer.
        if members.verified.len() != 1 {
            return Err(Error::new(
                "conflict",
                "This Device has ambiguous native endpoints",
            ));
        }
        // The change of this endpoint may still fail and leave it in place.
        if first.withdrawn() || entries.suspended.contains_key(&first.id) {
            return Err(Error::new(
                "not-ready",
                "This Device's native endpoint is being changed",
            ));
        }
        Ok(first.clone())
    }
}
