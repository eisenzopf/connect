//! Where the INVITEs of a phone call may go: one rule for every kind of call.
use rvoip_sip::{DialogPeerPolicy, SipOriginateContext};
use rvoip_sip_core::{Request, Uri};

/// A dial goes to exactly the destination it was admitted for. Inside a call
/// the other side names the address (RFC 3261 section 12.2.1.2), and the SIP
/// stack holds every request to the networks of the route; see [`bounded`].
pub(crate) fn admits(request: &Request, dialled: &Uri) -> bool {
    let in_call = request.to().is_some_and(|to| to.tag().is_some());
    in_call || request.uri == *dialled
}

/// A route that lists no networks gets none: its calls may use only the
/// address that they dialled.
pub(crate) fn bounded(originate: SipOriginateContext) -> SipOriginateContext {
    if originate.dialog_peers().is_some() {
        originate
    } else {
        originate.with_dialog_peers(DialogPeerPolicy::default())
    }
}
