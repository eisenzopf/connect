//! Explicit operator endpoint shared by the private SDK and media adapter.
use anyhow::Result;

/// Read the optional operator-selected Vapi API origin. The default is Vapi's
/// public API; an explicit loopback HTTP origin supports isolated installations
/// and local rehearsals. The pinned private SDK supports HTTP on 127.0.0.1
/// or localhost; IPv6 HTTP origins are rejected consistently here. No request
/// is made and no credential is returned.
pub fn configured_api_base() -> Result<reqwest::Url> {
    crate::api_origin::configured("Vapi", "CONNECT_VAPI_API_BASE_URL", "https://api.vapi.ai/")
}
