//! Explicit operator endpoint for Telnyx messages, numbers and account setup.
use anyhow::Result;

/// Read the optional operator-selected Telnyx API origin and append its v2
/// path. The default is Telnyx's public API; an explicit loopback HTTP origin
/// supports isolated installations and local rehearsals. No request is made
/// and no credential is returned.
pub fn configured_api_base() -> Result<reqwest::Url> {
    let origin = crate::api_origin::configured(
        "Telnyx",
        "CONNECT_TELNYX_API_BASE_URL",
        "https://api.telnyx.com/",
    )?;
    Ok(versioned(origin))
}

/// The client appends resource paths itself, so the base has no final slash.
fn versioned(mut origin: reqwest::Url) -> reqwest::Url {
    origin.set_path("v2");
    origin
}

#[cfg(test)]
mod tests {
    use super::versioned;
    #[test]
    fn keeps_the_public_api_base_and_versions_a_local_origin() {
        for (origin, base) in [
            ("https://api.telnyx.com/", "https://api.telnyx.com/v2"),
            ("http://127.0.0.1:1234", "http://127.0.0.1:1234/v2"),
        ] {
            let origin = reqwest::Url::parse(origin).unwrap();
            assert_eq!(versioned(origin).as_str(), base);
        }
    }
}
