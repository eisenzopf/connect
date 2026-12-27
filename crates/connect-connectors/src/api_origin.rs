//! One rule for every operator-selected provider API origin.
use anyhow::{ensure, Result};

/// Read an origin from `variable`, or use the provider's public one. Errors
/// name the provider and never repeat the configured value.
pub(crate) fn configured(provider: &str, variable: &str, public: &str) -> Result<reqwest::Url> {
    let value = match std::env::var(variable) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => public.into(),
        Err(_) => anyhow::bail!("Invalid {provider} API origin configuration"),
    };
    validate(provider, &value)
}

fn validate(provider: &str, value: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(value)
        .map_err(|_| anyhow::anyhow!("Invalid {provider} API origin configuration"))?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && url.host_str().is_some(),
        "{provider} API configuration requires an origin without selectors or credentials"
    );
    let loopback = matches!(url.host_str(), Some("127.0.0.1" | "localhost"));
    ensure!(
        url.scheme() == "https" || (url.scheme() == "http" && loopback),
        "{provider} API configuration requires HTTPS or explicit loopback HTTP"
    );
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::validate;
    #[test]
    fn accepts_secure_or_explicit_loopback_origins_only() {
        for value in [
            "https://api.vapi.ai",
            "https://provider.example.invalid:8443/",
            "http://127.0.0.1:1234",
            "http://localhost:1234/",
        ] {
            assert!(validate("Vapi", value).is_ok(), "{value}");
        }
        for value in [
            "",
            "not a url",
            "ftp://localhost/",
            "http://example.invalid/",
            "http://0.0.0.0/",
            "http://[::1]:1234/",
            "https://user@example.invalid/",
            "https://user:canary@example.invalid/",
            "https://example.invalid/call",
            "https://example.invalid/?token=canary",
            "https://example.invalid/#canary",
        ] {
            let error = validate("Vapi", value)
                .expect_err("unsafe origin")
                .to_string();
            assert!(!error.contains("canary"));
        }
    }
}
