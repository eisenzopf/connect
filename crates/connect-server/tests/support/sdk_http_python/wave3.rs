//! Wave 3 through the installed Python package: trusted administration,
//! records, task access, transport discovery and the enrollment claim, each
//! against a running server.
//!
//! The ground (held provider messages, a record, a task) is laid as the Rust
//! functions' tests lay it; `incoming_contacts::prepare` is theirs, used as
//! it is. What the functions answer is judged here against the server: its
//! store, a second read, or the same route over plain HTTP.
#![allow(dead_code)]
use super::*;
pub(crate) use base64::engine::general_purpose::STANDARD;
pub(crate) use connect_client::canonical::CanonicalClient;

#[path = "../sdk_application/wave3/incoming_contacts.rs"]
mod incoming_contacts;
#[path = "wave3/administration.rs"]
mod administration;
#[path = "wave3/enrollment.rs"]
mod enrollment;
#[path = "wave3/records.rs"]
mod records;
#[path = "wave3/small.rs"]
mod small;

fn everyone() -> Scope {
    Scope::collaboration(vec!["*".into()])
}
/// A refusal by the server: the public code and its reason, the kind the
/// package gives it, and for a change the operation it names.
#[track_caller]
fn refused(
    result: Result<Value, Refusal>,
    code: u64,
    reason: &str,
    kind: &str,
    command: Option<(&str, &str)>,
) {
    let refusal = match result {
        Err(refusal) => refusal,
        Ok(value) => panic!("the call was answered, expected {code} {reason}: {value}"),
    };
    let problem = refusal
        .problem
        .as_ref()
        .unwrap_or_else(|| panic!("no public problem: {refusal:?}"));
    assert_eq!((problem.0, problem.2.as_str()), (code, reason), "{refusal:?}");
    assert_eq!(refusal.kind, kind, "{refusal:?}");
    match command {
        Some((command, id)) => {
            assert_eq!(
                (refusal.operation["command"].as_str(), refusal.operation["id"].as_str()),
                (Some(command), Some(id)),
                "{refusal:?}"
            );
            assert_eq!(refusal.certainty, "refused", "{refusal:?}");
        }
        None => {
            assert!(refusal.operation.is_null(), "{refusal:?}");
            assert_eq!(refusal.certainty, "read-only", "{refusal:?}");
        }
    }
}
/// The refusal the function gave is the one plain HTTP gives the same
/// sign-in on the route itself: the server's code there, as its public problem.
#[track_caller]
fn as_plain_http(refusal: Result<Value, Refusal>, answer: (u16, Value), status: u16, code: &str) {
    let refusal = refusal.expect_err("refused through the function");
    assert_eq!(answer.0, status, "plain HTTP: {}", answer.1);
    assert_eq!(answer.1["result"]["Err"]["code"], code, "plain HTTP: {}", answer.1);
    let public = connect_protocol::canonical_http::Problem::from_error(&connect_protocol::Error::new(code, "compared"));
    assert_eq!(
        refusal.problem,
        Some((u64::from(public.code), public.category, public.reason)),
        "{refusal:?}"
    );
}
/// Refused before anything was sent: no problem of the server.
#[track_caller]
fn not_sent(result: Result<Value, Refusal>) {
    let refusal = match result {
        Err(refusal) => refusal,
        Ok(value) => panic!("the call was answered, expected a local refusal: {value}"),
    };
    assert_eq!((refusal.kind.as_str(), &refusal.problem), ("validation", &None), "{refusal:?}");
    assert!(
        matches!(refusal.certainty.as_str(), "not-submitted" | "read-only"),
        "{refusal:?}"
    );
}
fn text(value: &Value) -> String {
    value.as_str().unwrap_or_else(|| panic!("a text: {value}")).to_owned()
}
