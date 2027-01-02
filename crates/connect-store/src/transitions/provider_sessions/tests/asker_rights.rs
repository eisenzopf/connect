//! Whoever asks for an outgoing call must still be allowed to when it is
//! saved and again when it is dialed. A call that waited for a busy lock is
//! asked for again through the same two steps.
use super::*;

/// Another login of the assistant, so that only the asker's right is lost
/// and not the provider route's own.
struct Asker<'a>(&'a Fixture, String);

impl<'a> Asker<'a> {
    fn new(f: &'a Fixture) -> Self {
        if f._mounted.is_some() {
            let asked = f
                .store
                .run_routed_session_command(&f.keys[0], f.request.clone());
            asked.unwrap();
        }
        Self(f, second_key(f))
    }
    fn save(&self) -> Result<ProviderSessionVoiceOrigin> {
        let (f, request, policy) = (self.0, self.0.request.clone(), self.0.policy.clone());
        f.store
            .prepare_provider_session_voice(&self.1, request, &f.parts[1], policy)
    }
    fn revoke(&self) {
        let admin = self.0.store.revalidate(&self.0.keys[0]).unwrap();
        self.0.store.revoke(&admin, &self.1).unwrap();
    }
}

fn refused<T>(result: Result<T>, step: &str) {
    let error = result.err().map(|error| (error.code, error.message));
    let lost = matches!(&error, Some((code, _)) if code == "unauthorized" || code == "forbidden");
    assert!(lost, "{step}: {error:?}");
}

#[test]
fn a_call_is_not_saved_for_a_login_that_was_revoked() {
    let f = Fixture::new();
    let asker = Asker::new(&f);
    asker.revoke();
    refused(asker.save(), "saving");
    assert_eq!(f.count("provider_session_voice"), 0);
    assert_eq!(f.count("external_effects"), 0);
}

#[test]
fn a_saved_call_is_not_dialed_for_a_login_that_was_revoked() {
    let f = Fixture::new();
    let asker = Asker::new(&f);
    let (o, w) = (asker.save().unwrap(), f.worker());
    asker.revoke();
    let start = ProviderSessionVoiceAction::Start;
    let dialed = f
        .store
        .begin_provider_session_voice(&w, &o, start, &manifest());
    refused(dialed, "dialing");
    assert_eq!(f.count("external_effects"), 0);
}
