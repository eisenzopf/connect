//! Why hosted assistant work stopped, told to the operator in the server log.
//!
//! A line carries a closed reason word and the step that stopped. It never
//! carries what the provider said, an address, a provider reference or a key.
use connect_protocol::Error;

pub(crate) const TARGET: &str = "connect_server::assistant_vapi";

/// The step of a hosted assistant's work at which it stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Opening the assistant's own native connection to this server.
    NativePeer,
    /// Selecting what the assistant may hear and read in this Conversation.
    /// A Conversation without an assistant route for it is refused here.
    Selection,
    /// Reserving the context delivery, before anything is sent to the provider.
    Preparation,
    /// The provider call before its context was acknowledged.
    ProviderContext,
    /// The provider call after it was ready.
    ProviderCall,
    /// Closing and draining what the work owned.
    Cleanup,
}
impl Step {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::NativePeer => "native-peer",
            Self::Selection => "selection",
            Self::Preparation => "preparation",
            Self::ProviderContext => "provider-context",
            Self::ProviderCall => "provider-call",
            Self::Cleanup => "cleanup",
        }
    }
}

/// Somebody is in the call and this assistant cannot hear them. A person who
/// joins after a move to a phone is refused that phone's sound with this word.
pub(crate) const UNHEARD: &str = "incompatible-capabilities";

/// Every reason a line may name. A code outside this list is told as `other`,
/// so that no text of a provider or a peer can reach the log through a code.
const REASONS: &[&str] = &[
    "assistant-native-ended",
    "assistant-not-assigned",
    "authority-busy",
    "authority-unavailable",
    "cancelled",
    "capacity-exceeded",
    "closed",
    "conflict",
    "conversation-closed",
    "deadline-exceeded",
    "endpoint-unavailable",
    "expired",
    "forbidden",
    "gone",
    UNHEARD,
    "invalid-request",
    "not-found",
    "not-ready",
    "original-context-cancelled",
    "private-context-required",
    "provider-context-incomplete",
    "provider-context-stopped",
    "provider-context-timeout",
    "provider-context-unconfirmed",
    "provider-create-rejected",
    "provider-create-unconfirmed",
    "provider-error",
    "provider-event-invalid",
    "provider-media-ended",
    "provider-media-timeout",
    "provider-secret-unavailable",
    "provider-transport-ended",
    "provider-transport-refused",
    "provider-unavailable",
    "public-native-drain-unconfirmed",
    "public-native-peer-failed",
    "public-native-subscription-failed",
    "public-provider-unconfirmed",
    "reachability-refused",
    "reconciliation-required",
    "recovery-required",
    "storage-unavailable",
    "timeout",
    "transport-uncertain",
    "unauthorized",
    "unavailable",
    "unsupported-media-profile",
];

/// The closed word for a problem code.
pub(crate) fn reason(code: &str) -> &'static str {
    REASONS
        .iter()
        .copied()
        .find(|known| *known == code)
        .unwrap_or("other")
}

/// One attempt of a hosted assistant could not go on at this step.
pub(crate) fn step_failed(conversation: &str, session: &str, step: Step, error: &Error) {
    tracing::warn!(
        target: TARGET,
        conversation = %conversation,
        session = %session,
        step = step.word(),
        reason = reason(&error.code),
        "Hosted assistant step failed"
    );
}

/// The hosted assistant stays in its Session, silent, until the group changes.
pub(crate) fn paused(conversation: &str, session: &str, code: &str) {
    tracing::warn!(
        target: TARGET,
        conversation = %conversation,
        session = %session,
        reason = reason(code),
        "Hosted assistant paused"
    );
}

/// The assistant talks with its group and cannot hear everybody in the call.
/// The line says how many, never who.
pub(crate) fn hears_partly(conversation: &str, session: &str, unheard: usize) {
    tracing::warn!(
        target: TARGET,
        conversation = %conversation,
        session = %session,
        reason = reason(UNHEARD),
        unheard,
        "Hosted assistant cannot hear somebody in the call"
    );
}

/// The assistant accepted and nobody of its Session can be heard yet. Its
/// provider call starts with the first published connection.
pub(crate) fn waiting(conversation: &str, session: &str) {
    tracing::info!(
        target: TARGET,
        conversation = %conversation,
        session = %session,
        "Hosted assistant waits for the first sound"
    );
}

/// The server gave up on a hosted assistant, or the assistant finished.
///
/// An assistant that left and a Session that ended for everybody are told as
/// information, each with its own word. Everything else is a warning.
pub(crate) fn stopped(conversation: &str, session: &str, problem: Option<&str>, ended: bool) {
    match problem {
        Some(code) => tracing::warn!(
            target: TARGET,
            conversation = %conversation,
            session = %session,
            reason = reason(code),
            "Hosted assistant stopped"
        ),
        None => tracing::info!(
            target: TARGET,
            conversation = %conversation,
            session = %session,
            reason = if ended { "session-ended" } else { "finished" },
            "Hosted assistant stopped"
        ),
    }
}

/// One provider call of an assistant ended with a problem. The delivery is the
/// receipt a member reads for this call.
pub(crate) fn call_stopped(delivery: &str, code: &str) {
    tracing::warn!(
        target: TARGET,
        delivery = %delivery,
        reason = reason(code),
        "Assistant provider call stopped"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for Lines {
        type Writer = Lines;
        fn make_writer(&'a self) -> Lines {
            self.clone()
        }
    }
    /// What the server's default log setting (`connect_server=info`) prints.
    fn logged(work: impl FnOnce()) -> String {
        let lines = Lines::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(lines.clone())
            .with_ansi(false)
            .with_env_filter(tracing_subscriber::EnvFilter::new("connect_server=info"))
            .finish();
        tracing::subscriber::with_default(subscriber, work);
        let bytes = lines.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn a_stop_with_a_problem_is_one_warning_with_its_reason_word() {
        let text = logged(|| stopped("room-1", "call-1", Some("forbidden"), false));
        assert_eq!(text.lines().count(), 1, "{text}");
        for part in [
            "WARN",
            "Hosted assistant stopped",
            "conversation=room-1",
            "session=call-1",
            "reason=\"forbidden\"",
        ] {
            assert!(text.contains(part), "{part} missing in {text}");
        }
    }

    #[test]
    fn somebody_who_cannot_be_heard_is_one_warning_with_the_refusal_word() {
        let text = logged(|| hears_partly("room-1", "call-1", 1));
        assert_eq!(text.lines().count(), 1, "{text}");
        for part in [
            "WARN",
            "Hosted assistant cannot hear somebody in the call",
            "reason=\"incompatible-capabilities\"",
            "unheard=1",
        ] {
            assert!(text.contains(part), "{part} missing in {text}");
        }
    }

    #[test]
    fn a_failed_step_names_the_step() {
        let error = Error::forbidden();
        let text = logged(|| step_failed("room-1", "call-1", Step::Selection, &error));
        assert!(text.contains("step=\"selection\""), "{text}");
        assert!(text.contains("reason=\"forbidden\""), "{text}");
        assert!(!text.contains(&error.message), "{text}");
    }

    #[test]
    fn a_code_outside_the_list_never_reaches_the_log() {
        let code = "wss://provider.example.invalid/call-secret";
        let text = logged(|| {
            stopped("room-1", "call-1", Some(code), false);
            paused("room-1", "call-1", code);
            call_stopped("delivery-1", code);
            step_failed(
                "room-1",
                "call-1",
                Step::ProviderCall,
                &Error::new(code, "the provider said something private"),
            );
        });
        assert_eq!(text.lines().count(), 4, "{text}");
        assert!(!text.contains("provider.example"), "{text}");
        assert!(!text.contains("private"), "{text}");
        assert_eq!(text.matches("reason=\"other\"").count(), 4, "{text}");
    }

    #[test]
    fn every_listed_reason_is_told_as_itself() {
        for known in REASONS {
            assert_eq!(reason(known), *known);
        }
        assert_eq!(reason(""), "other");
    }

    #[test]
    fn a_clean_finish_is_information_not_a_warning() {
        let text = logged(|| stopped("room-1", "call-1", None, false));
        assert!(text.contains("INFO"), "{text}");
        assert!(text.contains("reason=\"finished\""), "{text}");
    }

    #[test]
    fn a_session_that_ended_for_everybody_has_its_own_word() {
        let text = logged(|| stopped("room-1", "call-1", None, true));
        assert!(text.contains("INFO"), "{text}");
        assert!(text.contains("reason=\"session-ended\""), "{text}");
        // A problem beside an ended Session is still a warning with its word.
        let text = logged(|| stopped("room-1", "call-1", Some("provider-error"), true));
        assert!(text.contains("WARN"), "{text}");
        assert!(text.contains("reason=\"provider-error\""), "{text}");
    }
}
