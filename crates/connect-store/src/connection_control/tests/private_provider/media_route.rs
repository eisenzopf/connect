//! The installed audio route of a private provider call. Each test takes away
//! one right the audio depends on and expects this route to end with that
//! commit, not at some later read.
use super::*;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait, PrivateProviderMediaRoute};
use connect_protocol::{membership::*, messages::*, Operation, Outcome};
use std::time::{Duration, Instant};

struct Call {
    f: Fixture,
    sources: Vec<Arc<NativeMediaOrigin>>,
    candidate: Arc<NativeMediaOrigin>,
    origin: NativeConsultationOrigin,
    endpoint: String,
    context_key: String,
    context: PrivateProviderContext,
    applied: Arc<PrivateProviderApplied>,
    route: PrivateProviderMediaRoute,
    _watcher: crate::MediaAuthorizationWatcher,
}

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(2))
}

/// The provider was given `shared`, a message only the consultant could read
/// until it shared it with the caller.
fn call_with(shared: bool) -> (Call, Option<String>) {
    call_after(|f| shared.then(|| share(f)))
}

fn call() -> Call {
    call_with(false).0
}

fn settled<T>(step: impl Fn() -> crate::Result<T>) -> T {
    for _ in 0..3 {
        match step() {
            Err(e) if e.code == "authority-busy" => continue,
            done => return done.unwrap(),
        }
    }
    step().unwrap()
}

fn call_after<T>(before: impl FnOnce(&Fixture) -> T) -> (Call, T) {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let given = before(&f);
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let context_key = f
        .store
        .issue(&owner.identity_id, owner.scope, crate::now() + 600)
        .unwrap()
        .id;
    // This check answers busy when the clock reaches the next second under it.
    let context = settled(|| {
        f.store.prepare_private_provider_context(
            read(&f, &sources, &candidate, &origin),
            &context_key,
            &endpoint,
        )
    });
    let applied = Arc::new(delivered(&f, &context));
    let native = established(&f, &sources, &candidate, &origin);
    f.store.record_native_consultation_decoded(&native).unwrap();
    settled(|| f.store.complete_native_consultation(&native)).unwrap();
    let watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = f
        .store
        .install_private_provider_media_route(&context, &applied, &wait())
        .unwrap();
    assert!(route.current());
    let call = Call {
        f,
        sources,
        candidate,
        origin,
        endpoint,
        context_key,
        context,
        applied,
        route,
        _watcher: watcher,
    };
    (call, given)
}

impl Call {
    fn install(&self) -> crate::Result<PrivateProviderMediaRoute> {
        self.f
            .store
            .install_private_provider_media_route(&self.context, &self.applied, &wait())
    }
    fn operator(&self) -> crate::Actor {
        self.f.store.revalidate(&self.f.admin).unwrap()
    }
    fn identity(&self, member: usize) -> String {
        self.f
            .store
            .revalidate(&self.f.keys[member])
            .unwrap()
            .identity_id
    }
    /// The commit itself ended this route, and nothing can bring it back.
    fn assert_lost(&self) {
        assert!(self.route.ended(), "the commit left the audio route open");
        assert!(!self.route.current());
        assert!(self.install().is_err());
    }
    fn assert_kept(&self) {
        assert!(self.route.current(), "an unrelated commit ended the audio");
    }
    fn provision(&self, command: ProvisioningCommand) {
        self.f
            .store
            .execute_provisioning(&self.f.admin, command)
            .unwrap();
    }
}

fn revision(f: &Fixture) -> u64 {
    f.store
        .membership_snapshot(&f.keys[2], &f.cid)
        .unwrap()
        .revision
}

fn say(f: &Fixture, member: usize, request: &str, audience: MessageAudience) -> String {
    let Outcome::Accepted { message_id, .. } = f
        .store
        .execute(
            &f.keys[member],
            &Operation::Send {
                request_id: request.into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text(audience, "text the model may be given"),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    message_id
}

fn share(f: &Fixture) -> String {
    let own = MessageAudience::Participants(vec![f.pids[2].clone()]);
    let id = say(f, 2, "consultant-only", own);
    let MembershipOutcome::Sharing { sharing_id, .. } = f
        .store
        .execute_membership(
            &f.keys[2],
            MembershipRequest {
                operation_id: "share-with-caller".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision(f),
                change: MembershipAction::ShareHistory {
                    resources: vec![ContentRef {
                        kind: ContentKind::Message,
                        id,
                    }],
                    participants: vec![f.pids[0].clone()],
                    provenance: "history for one private call".into(),
                },
            },
        )
        .unwrap()
    else {
        panic!()
    };
    sharing_id
}

#[test]
fn a_held_writer_and_held_sql_do_not_pause_the_audio() {
    let call = call();
    let scope = AuthorityScope::conversation(&call.f.cid, AuthorityMode::Write).unwrap();
    let snapshot_read = || {
        call.f
            .store
            .try_private_provider_media_read(&call.context, &call.applied)
    };
    assert!(snapshot_read().is_ok());
    let writer = call.f.store.acquire_authority(&[scope], &wait()).unwrap();
    // The former check for every packet answers busy for the whole time.
    assert_eq!(snapshot_read().unwrap_err().code, "authority-busy");
    for _ in 0..1000 {
        assert!(call.route.current());
    }
    drop(writer);
    let sql = call.f.store.connection().unwrap();
    assert_eq!(snapshot_read().unwrap_err().code, "authority-busy");
    for _ in 0..1000 {
        assert!(call.route.current());
    }
    drop(sql);
    call.assert_kept();
}

#[test]
fn the_audio_outlives_the_short_deadline_of_one_read() {
    let call = call();
    let read = call
        .f
        .store
        .try_private_provider_media_read(&call.context, &call.applied)
        .unwrap();
    assert!(read.expires_at() <= crate::now() + 5);
    drop(read);
    // The context credential lasts ten minutes and the signing key is shorter.
    assert!(call.route.expires_at() > crate::now() + 30);
    let until = Instant::now() + Duration::from_secs(6);
    while Instant::now() < until {
        assert!(call.route.current());
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_new_message_does_not_end_the_audio() {
    let call = call();
    let everyone = call.f.pids.clone();
    say(&call.f, 1, "later", MessageAudience::Participants(everyone));
    call.assert_kept();
}

#[test]
fn a_rolled_back_change_gives_the_audio_back() {
    let call = call();
    {
        let c = call.f.change_fixture();
        c.execute_batch("SAVEPOINT refused").unwrap();
        c.execute(
            "UPDATE private_provider_contexts SET closed_at=1 WHERE delivery_id=?1",
            [call.context.delivery_id()],
        )
        .unwrap();
        c.execute_batch("ROLLBACK TO refused; RELEASE refused")
            .unwrap();
    }
    call.assert_kept();
}

#[test]
fn losing_the_context_credential_ends_the_audio() {
    let call = call();
    call.f
        .store
        .revoke(&call.operator(), &call.context_key)
        .unwrap();
    call.assert_lost();
}

#[test]
fn losing_a_members_credential_ends_the_audio() {
    for member in [0, 1, 2] {
        let call = call();
        call.f
            .store
            .revoke(&call.operator(), &call.f.keys[member])
            .unwrap();
        call.assert_lost();
    }
}

#[test]
fn losing_a_private_members_identity_ends_the_audio() {
    for member in [0, 2] {
        let call = call();
        call.provision(ProvisioningCommand::RevokeIdentity {
            operation_id: "identity-lost".into(),
            identity_id: call.identity(member),
            expected_revision: 0,
        });
        call.assert_lost();
    }
}

#[test]
fn a_private_member_leaving_ends_the_audio() {
    for member in [0, 2] {
        let call = call();
        call.f
            .store
            .execute_membership(
                &call.f.keys[member],
                MembershipRequest {
                    operation_id: "leave".into(),
                    conversation_id: call.f.cid.clone(),
                    expected_revision: revision(&call.f),
                    change: MembershipAction::Leave {},
                },
            )
            .unwrap();
        call.assert_lost();
    }
}

#[test]
fn losing_shared_history_the_provider_was_given_ends_the_audio() {
    let (call, sharing) = call_with(true);
    call.f
        .store
        .execute_membership(
            &call.f.keys[2],
            MembershipRequest {
                operation_id: "stop-sharing".into(),
                conversation_id: call.f.cid.clone(),
                expected_revision: revision(&call.f),
                change: MembershipAction::RevokeHistoryShare {
                    sharing_id: sharing.unwrap(),
                },
            },
        )
        .unwrap();
    call.assert_lost();
}

#[test]
fn deleting_a_record_the_provider_was_given_ends_the_audio() {
    let (call, (uuid, scope)) = call_after(record_custody::ready_shared_record);
    let store = &call.f.store;
    let record = store
        .read_record(&scope, Some(&uuid), None, None)
        .unwrap()
        .unwrap();
    let handle = record.handle.clone();
    drop(record);
    call.assert_kept();
    store
        .mutate_record(
            &scope,
            "delete-given-record",
            crate::records::RecordMutationKind::Delete,
            "delete-given-record-fingerprint",
            &handle,
            |_| Ok(None),
        )
        .unwrap()
        .unwrap();
    call.assert_lost();
}

#[test]
fn withdrawing_the_provider_endpoint_ends_the_audio() {
    let call = call();
    call.provision(ProvisioningCommand::RevokeEndpoint {
        operation_id: "endpoint-withdrawn".into(),
        endpoint_id: call.endpoint.clone(),
        expected_revision: 1,
    });
    call.assert_lost();
}

#[test]
fn losing_the_provider_device_ends_the_audio() {
    let call = call();
    call.provision(ProvisioningCommand::RevokeDevice {
        operation_id: "device-withdrawn".into(),
        device_id: "private-provider-device".into(),
        expected_revision: 0,
    });
    call.assert_lost();
}

#[test]
fn a_private_members_call_ending_ends_the_audio() {
    for private in [true, false] {
        let call = call();
        let origin = if private {
            &call.candidate
        } else {
            &call.sources[0]
        };
        call.f.retire_offer(origin);
        call.assert_lost();
    }
}

#[test]
fn ending_the_session_ends_the_audio() {
    let call = call();
    call.f
        .store
        .execute(
            &call.f.keys[0],
            &Operation::SessionEnd {
                request_id: "end".into(),
                conversation_id: call.f.cid.clone(),
                session_id: "session".into(),
                reason: None,
            },
        )
        .unwrap();
    call.assert_lost();
}

#[test]
fn a_closed_provider_call_ends_the_audio() {
    let call = call();
    call.f
        .store
        .record_private_provider_closed(&call.applied)
        .unwrap();
    call.assert_lost();
}

#[test]
fn audio_before_completion_ends_with_the_request_and_can_be_installed_again() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let applied = Arc::new(delivered(&f, &context));
    let native = established(&f, &sources, &candidate, &origin);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let install = || {
        f.store
            .install_private_provider_media_route(&context, &applied, &wait())
            .unwrap()
    };
    let early = install();
    assert!(early.expires_at() <= origin.request().expires_at);
    f.store.record_native_consultation_decoded(&native).unwrap();
    settled(|| f.store.complete_native_consultation(&native)).unwrap();
    assert!(early.current(), "completion must not cut the audio");
    let settled = install();
    assert!(settled.expires_at() > early.expires_at());
    assert!(early.current() && settled.current());
    assert!(origin.record_id() == context.consultation_record_id());
}
