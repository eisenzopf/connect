use super::*;

/// A telephone target's audio rights under the snapshot's context, as the
/// telephone adapter derives them (`ControlFacts::role` = context role).
fn phone_may_send_audio(context: &ReplaceContext) -> bool {
    use connect_media::replace::live::LiveRoute;
    use connect_media::replace::telephone::{
        control_authority, ControlFacts, ControlScope, Member, Target,
    };
    let route = LiveRoute {
        route_ref: "route-1".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-1".into()),
        credential_id: "route-cred".into(),
        identity_id: context.target_route_owner_id.clone(),
        recipients: [context.identity_id.clone(), "retained".into()]
            .into_iter()
            .collect(),
        expires_at: i64::MAX,
        sip_authority: "pbx.example".into(),
    };
    let member = Member {
        identity_id: context.identity_id.clone(),
        participant_id: context.participant_id.clone(),
        epoch: context.membership_epoch,
    };
    let grant = control_authority(
        &route,
        &ControlScope {
            now: 1000,
            stopping: false,
            cancelled: false,
            committed: false,
            expired: false,
            has_plan: false,
            intent_matches: true,
            conversation_id: context.conversation_id.clone(),
            session_id: context.session_id.clone(),
            same_operator_credential: true,
        },
        &ControlFacts {
            conversation_id: context.conversation_id.clone(),
            session_id: context.session_id.clone(),
            target_principal_id: context.target_route_owner_id.clone(),
            target_principal_expired: false,
            source: member.clone(),
            role: context.role.clone(),
            source_receives_audio: true,
            source_sends_audio: true,
        },
        context,
        &Target {
            route_credential_id: route.credential_id.clone(),
            retained_identity_id: "retained".into(),
            route_owner_id: context.target_route_owner_id.clone(),
            member,
            endpoint_id: context.target_endpoint_id.clone(),
            device_id: context.target_device_id.clone(),
            destination: route.destination(&context.target_address),
        },
    )
    .expect("authorized telephone target");
    grant.may_send_audio
}

fn telephone(device: &str) -> connect_media::replace::TargetEndpoint {
    connect_media::replace::TargetEndpoint {
        transport: connect_protocol::provisioning::EndpointTransport::Telephone,
        address: "1001".into(),
        secret_ref: Some("route-1".into()),
        ..endpoint(device)
    }
}

/// E-c fix (validator, security): the snapshot's role is the Session role
/// the owner's projection holds, never the attachment's presence. An
/// observer moved to a phone cannot send audio; a speaker can; and with no
/// projected role there is no membership and no context at all.
#[tokio::test]
async fn an_observer_moved_to_a_phone_cannot_send_audio() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    owner.project_role(c("laptop"), "observer");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-observer"))
        .unwrap();
    let original = o("op-observer");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));

    let live = r.carriers.snapshot(Some(&original));
    let membership = live.membership.clone().unwrap();
    assert_eq!(membership.role, "observer", "the Session role");
    assert!(membership.present, "attachment presence is separate");
    let context = live.context.clone().unwrap();
    assert_eq!(context.role, "observer");
    assert!(
        !phone_may_send_audio(&context),
        "an observer sends no audio"
    );
    // Every other reader of the role sees the same Session role.
    let target = crate::session_runtime::replace_media_adapter::target_member(
        &live,
        "idn-alice",
        "cnv",
        connect_protocol::provisioning::IdentityKind::Human,
    )
    .unwrap();
    assert_eq!(target.role, "observer");
    let c2 =
        crate::session_runtime::replace_media_adapter::owner_member(&live, "idn-alice").unwrap();
    assert!(c2.present);

    // The registry projects speaker: the same move may send audio.
    owner.project_role(c("laptop"), "speaker");
    let speaker = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(speaker.role, "speaker");
    assert!(phone_may_send_audio(&speaker));

    // Counter: presence never stands in for the role. Without a projected
    // role the owner holds no membership, so there is no context to act on.
    owner.project_detach(r.slot, &c("laptop")).unwrap();
    owner
        .turn(r.slot, |s| {
            let _ = s.attach(c("laptop"), p("alice"));
            ((), Vec::new())
        })
        .unwrap();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    let unroled = r.carriers.snapshot(Some(&original));
    assert!(unroled.membership.is_none());
    assert!(unroled.context.is_none());
    r.stop.cancel();
}

/// E-c fix (validator, security): a demotion to observer during a replace
/// takes effect. The role change reaches the owner's projection and the
/// replace as OwnerEvent::RoleChanged carrying the Session role, and the
/// phone may no longer send audio.
#[tokio::test]
async fn a_participant_demoted_to_observer_mid_replace_cannot_send_audio_from_the_phone() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-demote"))
        .unwrap();
    let original = o("op-demote");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
    let before = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(before.role, "speaker");
    assert!(phone_may_send_audio(&before));

    r.replacer.role_changed(&c("laptop"), "cnv", 2, "observer");
    assert_eq!(
        r.media.roles.lock().unwrap().as_slice(),
        &[("observer".to_owned(), Some("observer".to_owned()))],
        "the event carries the Session role and the snapshot already has it"
    );
    let after = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(after.role, "observer");
    assert!(!phone_may_send_audio(&after), "demoted: no audio");

    // Counter: a change for a connection the owner has not projected
    // reaches no replace and projects nothing.
    r.replacer.role_changed(&c("stranger"), "cnv", 2, "speaker");
    assert_eq!(r.media.roles.lock().unwrap().len(), 1);
    assert_eq!(owner.role_of(&c("stranger")), None);
    r.stop.cancel();
}

/// For E-d (C4): a telephone replace's snapshot carries the telephone
/// context (bound telephone endpoint), the owner-filled route and the
/// owner's lease generations; an unknown replace takes no route.
#[tokio::test]
async fn the_snapshot_carries_the_telephone_context_route_and_leases() {
    use connect_media::replace::live::LiveRoute;
    use connect_media::replace::LeaseKind;
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-phone"))
        .unwrap();
    let original = o("op-phone");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
    let route = LiveRoute {
        route_ref: "route-1".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-1".into()),
        credential_id: "route-cred".into(),
        identity_id: "idn-alice".into(),
        recipients: ["idn-alice".to_owned()].into(),
        expires_at: i64::MAX,
        sip_authority: "pbx.example".into(),
    };
    assert!(r.carriers.set_route(&original, route.clone()));
    assert!(!r.carriers.set_route(&o("op-unknown"), route.clone()));
    let lease = r
        .carriers
        .leases
        .lock()
        .unwrap()
        .issue(LeaseKind::Target, original.as_str());
    let live = r.carriers.snapshot(Some(&original));
    let context = live.context.clone().unwrap();
    assert_eq!(
        context.target_transport,
        connect_protocol::provisioning::EndpointTransport::Telephone
    );
    assert_eq!(context.target_secret_ref.as_deref(), Some("route-1"));
    assert_eq!(live.route, Some(route));
    assert!(live.current(&lease), "the owner's lease generation");
    assert!(connect_media::replace::telephone::authorizes(
        live.route.as_ref().unwrap(),
        &context,
        0
    ));
    r.stop.cancel();
}

/// Project a phone attachment the way phone attach paths do (one value,
/// role included), or without a role when `role` is None.
fn attach_phone(r: &Rig, phone: &str, participant: &str, role: Option<&str>) {
    let owner = r.replacer.owner();
    let key = SessionKey {
        tenant: TenantId::new("tnt").unwrap(),
        session: SessionId::new("ses").unwrap(),
    };
    let public = format!("conn-{phone}");
    let identity = format!("idn-{participant}");
    match role {
        Some(role) => {
            owner
                .project_attachment(crate::session_runtime::Attachment {
                    key,
                    connection: c(phone),
                    participant: p(participant),
                    membership_epoch: 1,
                    public: &public,
                    conversation: "cnv",
                    topology_revision: 1,
                    identity: &identity,
                    role,
                })
                .unwrap();
        }
        None => {
            let slot = owner
                .project_attach(key, c(phone), p(participant), 1, "cnv", 1)
                .unwrap();
            owner.project_owner(c(phone), &public, &identity, slot, "cnv");
        }
    }
}

fn phone_submit(phone: &str, participant: &str, operation: &str) -> (ReplaceGrant, ReplaceSubmit) {
    let identity = format!("idn-{participant}");
    let grant = ReplaceGrant {
        engagement: connect_session_runtime::SessionEngagement::Active,
        identity: identity.clone(),
        participant_identity: identity.clone(),
        target_identity: identity.clone(),
        ..grant()
    };
    let mut submit = scoped(operation);
    submit.key.owner = identity.clone();
    submit.participant = p(participant);
    submit.old = c(phone);
    submit.new = c(&format!("{phone}-next"));
    submit.recipients = vec![identity];
    if let Some(request) = submit.scope.request.as_mut() {
        request.connection_id = Some(format!("conn-{phone}"));
    }
    (grant, submit)
}

/// Validator point 1: a replace whose source is a phone carries the role
/// the phone attach projected. A speaker's phone-source replace proceeds
/// (context filled, audio allowed); an observer's cannot send audio; a
/// phone attached without a role has no membership and no context.
#[tokio::test]
async fn a_phone_source_replace_carries_the_phone_attach_role() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    for (phone, participant, role, audio) in [
        ("pstn-carol", "carol", Some("speaker"), Some(true)),
        ("pstn-dave", "dave", Some("observer"), Some(false)),
        ("pstn-erin", "erin", None, None),
    ] {
        attach_phone(&r, phone, participant, role);
        let operation = format!("op-{participant}");
        let (grant, submit) = phone_submit(phone, participant, &operation);
        r.replacer.submit(r.slot, &grant, submit).unwrap();
        let original = o(&operation);
        r.replacer.accepted(r.slot, &original).await.unwrap();
        assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
        let live = r.carriers.snapshot(Some(&original));
        match audio {
            Some(may_send) => {
                let context = live.context.expect("phone source with its role");
                assert_eq!(Some(context.role.as_str()), role);
                assert_eq!(context.source_connection_id, format!("conn-{phone}"));
                assert_eq!(phone_may_send_audio(&context), may_send, "{participant}");
            }
            None => {
                assert!(live.membership.is_none(), "no role, no membership");
                assert!(live.context.is_none(), "refused: nothing to act on");
            }
        }
    }
    r.stop.cancel();
}

#[tokio::test]
async fn telephone_context_needs_the_committed_handle_for_this_principal_and_operation() {
    let r = rig();
    let owner = r.replacer.owner();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    let operation = "op-await-accept";
    let submit = scoped(operation);
    let key = submit.key.clone();
    let original = o(operation);
    r.sink.hold_accept.store(true, Ordering::Release);
    r.sink.hold();
    let result = r.replacer.submit(r.slot, &grant(), submit);
    let bound = r.carriers.bind_target(&original, telephone("dev-phone"));
    let before = r.carriers.snapshot(Some(&original));
    r.sink.release();
    result.unwrap();
    assert!(bound);
    assert!(before.origin.is_none() && before.context.is_none());

    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();
    let after = r.carriers.snapshot(Some(&original));
    let origin = after.origin.unwrap();
    assert_eq!(origin.request.operation_id, operation);
    assert_ne!(origin.request.operation_id, original.as_str());
    assert_eq!(origin.record_id, accepted.record_id);
    assert_eq!(
        after.context.unwrap().operation_record_id,
        accepted.record_id
    );
    for foreign in [
        crate::session_runtime::durable_sink::replacement_id(
            KEYS.tenant,
            KEYS.principal + 1,
            operation,
        )
        .unwrap(),
        OriginalId::new(operation).unwrap(),
    ] {
        let other = r.carriers.snapshot(Some(&foreign));
        assert!(other.origin.is_none() && other.context.is_none());
    }
    let current = r.sink.memory.record(&key).unwrap().accepted;
    let mut stale = current.clone();
    stale.accepted_revision += 1;
    let mut unrelated = current.clone();
    unrelated.record_id.push_str("-other");
    for wrong in [stale, unrelated] {
        assert_eq!(
            r.sink.memory.finish(&wrong, &Finish::Unknown, &[]),
            Err(DurableError::NotOpen)
        );
    }
    assert_eq!(r.sink.memory.record(&key).unwrap().accepted, current);
    assert_eq!(r.sink.writes().finishes, 0);
    r.stop.cancel();
}
