use super::*;

#[tokio::test]
async fn submission_reuses_the_resolved_installation_without_rekeying_the_business_tenant() {
    let r = rig();
    let mut request = submit("separate", 60_000);
    request.key.tenant = "business".into();
    let mut valid = grant();
    valid.tenant = request.key.tenant.clone();
    let mut wrong_installation = valid.clone();
    wrong_installation.session.tenant = TenantId::new("business").unwrap();
    assert_eq!(
        r.replacer
            .submit(r.slot, &wrong_installation, request.clone()),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    let durable = request.key.clone();
    r.replacer.submit(r.slot, &valid, request).unwrap();
    prepared(&r, "separate").await;
    assert_eq!(r.sink.writes().accepts, 1);
    assert!(r.sink.memory.record(&durable).is_some());
    r.stop.cancel();
}

#[tokio::test]
async fn stale_topology_and_foreign_scope_reserve_nothing_and_never_attach_a_candidate() {
    let r = rig();
    for (wrong, refusal) in [
        ("tenant", ReplaceRefusal::Forbidden),
        ("session", ReplaceRefusal::Forbidden),
        ("conversation", ReplaceRefusal::Forbidden),
        ("missing revision", ReplaceRefusal::Invalid),
        ("revision", ReplaceRefusal::Conflict),
    ] {
        let mut request = submit("scope", 60_000);
        match wrong {
            "tenant" => request.key.tenant = "other".into(),
            "session" => request.session = "other".into(),
            "conversation" => request.conversation = "other".into(),
            "missing revision" => request.named.expected_revision = None,
            _ => request.named.expected_revision = Some(2),
        }
        assert_eq!(
            r.replacer.submit(r.slot, &grant(), request),
            Err(refusal),
            "{wrong}"
        );
        assert_eq!(r.sink.writes(), Writes::default());
        assert!(r
            .replacer
            .owner()
            .read(r.slot, |s| s.attachment(&c("phone")).is_none()
                && s.receipt_count() == 0)
            .unwrap());
    }
    r.replacer
        .submit(r.slot, &grant(), submit("scope", 60_000))
        .unwrap();
    prepared(&r, "scope").await;
    let mut expired = grant();
    expired.credential_expires_at = Some(0);
    assert_eq!(
        r.replacer.submit(r.slot, &expired, submit("scope", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes().accepts, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn a_role_projection_cannot_roll_back_the_topology_or_change_conversation() {
    let r = rig();
    let owner = r.replacer.owner();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    r.replacer.role_changed(&c("laptop"), "cnv", 9, "observer");
    r.replacer.role_changed(&c("laptop"), "cnv", 8, "speaker");
    r.replacer
        .role_changed(&c("laptop"), "another", 10, "speaker");
    assert_eq!(owner.read(r.slot, |s| s.topology_revision()).unwrap(), 9);
    assert_eq!(owner.role_of(&c("laptop")).as_deref(), Some("observer"));
    assert_eq!(
        r.replacer
            .submit(r.slot, &grant(), submit("old-revision", 60_000)),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    r.stop.cancel();
}

#[tokio::test]
async fn target_resolves_the_accepted_record_only_during_its_live_window() {
    let r = accepted_rig("record-check").await;
    let original = o("record-check");
    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.replacer.find_record("record-check").is_none());
    assert!(r.replacer.find_record(original.as_str()).is_none());
    assert!(r.replacer.find_record("foreign-record").is_none());
    let (key, id, slot, _) = r.replacer.find_record(&accepted.record_id).unwrap();
    assert_eq!(id, original);
    assert_eq!(key, submit("record-check", 60_000).key);
    assert_eq!(slot, r.slot);
    let name = format!("replacement_{}", accepted.record_id);
    assert!(r.replacer.reserves_connection(&name));
    assert!(!r.replacer.reserves_connection(&accepted.record_id));
    assert!(!r.replacer.reserves_connection("replacement_foreign-record"));
    r.replacer.cancel(slot, &id);
    assert!(r.replacer.find_record(&accepted.record_id).is_none());
    // An ordinary connection cannot take the name of a cancelled move.
    assert!(r.replacer.reserves_connection(&name));
    eventually("cancel settled", || finished(&r, "record-check").is_some()).await;
    r.replacer.forget(&id);
    assert!(r.replacer.find(&key).is_none());
    assert!(r.replacer.find_record(&accepted.record_id).is_none());
    assert!(!r.replacer.reserves_connection(&name));
    assert_eq!(
        r.replacer.stored(&key).unwrap().unwrap().accepted.record_id,
        accepted.record_id
    );
    r.stop.cancel();
}

#[tokio::test]
async fn a_chosen_connection_name_stays_reserved_until_its_move_completes() {
    for completes in [false, true] {
        let r = rig();
        let mut command = submit("chosen", 60_000);
        command.scope.candidate = Some("my-device".into());
        r.replacer.submit(r.slot, &grant(), command).unwrap();
        assert!(r.replacer.reserves_connection("my-device"));
        assert!(!r.replacer.reserves_connection("another-device"));
        prepared(&r, "chosen").await;
        if completes {
            let plan = ready_and_cut(&r, "chosen").await;
            publish_observation(&r, &plan.attempt);
        } else {
            r.replacer.cancel(r.slot, &o("chosen"));
        }
        eventually("settled", || finished(&r, "chosen").is_some()).await;
        // The new connection holds the name itself once the move completed.
        assert_eq!(r.replacer.reserves_connection("my-device"), !completes);
        r.replacer.forget(&o("chosen"));
        assert!(!r.replacer.reserves_connection("my-device"));
        r.stop.cancel();
    }
}
