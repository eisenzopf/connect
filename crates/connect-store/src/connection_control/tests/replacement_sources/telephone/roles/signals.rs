//! Named signals on a telephone the running Session installed itself. The live
//! line names it; the route, the member and the endpoint are read every time.
use super::*;
use crate::{
    InstalledTelephone, InstalledTelephoneOrigin, SipSignalOrigin, TelephoneSignalDirection,
};
use TelephoneSignalDirection::{FromTelephone, ToTelephone};

struct Phone {
    /// Whose phone it is, by place in the fixture's keys and connections.
    member: usize,
    f: Fixture,
    scope: Arc<RuntimeControllerMembership>,
    sources: Vec<Arc<crate::NativeMediaOrigin>>,
    endpoint: String,
    route: String,
}
impl Phone {
    fn new() -> Self {
        let (f, _, _, _, sources) = fixture_with_sources();
        // Tones need their own permission on the other member's device.
        let mut allowed = f.store.revalidate(&f.keys[1]).unwrap().scope.operations;
        allowed.extend(["dtmf.send".into(), "dtmf.receive".into()]);
        f.set_operations(&f.keys[1], &allowed);
        Self::on(f, sources, None)
    }
    /// The phone's line under `account`, or under one that may do everything.
    fn on(
        mut f: Fixture,
        sources: Vec<Arc<crate::NativeMediaOrigin>>,
        account: Option<Scope>,
    ) -> Self {
        f.install_signal_writer();
        let (endpoint, mut route) = destination(&f);
        if let Some(account) = account {
            let owner = f.store.revalidate(&route).unwrap().identity_id;
            let until = crate::now() + 600;
            route = f.store.issue(&owner, account, until).unwrap().id;
        }
        let scope = Arc::new(acquire(&f, &sources, &endpoint));
        Self {
            member: 0,
            f,
            scope,
            sources,
            endpoint,
            route,
        }
    }
    fn facts(&self) -> InstalledTelephone {
        let moved = &self.sources[self.member];
        InstalledTelephone {
            record_id: "moved-operation".into(),
            connection_id: "conn_moved_phone".into(),
            runtime_connection_id: "moved-runtime".into(),
            sip_call_id: "moved-call".into(),
            conversation_id: self.f.cid.clone(),
            session_id: moved.session_id().into(),
            participant_id: moved.participant_id().into(),
            membership_epoch: moved.membership_epoch(),
            generation: moved.generation() + 1,
            identity_id: self
                .f
                .store
                .revalidate(&self.f.keys[self.member])
                .unwrap()
                .identity_id,
            route_credential_id: self.route.clone(),
            codec: "PCMU".into(),
            receiver_revision: 2,
        }
    }
    fn install(&self, facts: InstalledTelephone) -> Result<Arc<InstalledTelephoneOrigin>> {
        let store = &self.f.store;
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
        let (_, credential) = store.observe_runtime_telephone_route(&self.route, &wait)?;
        let endpoint = store
            .endpoint_directory()?
            .verified(&self.endpoint)
            .ok_or_else(Error::forbidden)?;
        store.installed_telephone_origin(facts, self.scope.clone(), credential, endpoint)
    }
    fn read(
        &self,
        origin: &Arc<InstalledTelephoneOrigin>,
        native: &Arc<crate::NativeMediaOrigin>,
        direction: TelephoneSignalDirection,
    ) -> Result<bool> {
        self.f
            .store
            .try_sip_native_signal_read(
                &SipSignalOrigin::Installed(origin.clone()),
                native.clone(),
                direction,
            )
            .map(|read| read.current())
    }
}
fn refused<T>(result: Result<T>) {
    assert_eq!(result.err().expect("refused").code, "forbidden");
}

#[test]
fn a_moved_phone_exchanges_named_signals_with_the_other_member() {
    let p = Phone::new();
    let origin = p.install(p.facts()).unwrap();
    for direction in [ToTelephone, FromTelephone] {
        assert!(p.read(&origin, &p.sources[1], direction).unwrap());
    }
}

/// Controller admission sees the moved phone and its pair in the mounted
/// runtime. This is an authority check only, not a claim of physical cutover.
#[test]
fn taking_back_a_moved_phone_requires_its_exact_pair_and_live_route() {
    let p = Phone::new();
    let store = &p.f.store;
    let installed = p.install(p.facts()).unwrap();
    let source = crate::MoveOrigin::Installed(installed.clone());
    assert!(source.same(&source.clone()));
    assert!(!source.same(&crate::MoveOrigin::Installed(p.install(p.facts()).unwrap())));
    let id = endpoint(&p.f, vec!["audio".into()], "takeback");
    let actor = store.revalidate(&key(&p.f)).unwrap();
    let target = store.endpoint_directory().unwrap().verified(&id).unwrap();
    let pair = RuntimeController {
        source,
        retained: p.sources[1].clone().into(),
        tenant: target.tenant.clone(),
        durable_keys: (1, 2),
        initiator: actor.identity_id.clone(),
        retained_owner: store.revalidate(&p.f.keys[1]).unwrap().identity_id,
        candidate: None,
        target,
    };
    let command = TransitionCommand {
        operation_id: "move-from-phone".into(),
        conversation_id: p.f.cid.clone(),
        session_id: pair.source.session_id().into(),
        connection_id: Some(pair.source.connection_id().into()),
        expected_revision: view(&p.f).topology_revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(id),
            candidate_connid: None,
            retained_connid: pair.retained.connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let mut wrong = pair.clone();
    let mut facts = p.facts();
    facts.membership_epoch += 1;
    wrong.source = crate::MoveOrigin::Installed(p.install(facts).unwrap());
    let mut stale = pair.clone();
    let mut facts = p.facts();
    facts.generation += 1;
    stale.source = crate::MoveOrigin::Installed(p.install(facts).unwrap());
    let check = |pair| store.runtime_controller_membership(&actor, &command, pair);
    {
        let _held = store.connection().unwrap();
        assert!(check(&pair).unwrap().current());
        refused(check(&wrong));
        refused(check(&stale));
    }
    let admin = store.revalidate(&p.f.admin).unwrap();
    store.revoke(&admin, &p.route).unwrap();
    assert!(!installed.current());
    refused(check(&pair));
}

/// The names in an origin select rows. They never lend one member's phone to
/// another, or a phone in one Session to a sender in a different one.
#[test]
fn a_phone_named_for_another_member_or_session_is_refused() {
    type Change = fn(&Phone, &mut InstalledTelephone);
    let changes: [Change; 4] = [
        |p, f| f.participant_id = p.f.pids[2].clone(),
        |_, f| f.membership_epoch += 1,
        |_, f| f.session_id = "another-session".into(),
        |_, f| f.conversation_id = "another-conversation".into(),
    ];
    let p = Phone::new();
    for change in changes {
        let mut facts = p.facts();
        change(&p, &mut facts);
        let origin = p.install(facts).unwrap();
        refused(p.read(&origin, &p.sources[1], ToTelephone));
    }
    let mut facts = p.facts();
    facts.identity_id = p.f.store.revalidate(&p.f.keys[1]).unwrap().identity_id;
    refused(p.install(facts));
    let origin = p.install(p.facts()).unwrap();
    // The moved member's own old device, and a member of a different call.
    refused(p.read(&origin, &p.sources[0], ToTelephone));
    let elsewhere = Phone::new();
    refused(p.read(&origin, &elsewhere.sources[1], ToTelephone));
    assert!(p.read(&origin, &p.sources[1], ToTelephone).unwrap());
}

/// Each loss vetoes the origin already in hand, so a lookup made before it
/// cannot pass the check made just before the tone is written.
#[test]
fn an_origin_found_before_a_loss_cannot_pass_the_final_check() {
    type Loss = fn(&Phone);
    let losses: [(&str, Loss); 4] = [
        ("route credential", |p| {
            let admin = p.f.store.revalidate(&p.f.admin).unwrap();
            p.f.store.revoke(&admin, &p.route).unwrap();
        }),
        ("telephone device", |p| {
            p.f.store
                .execute_provisioning(
                    &p.f.admin,
                    ProvisioningCommand::RevokeDevice {
                        operation_id: "revoke-moved-phone".into(),
                        device_id: "telephone-device".into(),
                        expected_revision: 0,
                    },
                )
                .unwrap();
        }),
        ("moved member", |p| {
            leave(&p.f, 0, view(&p.f).topology_revision)
        }),
        ("other member", |p| {
            leave(&p.f, 1, view(&p.f).topology_revision)
        }),
    ];
    for (name, lose) in losses {
        let p = Phone::new();
        let origin = p.install(p.facts()).unwrap();
        assert!(p.read(&origin, &p.sources[1], ToTelephone).unwrap());
        lose(&p);
        assert!(!origin.current(), "{name}");
        assert!(
            p.read(&origin, &p.sources[1], ToTelephone).is_err(),
            "{name}"
        );
    }
}

/// Whether the phone and a device may exchange tones, in both directions.
fn exchange(
    p: &Phone,
    phone: &Arc<InstalledTelephoneOrigin>,
    native: &Arc<crate::NativeMediaOrigin>,
) -> [bool; 2] {
    [ToTelephone, FromTelephone].map(|direction| match p.read(phone, native, direction) {
        Ok(current) => current,
        Err(error) => {
            assert_eq!(error.code, "forbidden");
            false
        }
    })
}

/// Each key needs two rights, the sender's to send and the receiver's to
/// receive. Every pair of accounts is tried. No right about sound is given to
/// the phone's account or left to the device, and none is asked for.
#[test]
fn each_direction_of_a_moved_phones_keys_needs_both_named_rights_and_none_for_sound() {
    const RIGHTS: [&[&str]; 4] = [
        &[],
        &["dtmf.send"],
        &["dtmf.receive"],
        &["dtmf.send", "dtmf.receive"],
    ];
    let scope = |names: &[&str]| Scope {
        operations: names.iter().map(|name| name.to_string()).collect(),
        recipients: vec!["*".into()],
    };
    for account in RIGHTS {
        let mut names = vec!["sip_dial"];
        names.extend(account);
        let (f, _, _, _, sources) = fixture_with_sources();
        let p = Phone::on(f, sources, Some(scope(&names)));
        let phone = p.install(p.facts()).unwrap();
        for device in RIGHTS {
            let mut names = vec!["conversation.get", "subscribe"];
            names.extend(device);
            p.f.set_operations(&p.f.keys[1], &scope(&names).operations);
            let may = |who: &[&str], right: &str| who.contains(&right);
            assert_eq!(
                exchange(&p, &phone, &p.sources[1]),
                [
                    may(device, "dtmf.send") && may(account, "dtmf.receive"),
                    may(account, "dtmf.send") && may(device, "dtmf.receive"),
                ],
                "phone {account:?}, device {device:?}"
            );
        }
    }
}

/// Whoever may not reach the other person sends them no key and gets none,
/// whichever of the two it is. A line whose account may not reach the other
/// person can't wait for them either. A device that may not reach the mover
/// is stopped one step earlier: its sound is refused, so it has no
/// connection that could carry a key.
#[test]
fn a_moved_phone_and_a_device_that_may_not_reach_each_other_exchange_no_keys() {
    let fixture = |device_reaches: bool| {
        let mut f = Fixture::new();
        let member = |who: usize| f.store.revalidate(&f.keys[who]).unwrap();
        let (mover, other) = (member(0), member(1));
        let mut device = other.scope.clone();
        device
            .operations
            .extend(["dtmf.send".into(), "dtmf.receive".into()]);
        // A device needs to reach everybody in the call to have sound there.
        device.recipients = (0..f.keys.len())
            .map(|who| member(who).identity_id)
            .filter(|who| device_reaches || *who != mover.identity_id)
            .collect();
        let until = crate::now() + 600;
        f.keys[1] = f.store.issue(&other.identity_id, device, until).unwrap().id;
        (f, mover.identity_id, other.identity_id)
    };
    let source =
        |f: &Fixture, who| crate::connection_control::tests::consultation_reads::ready(f, who);
    for phone_reaches in [true, false] {
        let (f, mover, other) = fixture(true);
        let sources = vec![source(&f, 0), source(&f, 1)];
        f.engage_session();
        let mut account = Scope::operator();
        account.recipients = vec![mover];
        if phone_reaches {
            account.recipients.push(other.clone());
        }
        let p = Phone::on(f, sources, Some(account));
        let phone = p.install(p.facts()).unwrap();
        let name = format!("phone reaches: {phone_reaches}");
        assert_eq!(
            exchange(&p, &phone, &p.sources[1]),
            [phone_reaches; 2],
            "{name}"
        );
        let directory = p.f.store.endpoint_directory().unwrap();
        let tenant = &directory.verified(&p.endpoint).unwrap().tenant;
        let waits = phone.consults_for(&p.f.store, tenant, &other);
        assert_eq!(waits.is_ok(), phone_reaches, "{name}");
    }

    let (f, ..) = fixture(false);
    let _mover = source(&f, 0);
    let refused = f
        .store
        .admit_native_offer_preflight_refusal_authority(
            &f.native_request_for(1, 600, "device-out-of-reach"),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .err()
        .expect("a device out of reach of the mover was given sound");
    assert_eq!(refused.code, "forbidden");
}

/// Two people talk in private while a third waits on a phone. Every digit is
/// checked again just before it is sent, so this same check also stops a tone
/// chosen before the private talk opened, and one still waiting at its end.
#[test]
fn a_phone_on_hold_exchanges_no_tones_with_a_private_pair() {
    use crate::connection_control::tests::{consultation_audiences, consultation_returns};
    const NO: [bool; 2] = [false; 2];
    const YES: [bool; 2] = [true; 2];
    let (primary, held, candidate) = (0, 1, 3);
    let (f, sources, consulted, root, execution) =
        consultation_audiences::unprepared_fixture(IdentityKind::Human, false);
    for member in [primary, 2] {
        let mut allowed = f
            .store
            .revalidate(&f.keys[member])
            .unwrap()
            .scope
            .operations;
        allowed.extend(["dtmf.send".into(), "dtmf.receive".into()]);
        f.set_operations(&f.keys[member], &allowed);
    }
    let (endpoint, route) = destination_of(&f, held);
    f.engage_session();
    let scope = Arc::new(acquire_for(&f, [held, primary], &sources, &endpoint));
    let mut p = Phone {
        member: held,
        f,
        scope,
        sources,
        endpoint,
        route,
    };
    let phone = p.install(p.facts()).unwrap();
    assert_eq!(
        exchange(&p, &phone, &p.sources[primary]),
        YES,
        "public call"
    );
    assert_eq!(
        exchange(&p, &phone, &consulted),
        NO,
        "invited, not yet talking"
    );

    let (receipt, ()) =
        consultation_audiences::establish(&p.f, &p.sources, &consulted, &root, |_, _, _, _, _| ());
    assert_eq!(exchange(&p, &phone, &p.sources[primary]), NO, "talk begins");
    assert_eq!(exchange(&p, &phone, &consulted), NO, "talk begins");

    let Phone {
        f,
        sources,
        scope,
        endpoint,
        route,
        ..
    } = p;
    let (f, command, key, _, sources) =
        consultation_returns::completed((f, sources, consulted, root, execution, receipt));
    p = Phone {
        member: held,
        f,
        scope,
        sources,
        endpoint,
        route,
    };
    for private in [primary, candidate] {
        assert_eq!(
            exchange(&p, &phone, &p.sources[private]),
            NO,
            "private talk"
        );
    }

    let (lease, _) = consultation_returns::prepared(&p.f, command, &key, &p.sources);
    let plan = lease.plan().unwrap();
    let store = &p.f.store;
    let read = store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = store.begin_native_consultation_return(lease, read).unwrap();
    drop(read);
    for private in [primary, candidate] {
        assert_eq!(exchange(&p, &phone, &p.sources[private]), NO, "returning");
    }
    let observed = consultation_returns::observation(&plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    assert_eq!(
        exchange(&p, &phone, &p.sources[primary]),
        YES,
        "public again"
    );
    assert_eq!(
        exchange(&p, &phone, &p.sources[candidate]),
        NO,
        "after the talk"
    );
}

/// A handoff that keeps a moved phone decides about its keys as about its
/// sound. The former agent who stays to listen gets them and sends none.
#[test]
fn a_listener_after_a_handoff_gets_the_keys_of_a_moved_phone_and_sends_none() {
    use crate::connection_control::tests::{consultation_reads, handoff_phone};
    let (gives, caller, takes) = (0, 1, 2);
    let call = handoff_phone::call();
    for member in [gives, takes] {
        let key = &call.f.keys[member];
        let mut allowed = call.f.store.revalidate(key).unwrap().scope.operations;
        allowed.extend(["dtmf.send".into(), "dtmf.receive".into()]);
        call.f.set_operations(key, &allowed);
    }
    call.hand_on();
    // The person whose phone it is also has a device, which the line's own
    // membership names.
    let device = consultation_reads::ready(&call.f, caller);
    let sources = vec![call.gives.clone(), device, call.takes.clone()];
    let endpoint = call.phone.source().endpoint_id.clone();
    let scope = Arc::new(acquire_for(&call.f, [caller, takes], &sources, &endpoint));
    let kept = call.phone.connection_id().to_owned();
    let p = Phone {
        member: caller,
        route: call.route.clone(),
        f: call.f,
        scope,
        sources,
        endpoint,
    };
    let mut facts = p.facts();
    facts.connection_id = kept;
    let phone = p.install(facts).unwrap();
    // To the phone, and from it.
    assert_eq!(exchange(&p, &phone, &p.sources[gives]), [false, true]);
    assert_eq!(exchange(&p, &phone, &p.sources[takes]), [true, true]);
}

mod waiting;
