//! Two actual disjoint private audiences, using public signed native clients.
use super::*;
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationRecord, OperationState,
};
use futures_util::future::select_all;

const RA: usize = 0;
const PA: usize = 1;
const CA: usize = 2;
const PB: usize = 3;
const RB: usize = 4;
const CB: usize = 5;
struct Peer {
    client: CanonicalClient,
    config: Option<CanonicalClientConfig>,
    identity: String,
    participant: String,
    id: String,
    handle: u16,
    clock: tokio::time::Instant,
    sequence: u32,
    live: bool,
}
struct Group {
    command: TransitionCommand,
    key: connect_store::IssuedCredential,
    record: String,
    primary: usize,
    remote: usize,
    candidate: usize,
}
fn revision(f: &Fixture) -> u64 {
    rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id='native-session'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}
fn stream_revision(f: &Fixture, id: &str) -> u64 {
    rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap()
}
fn capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
fn handle(answer: &Envelope) -> u16 {
    answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}
async fn enroll(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
) -> Peer {
    enroll_scoped(f, owner, cid, name, index, public_media, false).await
}
async fn enroll_scoped(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
) -> Peer {
    enroll_kind(
        f,
        owner,
        cid,
        name,
        index,
        public_media,
        handoff,
        IdentityKind::Human,
    )
    .await
}
async fn enroll_kind(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
    kind: IdentityKind,
) -> Peer {
    enroll_kind_with_scope(
        f,
        owner,
        cid,
        name,
        index,
        public_media,
        handoff,
        kind,
        None,
    )
    .await
}
async fn enroll_kind_with_scope(
    f: &Fixture,
    owner: &mut CanonicalClient,
    cid: &str,
    name: &str,
    index: usize,
    public_media: bool,
    handoff: bool,
    kind: IdentityKind,
    scope: Option<Scope>,
) -> Peer {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Identity {
        identity_id: identity,
        ..
    } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Identity {
                operation_id: format!("identity-{name}"),
                alias: name.into(),
                kind: kind.clone(),
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let room = owner
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let added = owner
        .participant_change(
            cid,
            &format!("add-{name}"),
            Some(room.revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":kind,"role":"consultant"}),
            ),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!()
    };
    let config = if let Some(scope) = scope {
        party_with_scope(f, &identity, index, vec!["audio".into()], scope)
    } else if handoff {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "session.handoff".into(),
        ]);
        party_with_scope(f, &identity, index, vec!["audio".into()], scope)
    } else {
        party_with_capabilities(f, &identity, index, true, vec!["audio".into()])
    };
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    // Existing invitations preserve their original Session intent/capabilities.
    // Initial SIP fixtures use "call" and a narrower codec set than the older
    // all-native conference fixture; enrollment must not renegotiate either.
    let (intent, invitation_capabilities): (String, String) = rusqlite::Connection::open(
        &f.config.database,
    )
    .unwrap()
    .query_row(
        "SELECT intent,capabilities_json FROM session_control WHERE session_id='native-session'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap();
    let invitation_capabilities: Value = serde_json::from_str(&invitation_capabilities).unwrap();
    owner
        .session_command(Request {
            operation_id: format!("invite-{name}"),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::Invite {
                participants: vec![participant.participant_id.clone()],
                medium: "voice".into(),
                intent,
                capabilities: invitation_capabilities.clone(),
            },
        })
        .await
        .unwrap();
    client
        .session_command(Request {
            operation_id: format!("accept-{name}"),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::Accept {
                capabilities: invitation_capabilities,
            },
        })
        .await
        .unwrap();
    let h = if public_media {
        let op = format!("offer-{name}");
        let answer = negotiate_media(&mut client, cid, &op, name,
            json!([{"id":format!("{name}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),capabilities()).await;
        wait_native_operation(f, &config.credential, cid, &op).await;
        handle(&answer)
    } else {
        0
    };
    Peer {
        client,
        config: Some(config),
        identity,
        participant: participant.participant_id,
        // Keep private physical IDs distinct from public Participant aliases,
        // so snapshot assertions detect references rather than matching names.
        id: if public_media {
            name.into()
        } else {
            format!("closed-physical-{index}")
        },
        handle: h,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    }
}
async fn select(f: &Fixture, peers: &mut [Peer], cid: &str, target: usize, source: usize) {
    let source = peers[source].participant.clone();
    let id = peers[target].id.clone();
    stream_control(
        &mut peers[target].client,
        cid,
        &id,
        &format!("select-{id}"),
        stream_revision(f, &id),
        "stream.subscribe",
        json!({"subscriptions":[{"from_participant":source,"kinds":["audio"]}]}),
    )
    .await;
}
async fn status(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        // Ruling B: a runtime connection.replace lives in owner memory and
        // connect-durable, not the Store; read it through the one operation
        // dispatch. Other operations still answer from the Store.
        if let Some(record) = f
            .server
            .service
            .replace_operation_for_test(
                key,
                OperationAction::Get {
                    operation_id: operation.to_owned(),
                },
            )
            .await
            .expect("replace operation observation")
        {
            return record;
        }
        let store = f.server.store.clone();
        let key = key.to_owned();
        let operation = operation.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            store.execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: operation,
                },
            )
        })
        .await
        .unwrap();
        match result {
            Ok(record) => return record,
            // A current role write may briefly fence this read. Poll the same
            // original record under fresh current authority; never replay an effect.
            Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => panic!("original operation observation refused: {error:?}"),
        }
    }
}
/// One runtime replace as connect-durable and the Session owner hold it
/// (replace step E-e: the Store replace tables are gone under D6).
async fn inspect(f: &Fixture, key: &str, operation: &str) -> connect_service::ReplaceInspection {
    f.server
        .service
        .replace_inspection_for_test(key, operation)
        .await
        .expect("replace inspection")
        .unwrap_or_else(|| panic!("{operation} is not a runtime replace of {key}"))
}
/// The variant name of an owner phase (its `Debug` form's first word).
fn phase_name(phase: &str) -> &str {
    phase
        .split(|c: char| c == ' ' || c == '{' || c == '(')
        .next()
        .unwrap_or_default()
}
/// Times the owner took the owner-only media effect `phase`: by variant
/// name, or by the whole effect when `phase` names its fields too.
fn phase_count(view: &connect_service::ReplaceInspection, phase: &str) -> usize {
    view.owner.as_ref().map_or(0, |o| {
        o.phases
            .iter()
            .filter(|p| p.as_str() == phase || phase_name(p) == phase)
            .count()
    })
}
/// E-e (validator fix 1): the stage each lifecycle phase belongs to, with
/// the exact sequence a stage that succeeded once at its first attempt
/// takes. Any other sequence in that stage (a repeated begin, an abort or
/// stop, an uncertainty) is what the old "exactly one effect, confirmed,
/// attempt 1" refused.
const STAGES: &[(&str, &[&str], &[&str])] = &[
    (
        "CandidateRetired",
        &[
            "CandidateRetirementBegun",
            "CandidateRetirementUncertain",
            "CandidateRetired",
        ],
        &["CandidateRetirementBegun", "CandidateRetired"],
    ),
    (
        "Prepared",
        &[
            "PreparationBegun",
            "PreparationUncertain",
            "PreparationAborted",
            "Prepared",
            "PreparationStopped",
        ],
        &["PreparationBegun", "Prepared"],
    ),
    (
        "Allocated",
        &[
            "AllocationBegun",
            "AllocationUncertain",
            "Allocated",
            "AllocationStopped",
        ],
        &["AllocationBegun", "Allocated"],
    ),
    (
        "Started",
        &[
            "StartBegun",
            "StartUncertain",
            "Started",
            "StartedCandidateStopped",
            "UncertainStartStopped",
        ],
        &["StartBegun", "Started"],
    ),
    (
        "Committed",
        &[
            "CommitPrepared",
            "Committed",
            "CommitUncertain",
            "CommitNotSubmitted",
        ],
        &["CommitPrepared", "Committed"],
    ),
];
/// E-e (validator fix 1): phase names that record a failed, abandoned,
/// stopped or uncertain step. A replace whose listed steps all succeeded
/// once takes none of them.
fn failure_phase(phase: &str) -> bool {
    let name = phase_name(phase);
    name.contains("Uncertain")
        || name.ends_with("Aborted")
        || name.ends_with("Stopped")
        || name.ends_with("Failed")
        || name.ends_with("NotSubmitted")
        || name.ends_with("Abandoned")
        || phase.contains("ok: false")
}
/// E-e (validator fix 2): the outcome a success phase must carry. A phase
/// with an `ok` field counts only when it is `ok: true`.
fn outcome_ok(phase: &str) -> bool {
    !phase.contains("ok: false")
}
/// E-e (validator fixes 1 and 2): the owner's phases of every listed stage
/// are exactly that stage's success sequence, each success phase carries a
/// successful outcome, the listed successes come in the listed order, and no
/// phase anywhere records a failure, stop, abort or uncertainty.
fn assert_lifecycle(view: &connect_service::ReplaceInspection, phases: &[&str]) {
    let owner = view
        .owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"));
    for phase in phases {
        match STAGES.iter().find(|(outcome, _, _)| outcome == phase) {
            Some((_, family, exact)) => {
                let taken: Vec<&str> = owner
                    .phases
                    .iter()
                    .map(|p| phase_name(p))
                    .filter(|n| family.contains(n))
                    .collect();
                assert_eq!(
                    &taken, exact,
                    "{phase} stage not taken exactly once: {view:?}"
                );
            }
            None => {
                let taken: Vec<&String> = owner
                    .phases
                    .iter()
                    .filter(|p| phase_name(p) == *phase)
                    .collect();
                assert_eq!(taken.len(), 1, "{phase} not taken once: {view:?}");
                assert!(outcome_ok(taken[0]), "{phase} did not succeed: {view:?}");
            }
        }
    }
    let order: Vec<&str> = owner
        .phases
        .iter()
        .map(|p| phase_name(p))
        .filter(|n| phases.contains(n))
        .collect();
    assert_eq!(&order, phases, "listed phases out of order: {view:?}");
    let failed: Vec<&String> = owner.phases.iter().filter(|p| failure_phase(p)).collect();
    assert!(failed.is_empty(), "failure phases {failed:?}: {view:?}");
}
/// E-e (validator fix 4): which durable begin an attempt is. The dial is
/// recorded on a SIP provider; every other replace begin is the cut.
/// DEPENDS ON E-b/E-d assigning those providers (assertion-map.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Begin {
    Dial,
    Cut,
}
fn begin_kind(effect: &connect_service::ReplaceDurableEffect) -> Begin {
    match effect.provider.as_str() {
        "SipInitial" | "SipConsult" => Begin::Dial,
        _ => Begin::Cut,
    }
}
fn begins(view: &connect_service::ReplaceInspection) -> Vec<Begin> {
    view.durable_effects.iter().map(begin_kind).collect()
}
/// Restates "N Store effects, all confirmed at attempt 1" before the cut:
/// each listed stage took its exact success sequence (assert_lifecycle) and
/// nothing reached connect-durable beyond the accept (D6: effect begins are
/// the cut and the dial only).
fn assert_phases_once(view: &connect_service::ReplaceInspection, phases: &[&str]) {
    assert_lifecycle(view, phases);
    assert!(view.durable_effects.is_empty(), "{view:?}");
}
/// Restates "N Store effects, all confirmed at attempt 1" after the cut:
/// the owner still holds the replace (validator fix 3: it never forgets;
/// a missing owner fails), each listed stage took its exact success
/// sequence, and connect-durable holds exactly one begin, the cut, settled
/// confirmed.
fn assert_cut_once(view: &connect_service::ReplaceInspection, phases: &[&str], state: &str) {
    assert_lifecycle(view, phases);
    assert_eq!(view.durable_state.as_deref(), Some(state), "{view:?}");
    assert_eq!(begins(view), [Begin::Cut], "{view:?}");
    assert_eq!(view.durable_effects[0].state, "confirmed", "{view:?}");
}
/// Restates "N telephone-replace Store effects, all confirmed at attempt 1"
/// (C4): each listed owner phase taken once with a successful outcome, in
/// order, nothing failed or uncertain, and connect-durable holds the dial
/// and then (when `cut`) the cut, each begun once and confirmed.
fn assert_telephone_once(view: &connect_service::ReplaceInspection, phases: &[&str], cut: bool) {
    assert_lifecycle(view, phases);
    let wanted: &[Begin] = if cut {
        &[Begin::Dial, Begin::Cut]
    } else {
        &[Begin::Dial]
    };
    assert_eq!(begins(view), wanted, "{view:?}");
    assert!(
        view.durable_effects.iter().all(|e| e.state == "confirmed"),
        "{view:?}"
    );
}
/// Owner phases of a telephone replace once it was committed (C4).
const TELEPHONE_COMMITTED: &[&str] = &[
    "TelephoneAllocated",
    "TelephoneSubmitted",
    "TelephoneResources",
    "TelephoneProgrammeCommitted",
];
/// Whether the owner took a telephone phase step named `step`.
fn telephone_step(view: &connect_service::ReplaceInspection, step: &str) -> bool {
    view.owner.as_ref().is_some_and(|o| {
        o.phases
            .iter()
            .any(|p| phase_name(p) == "TelephonePhase" && p.contains(&format!("phase: {step:?}")))
    })
}
/// Owner phases (none durable) of a native replace up to activation, plus
/// the candidate retirement for a signed-candidate target.
fn native_phases(candidate_target: bool, upto: &'static str) -> Vec<&'static str> {
    let mut phases = vec!["Prepared"];
    if candidate_target {
        phases.push("CandidateRetired");
    }
    for next in ["Allocated", "Started", "Committed"] {
        if phases.contains(&upto) {
            break;
        }
        phases.push(next);
    }
    phases
}
/// What replays must leave unchanged: the owner's phases and the durable
/// attempts.
fn effects_of(
    view: &connect_service::ReplaceInspection,
) -> (
    Option<Vec<String>>,
    Vec<connect_service::ReplaceDurableEffect>,
) {
    (
        view.owner.as_ref().map(|o| o.phases.clone()),
        view.durable_effects.clone(),
    )
}
async fn wait_state(f: &Fixture, key: &str, operation: &str, complete: bool) -> OperationRecord {
    let until = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let record = status(f, key, operation).await;
        if if complete {
            record.state == OperationState::Completed
        } else {
            record
                .effects
                .first()
                .is_some_and(|e| e.state == EffectState::Confirmed)
        } {
            return record;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "{operation} did not settle: {record:?}"
        );
        assert!(
            !matches!(
                record.state,
                OperationState::Failed | OperationState::Cancelled
            ),
            "{record:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
// A running call continues real authenticated input while its independent
// controller awaits metadata. Silence cannot satisfy any marked-audio probe.
async fn with_live_media<F: std::future::Future>(
    peers: &mut [Peer],
    may_retire: Option<usize>,
    work: F,
) -> F::Output {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    tokio::pin!(work);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {biased;
            result=&mut work=>return result,
            _=tick.tick()=>{
                for (index,peer) in peers.iter_mut().enumerate().filter(|(_,p)|p.live && p.handle!=0) {
                    peer.sequence+=1;
                    let packet=pack_rtp_datagram(&RtpDatagram {flags:0,stream_local_id:peer.handle,seq:peer.sequence,rtp:RtpMediaPayload {payload:vec![0xff;160].into(),payload_type:0,sequence_number:peer.sequence as u16,timestamp:(peer.clock.elapsed().as_micros()*8/1000)as u32,ssrc:0x4736_8000+index as u32}}).unwrap();
                    if let Err(error)=peer.client.send_native_media_datagram(&packet) {
                        if may_retire==Some(index) {peer.live=false;}else{panic!("live media input failed before transition completion: {error:?}");}
                    }
                }
            }
        }
    }
}
async fn begin(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary: usize,
    remote: usize,
    candidate: usize,
) -> Group {
    let retained = peers[remote].id.clone();
    let (command, key, record) =
        begin_request(f, peers, cid, name, primary, &retained, candidate).await;
    Group {
        command,
        key,
        record,
        primary,
        remote,
        candidate,
    }
}
async fn begin_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary: usize,
    retained: &str,
    candidate: usize,
) -> (TransitionCommand, connect_store::IssuedCredential, String) {
    let identity = peers[primary].identity.clone();
    let participant = peers[primary].participant.clone();
    let connection = peers[primary].id.clone();
    begin_connection_request(
        f,
        peers,
        cid,
        name,
        &identity,
        &participant,
        &connection,
        retained,
        candidate,
    )
    .await
}
async fn begin_connection_request(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    name: &str,
    primary_identity: &str,
    primary_participant: &str,
    primary_connection: &str,
    retained: &str,
    candidate: usize,
) -> (TransitionCommand, connect_store::IssuedCredential, String) {
    let mut grant = Scope::collaboration(vec!["*".into()]);
    grant.operations.extend([
        "session.consult".into(),
        "session.consult.return".into(),
        "operation.cancel".into(),
    ]);
    let key = f
        .server
        .store
        .issue(
            primary_identity,
            grant,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let command = TransitionCommand {
        operation_id: name.into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(primary_connection.into()),
        expected_revision: revision(f),
        intent: TransitionIntent::Consult {
            retained_connid: retained.into(),
            private_participants: vec![
                primary_participant.into(),
                peers[candidate].participant.clone(),
            ],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let origin = f
        .server
        .store
        .native_consultation_origin(&key.id, command.clone())
        .unwrap();
    let cfg = peers[candidate].config.as_ref().unwrap().clone();
    let id = peers[candidate].id.clone();
    let op = format!("offer-{id}");
    let offer = json!({"substrate":"quic","capabilities":capabilities(),
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":format!("{id}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let endpoint: String = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT id FROM endpoints WHERE device_id=?1",
            [&cfg.device_id],
            |r| r.get(0),
        )
        .unwrap();
    // Trusted invitation registration; actual allocation/confirmation below is
    // signed by the independent current native peer, through the public SDK.
    f.server
        .store
        .register_native_consultation_leg(
            &origin,
            connect_protocol::connection_control::OfferIntent {
                operation_id: op.clone(),
                conversation_id: cid.into(),
                session_id: "native-session".into(),
                connection_id: id.clone(),
                by_participant: None,
                expected_revision: Some(0),
                offer: offer.clone(),
            },
            &endpoint,
        )
        .unwrap();
    let answer = negotiate_media_payload(&mut peers[candidate].client, cid, &op, &id, offer).await;
    wait_native_operation(f, &cfg.credential, cid, &op).await;
    peers[candidate].handle = handle(&answer);
    controller.transition(command.clone()).await.unwrap();
    wait_state(f, &key.id, &command.operation_id, false).await;
    (command, key, origin.record_id().into())
}
async fn restore(f: &Fixture, peers: &mut [Peer], cid: &str, group: &Group) {
    let mut cfg = canonical_http_config(f);
    cfg.credential = group.key.token.clone();
    let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
    let command = TransitionCommand {
        operation_id: format!("return-{}", group.command.operation_id),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(peers[group.primary].id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: group.record.clone(),
            retained_connid: peers[group.remote].id.clone(),
        },
        payload_extensions: Default::default(),
    };
    controller.transition(command.clone()).await.unwrap();
    let done = wait_state(f, &group.key.id, &command.operation_id, true).await;
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["remote_continuing"], true);
    assert_eq!(
        result["retired_connection_ids"],
        json!([peers[group.candidate].id])
    );
    assert_eq!(done.effects.len(), 1);
    assert_eq!(done.effects[0].attempt, 1);
    let replay = controller.transition(command).await.unwrap();
    assert_eq!(replay.result, done.result);
    peers[group.candidate].live = false;
}

// One marked source at a time. Every live receiver is sampled, with strict
// zero non-silent frames outside the expected audience and >10 at its partner.
// The final quiet interval drains only the same authorized source's tail.
fn audio_probe_category(name: &str) -> &'static str {
    match name {
        "replace-real-preparation-retains-remote-audio" => "replacement-preparation-remote",
        "replace-real-preparation-retains-source-role" => "replacement-preparation-source",
        "replace-before-prepare-remote" => "replacement-baseline-remote",
        "replace-before-prepare-source" => "replacement-baseline-source",
        "replace-moved-remote-reaches-only-target" => "replacement-first-committed-remote",
        "replace-moved-survives-old-source-and-controller-revoke" => {
            "replacement-old-authority-revoked-remote"
        }
        _ if name.starts_with("replace-") => "replacement",
        _ if name.contains("private") => "consultation",
        _ => "other",
    }
}
struct NativeProbeSequence {
    receiver: usize,
    handle: u16,
    sequence: u32,
    decoded_samples: usize,
    non_silent: bool,
}
async fn probe(peers: &mut [Peer], source: usize, allowed: &[usize], name: &str) {
    let _ = probe_sequences(peers, source, allowed, name, false).await;
}
async fn probe_sequences(
    peers: &mut [Peer],
    source: usize,
    allowed: &[usize],
    name: &str,
    capture: bool,
) -> Vec<NativeProbeSequence> {
    probe_sequences_with_video(peers, source, allowed, name, capture, None).await
}
async fn probe_sequences_with_video(
    peers: &mut [Peer],
    source: usize,
    allowed: &[usize],
    name: &str,
    capture: bool,
    mut video: Option<(usize, &mut replacement::decoded_readiness::VideoTail)>,
) -> Vec<NativeProbeSequence> {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    enum Event {
        Tick,
        Quiet,
        Packet(
            usize,
            std::result::Result<Vec<u8>, connect_client::ClientError>,
        ),
    }
    let send_until = tokio::time::Instant::now() + Duration::from_secs(2);
    let minimum_tail = send_until + Duration::from_millis(300);
    let until = send_until + Duration::from_secs(2);
    let quiet = Duration::from_millis(200);
    let mut last_marked = tokio::time::Instant::now();
    let mut quiesced = false;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut original_sequences = Vec::new();
    let mut counts = vec![0usize; peers.len()];
    let mut received_packets = vec![0usize; peers.len()];
    let mut sent_packets = 0usize;
    let mut previous_timestamp = None;
    let mut timestamp_steps: Option<(u32, u32)> = None;
    while tokio::time::Instant::now() < until {
        let event = {
            let receives = peers
                .iter_mut()
                .enumerate()
                .filter(|(_, p)| p.live && p.handle != 0)
                .map(|(i, p)| {
                    Box::pin(async move { (i, p.client.receive_native_media_datagram().await) })
                })
                .collect::<Vec<_>>();
            // A fixed tail can leave authorized audio from this source queued
            // for the next probe, where it would be attributed to another source.
            // Keep enforcing this source's original audience until measured quiet.
            if tokio::time::Instant::now() >= minimum_tail && last_marked.elapsed() >= quiet {
                tokio::select! {biased;
                    ((i,packet),_,_)=select_all(receives)=>Event::Packet(i,packet),
                    _=tokio::time::sleep(Duration::from_millis(1))=>Event::Quiet,
                }
            } else {
                tokio::select! {
                    _=tick.tick()=>Event::Tick,
                    ((i,packet),_,_)=select_all(receives)=>Event::Packet(i,packet),
                }
            }
        };
        match event {
            Event::Quiet => {
                quiesced = true;
                break;
            }
            Event::Tick if tokio::time::Instant::now() < send_until => {
                let p = &mut peers[source];
                p.sequence += 1;
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: p.handle,
                    seq: p.sequence,
                    rtp: RtpMediaPayload {
                        payload: (0..160)
                            .map(|i| if i % 16 < 8 { 0x80 } else { 0x00 })
                            .collect::<Vec<_>>()
                            .into(),
                        payload_type: 0,
                        sequence_number: p.sequence as u16,
                        timestamp: {
                            let timestamp = (p.clock.elapsed().as_micros() * 8 / 1000) as u32;
                            if let Some(previous) = previous_timestamp {
                                let step = timestamp.wrapping_sub(previous);
                                timestamp_steps = Some(match timestamp_steps {
                                    Some((minimum, maximum)) => {
                                        (minimum.min(step), maximum.max(step))
                                    }
                                    None => (step, step),
                                });
                            }
                            previous_timestamp = Some(timestamp);
                            timestamp
                        },
                        ssrc: 0x4736_8000 + source as u32,
                    },
                })
                .unwrap();
                p.client.send_native_media_datagram(&packet).unwrap();
                sent_packets += 1;
            }
            Event::Packet(i, bytes) => {
                let bytes = bytes.unwrap();
                let packet = unpack_rtp_datagram(&bytes).unwrap();
                if packet.stream_local_id != peers[i].handle {
                    let (receiver, tail) = video
                        .as_mut()
                        .expect("unnegotiated non-audio stream in audio probe");
                    assert_eq!(i, *receiver, "video reached a different physical reader");
                    assert!(
                        tail.packets() + original_sequences.len() < 2048,
                        "bounded combined audio/video observation"
                    );
                    tail.observe(&bytes)
                        .expect("video must match the original negotiated reader and source");
                    continue;
                }
                assert_eq!(packet.stream_local_id, peers[i].handle);
                received_packets[i] += 1;
                if capture {
                    assert_eq!(packet.rtp.payload_type, 0);
                    assert_eq!(packet.rtp.payload.len(), 160);
                    // Actual stateless G.711 mu-law expansion. This observation
                    // is never used as readiness or a whole-window quality pass.
                    let pcm = packet
                        .rtp
                        .payload
                        .iter()
                        .map(|byte| {
                            let v = !*byte;
                            let value = (((i32::from(v & 15) << 3) + 132)
                                << (i32::from(v & 112) >> 4))
                                - 132;
                            if v & 128 != 0 {
                                -value
                            } else {
                                value
                            }
                        })
                        .collect::<Vec<_>>();
                    assert!(original_sequences.len() < 2048);
                    original_sequences.push(NativeProbeSequence {
                        receiver: i,
                        handle: packet.stream_local_id,
                        sequence: packet.seq,
                        decoded_samples: pcm.len(),
                        non_silent: pcm.iter().any(|sample| sample.abs() > 1000),
                    });
                }
                if packet
                    .rtp
                    .payload
                    .iter()
                    .any(|b| !matches!(*b, 0xff | 0x7f))
                {
                    last_marked = tokio::time::Instant::now();
                    if !allowed.contains(&i) {
                        eprintln!(
                            "native-audio-boundary-failure {}",
                            json!({"probe":audio_probe_category(name),"source_index":source,"receiver_index":i,"allowed_indices":allowed,"sent_packets":sent_packets,"received_packets":received_packets[i],"non_silent_packets":counts[i]+1})
                        );
                    }
                    assert!(
                        allowed.contains(&i),
                        "{name}: source {} reached forbidden receiver {}",
                        peers[source].id,
                        peers[i].id
                    );
                    counts[i] += 1;
                }
            }
            _ => {}
        }
    }
    if !quiesced {
        eprintln!(
            "native-audio-quiescence-failure {}",
            json!({"probe":audio_probe_category(name),"source_index":source,"sent_packets":sent_packets,"minimum_tail_ms":300,"quiet_ms":200,"maximum_tail_ms":2000})
        );
    }
    assert!(
        quiesced,
        "{name}: source did not reach a bounded quiet boundary"
    );
    eprintln!("private-group audio {name}: source={source} allowed={allowed:?} frames={counts:?} sent={sent_packets} received={received_packets:?} source_timestamp_steps={timestamp_steps:?}");
    for i in allowed {
        if counts[*i] <= 10 {
            eprintln!(
                "native-audio-minimum-failure {}",
                json!({"probe":audio_probe_category(name),"source_index":source,"receiver_index":i,"allowed_indices":allowed,"sent_packets":sent_packets,"received_packets":received_packets[*i],"non_silent_packets":counts[*i],"timestamp_step_min":timestamp_steps.map(|v|v.0),"timestamp_step_max":timestamp_steps.map(|v|v.1)})
            );
        }
        assert!(counts[*i] > 10, "{name}: too few marked frames: {counts:?}");
    }
    original_sequences
}

#[cfg(feature = "test-support")]
async fn with_private_writer_and_sql_held(
    f: &Fixture,
    cid: &str,
    observe_media: impl std::future::Future<Output = ()>,
) {
    use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
    use futures_util::FutureExt;
    use std::panic::{resume_unwind, AssertUnwindSafe};

    let store = f.server.store.clone();
    let read = AuthorityScope::conversation(cid, AuthorityMode::Read).unwrap();
    let write = AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let owner = tokio::task::spawn_blocking(move || {
        let _writer =
            store.acquire_authority(&[write], &AuthorityWait::new(Duration::from_secs(3)))?;
        let code = match store.try_acquire_authority(&[read]) {
            Err(error) => error.code,
            Ok(_) => panic!("matching signaling Writer did not exclude a fresh Reader"),
        };
        assert_eq!(code, "authority-busy");
        store.with_exclusive_sql_held_for_test(|| {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(25))
        })
    });
    let entered = tokio::time::timeout(Duration::from_secs(5), entered_rx).await;
    let result = if matches!(entered, Ok(Ok(()))) {
        Some(
            AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(20), observe_media))
                .catch_unwind()
                .await,
        )
    } else {
        None
    };
    let release = release_tx.send(());
    let joined = owner.await;
    if let Some(Err(panic)) = result {
        resume_unwind(panic);
    }
    entered.expect("held SQL readiness timed out").unwrap();
    release.unwrap();
    joined.unwrap().unwrap().unwrap();
    result
        .unwrap()
        .unwrap()
        .expect("decode must continue before either held owner is released");
}

#[cfg(feature = "test-support")]
fn installed_private_endpoints(f: &Fixture) -> usize {
    f.server.service.private_audio_endpoints_for_test().unwrap()
}

#[tokio::test]
async fn production_disjoint_private_consultations_preserve_each_others_audio_and_return_independently(
) {
    disjoint_private_consultations(false, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_private_candidate_revocation_stops_exact_audio_keeps_disjoint_public_route() {
    disjoint_private_consultations(true, false).await;
}

#[path = "groups/credential_refresh.rs"]
mod credential_refresh;

async fn disjoint_private_consultations(revoke_second_candidate: bool, refresh_private: bool) {
    let codecs::Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = codecs::setup().await;
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let pid = |id: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == id)
            .unwrap()
            .participant_id
            .clone()
    };
    let pa = clients.pop().unwrap();
    let ra = clients.pop().unwrap();
    let make = |client, identity: String, participant, id: &str, h| Peer {
        client,
        config: None,
        identity,
        participant,
        id: id.into(),
        handle: h,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    };
    let mut peers = vec![
        make(
            ra,
            f.peer.identity_id.clone(),
            pid(&f.peer.identity_id),
            "codec-source",
            sh,
        ),
        make(
            pa,
            f.client.identity_id.clone(),
            pid(&f.client.identity_id),
            "codec-target",
            th,
        ),
    ];
    for (index, name, public) in [
        (201, "groups-candidate-a", false),
        (202, "groups-primary-b", true),
        (203, "groups-remote-b", true),
        (204, "groups-candidate-b", false),
    ] {
        let peer = enroll(&f, &mut peers[PA].client, &cid, name, index, public).await;
        peers.push(peer);
    }
    select(&f, &mut peers, &cid, PB, RB).await;
    select(&f, &mut peers, &cid, RB, PB).await;
    probe(&mut peers, RA, &[PA], "original-a-public").await;
    probe(&mut peers, PB, &[RB], "original-b-public").await;
    let a = begin(&f, &mut peers, &cid, "disjoint-consult-a", PA, RA, CA).await;
    probe(&mut peers, PA, &[CA], "a-private-before-b").await;
    probe(&mut peers, CA, &[PA], "a-private-reverse-before-b").await;
    wait_state(&f, &a.key.id, &a.command.operation_id, true).await;
    // Completed private work still owns the held receiver. A competing command
    // must fail before receipt/effect reservation, rather than strand return.
    let mut overlap = a.command.clone();
    overlap.operation_id = "overlapping-held-remote".into();
    overlap.connection_id = Some(peers[RA].id.clone());
    overlap.expected_revision = revision(&f);
    overlap.intent = TransitionIntent::Consult {
        retained_connid: peers[RB].id.clone(),
        private_participants: vec![peers[RA].participant.clone(), peers[CB].participant.clone()],
        hold_treatment: HoldTreatment::Silence,
    };
    let mut cfg = canonical_http_config(&f);
    cfg.credential = a.key.token.clone();
    let mut http = CanonicalHttpClient::open(cfg).await.unwrap();
    let error = http.transition(overlap).await.unwrap_err();
    assert!(
        matches!(error,connect_client::ClientError::Application(ref e) if e.code=="conflict"),
        "{error:?}"
    );
    let n: u64 = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM operations WHERE operation_id='overlapping-held-remote'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 0);
    let b = begin(&f, &mut peers, &cid, "disjoint-consult-b", PB, RB, CB).await;
    for (source, target, name) in [
        (PA, CA, "both-a"),
        (CA, PA, "both-a-reverse"),
        (PB, CB, "both-b"),
        (CB, PB, "both-b-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    wait_state(&f, &b.key.id, &b.command.operation_id, true).await;
    #[cfg(feature = "test-support")]
    {
        assert_eq!(installed_private_endpoints(&f), 4);
        with_private_writer_and_sql_held(&f, &cid, async {
            // Cross the legacy five-second Reader horizon while the real
            // matching Writer and SQL are still held. No media clock restart.
            tokio::time::sleep(Duration::from_secs(6)).await;
            for (source, receiver, name) in [
                (PA, CA, "held-private-a-forward"),
                (CA, PA, "held-private-a-reverse"),
                (PB, CB, "held-private-b-forward"),
            ] {
                let packets = probe_sequences(&mut peers, source, &[receiver], name, true).await;
                assert!(
                    packets
                        .iter()
                        .filter(|packet| {
                            packet.receiver == receiver
                                && packet.non_silent
                                && packet.decoded_samples == 160
                        })
                        .count()
                        > 10,
                    "{name}: insufficient fresh decoded PCM"
                );
            }
        })
        .await;
    }
    if refresh_private {
        credential_refresh::rotate(&f, &mut peers, PA).await;
        credential_refresh::rotate(&f, &mut peers, CA).await;
        credential_refresh::rotate(&f, &mut peers, CB).await;
        for (source, receiver, name) in [
            (PA, CA, "credential-refreshed-private-a"),
            (CA, PA, "credential-refreshed-private-a-reverse"),
            (PB, CB, "credential-refreshed-private-b"),
            (CB, PB, "credential-refreshed-private-b-reverse"),
        ] {
            probe(&mut peers, source, &[receiver], name).await;
        }
        #[cfg(feature = "test-support")]
        assert_eq!(installed_private_endpoints(&f), 4);
    }
    for (receiver, own_candidate, other_candidate) in [
        (PA, Some(CA), CB),
        (CA, Some(CA), CB),
        (PB, Some(CB), CA),
        (CB, Some(CB), CA),
        (RA, None, CA),
        (RB, None, CB),
    ] {
        let snapshot = peers[receiver]
            .client
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        let raw = serde_json::to_string(&snapshot).unwrap();
        assert!(
            !raw.contains(&peers[other_candidate].id),
            "receiver={receiver}: unselected private group appeared in snapshot: {:?}",
            snapshot
                .items
                .iter()
                .filter(|item| item.to_string().contains(&peers[other_candidate].id))
                .collect::<Vec<_>>()
        );
        if let Some(own) = own_candidate {
            assert!(raw.contains(&peers[own].id));
        } else {
            assert!(!raw.contains(&peers[if other_candidate == CA { CB } else { CA }].id));
        }
    }
    for key in [&a.key.id, &b.key.id] {
        assert_eq!(
            f.server
                .store
                .context_for_session(key, "native-session")
                .err()
                .unwrap()
                .code,
            "private-context-required"
        );
    }
    restore(&f, &mut peers, &cid, &a).await;
    #[cfg(feature = "test-support")]
    assert_eq!(installed_private_endpoints(&f), 2);
    for (source, target, name) in [
        (PA, RA, "return-a-public"),
        (RA, PA, "return-a-public-reverse"),
        (PB, CB, "return-a-preserves-b"),
        (CB, PB, "return-a-preserves-b-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    if revoke_second_candidate {
        let candidate_token = &peers[CB].config.as_ref().unwrap().credential;
        let store = &f.server.store;
        let role = store.authenticate(candidate_token).unwrap();
        let operator = store.authenticate(&f.admin).unwrap();
        store.revoke(&operator, &role.credential_id).unwrap();
        assert!(store.authenticate(candidate_token).is_err());

        // Wait for the actual revoked signed transport to close, rejecting a
        // read timeout as closure evidence. The unrelated public pair is
        // then decoded and all other live receivers are checked for leakage.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match peers[CB].client.receive_native_media_datagram().await {
                    Ok(_) => continue,
                    Err(
                        connect_client::ClientError::Transport
                        | connect_client::ClientError::MediaEnded,
                    ) => break,
                    Err(error) => {
                        panic!("revoked transport did not report physical closure: {error:?}")
                    }
                }
            }
        })
        .await
        .expect("revoked private physical connection remained readable");
        peers[CB].live = false;
        wait_slots(&f, 4).await;
        probe(
            &mut peers,
            PB,
            &[],
            "revoked-private-primary-cannot-fall-through",
        )
        .await;
        probe(&mut peers, PA, &[RA], "revoked-private-disjoint-public").await;
        probe(
            &mut peers,
            RA,
            &[PA],
            "revoked-private-disjoint-public-reverse",
        )
        .await;
        end_disjoint_private_fixture(f, peers, cid).await;
        return;
    }
    restore(&f, &mut peers, &cid, &b).await;
    #[cfg(feature = "test-support")]
    assert_eq!(installed_private_endpoints(&f), 0);
    // Returned original routes are reusable; this guard must not become a
    // permanent Session lock. Cancel a new zero-effect intention publicly.
    let mut again = a.command.clone();
    again.operation_id = "reuse-returned-original-routes".into();
    again.expected_revision = revision(&f);
    let mut cfg = canonical_http_config(&f);
    cfg.credential = a.key.token.clone();
    let mut reuse = CanonicalHttpClient::open(cfg).await.unwrap();
    let accepted = reuse.transition(again.clone()).await.unwrap();
    assert_eq!(
        serde_json::to_value(accepted.state).unwrap(),
        json!("accepted")
    );
    assert!(status(&f, &a.key.id, &again.operation_id)
        .await
        .effects
        .is_empty());
    reuse.request_value("operation.cancel",json!({"operation_id":again.operation_id,"reason":"qualified reuse, no new private leg"}),CommandScope {
        conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:again.connection_id.clone(),operation_id:Some("cancel-reused-returned-routes".into()),..Default::default()
    }).await.unwrap().ack().unwrap();
    let cancelled = status(&f, &a.key.id, &again.operation_id).await;
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert!(cancelled.effects.is_empty());
    for (source, target, name) in [
        (PA, RA, "return-b-preserves-a"),
        (PB, RB, "return-b-public"),
        (RB, PB, "return-b-public-reverse"),
    ] {
        probe(&mut peers, source, &[target], name).await;
    }
    wait_slots(&f, 4).await;
    for g in [&a, &b] {
        let done = status(&f, &g.key.id, &g.command.operation_id).await;
        assert_eq!(done.state, OperationState::Completed);
        assert_eq!(done.effects.len(), 1);
        assert_eq!(done.effects[0].attempt, 1);
    }
    end_disjoint_private_fixture(f, peers, cid).await;
}

async fn end_disjoint_private_fixture(f: Fixture, mut peers: Vec<Peer>, cid: String) {
    peers[PA]
        .client
        .session_command(Request {
            operation_id: "end-disjoint-private-session".into(),
            conversation_id: cid,
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(&f)),
            action: Action::End {
                reason_code: 1000,
                reason: "finished disjoint consultations".into(),
            },
        })
        .await
        .unwrap();
    wait_slots(&f, 0).await;
    #[cfg(feature = "test-support")]
    let service = f.server.service.clone();
    for p in peers {
        let result = p.client.shutdown().await;
        if p.live {
            result.unwrap();
        }
    }
    f.server.shutdown().await.unwrap();
    // Session.End and slot retirement can precede the original custodian's
    // durable cleanup and private alias removal. This checks completed teardown:
    // server shutdown joins that exact work. Retain the same Service so registry
    // destruction cannot satisfy the zero-owner check.
    #[cfg(feature = "test-support")]
    assert_eq!(service.private_audio_endpoints_for_test().unwrap(), 0);
}

#[path = "groups/handoff.rs"]
pub(crate) mod handoff;

#[path = "groups/preparation.rs"]
mod preparation;
#[path = "groups/replacement.rs"]
mod replacement;

#[path = "groups/sdk_movements.rs"]
mod sdk_movements;

/// E-e mutant checks (validator): each counterexample the validator gave
/// must fail the restated helper; the honest sequence must pass.
#[cfg(test)]
mod e_e_mutants {
    use super::*;
    use connect_service::{ReplaceDurableEffect, ReplaceInspection, ReplaceOwnerView};
    fn view(phases: &[&str], begins: &[(&str, &str)], state: &str) -> ReplaceInspection {
        ReplaceInspection {
            durable_state: Some(state.into()),
            durable_effects: begins
                .iter()
                .map(|(provider, state)| ReplaceDurableEffect {
                    provider: (*provider).into(),
                    state: (*state).into(),
                    owner_epoch: 1,
                })
                .collect(),
            owner: Some(ReplaceOwnerView {
                phases: phases
                    .iter()
                    .map(|p| format!("{p} {{ original: \"op\" }}"))
                    .collect(),
                ..Default::default()
            }),
        }
    }
    fn fails(check: impl FnOnce() + std::panic::UnwindSafe) -> bool {
        std::panic::catch_unwind(check).is_err()
    }
    const HONEST: &[&str] = &[
        "PreparationBegun",
        "Prepared",
        "AllocationBegun",
        "Allocated",
        "StartBegun",
        "Started",
        "CommitPrepared",
        "Committed",
    ];
    #[test]
    fn honest_sequences_pass() {
        assert_phases_once(
            &view(&HONEST[..6], &[], "accepted"),
            &["Prepared", "Allocated", "Started"],
        );
        assert_cut_once(
            &view(HONEST, &[("Device", "confirmed")], "completed"),
            &native_phases(false, "Committed"),
            "completed",
        );
    }
    #[test]
    fn begin_abort_begin_fails() {
        let v = view(
            &[
                "PreparationBegun",
                "PreparationAborted",
                "PreparationBegun",
                "Prepared",
            ],
            &[],
            "accepted",
        );
        assert!(fails(|| assert_phases_once(&v, &["Prepared"])));
    }
    #[test]
    fn repeated_begin_fails() {
        let v = view(
            &["PreparationBegun", "PreparationBegun", "Prepared"],
            &[],
            "accepted",
        );
        assert!(fails(|| assert_phases_once(&v, &["Prepared"])));
    }
    #[test]
    fn extra_failure_phases_fail() {
        for extra in [
            "AllocationStopped",
            "CommitNotSubmitted",
            "TelephoneAbandoned",
            "PreflightFailed",
            "StartUncertain",
        ] {
            let mut phases = HONEST[..6].to_vec();
            phases.push(extra);
            let v = view(&phases, &[], "accepted");
            assert!(
                fails(|| assert_phases_once(&v, &["Prepared", "Allocated", "Started"])),
                "{extra}"
            );
        }
    }
    #[test]
    fn unsuccessful_outcome_payload_fails() {
        let phases = [
            "TelephoneAllocated",
            "TelephoneSubmitted",
            "TelephoneResources",
            "TelephoneProgrammeCommitted",
        ];
        let mut v = view(
            &phases,
            &[("SipInitial", "confirmed"), ("Device", "confirmed")],
            "completed",
        );
        v.owner.as_mut().unwrap().phases[2] =
            "TelephoneResources { original: \"op\", ok: false }".into();
        assert!(fails(|| assert_telephone_once(
            &v,
            TELEPHONE_COMMITTED,
            true
        )));
        v.owner.as_mut().unwrap().phases[2] =
            "TelephoneResources { original: \"op\", ok: true }".into();
        assert_telephone_once(&v, TELEPHONE_COMMITTED, true);
    }
    #[test]
    fn forgotten_owner_fails_cut_check() {
        let mut v = view(HONEST, &[("Device", "confirmed")], "completed");
        v.owner = None;
        assert!(fails(|| assert_cut_once(
            &v,
            &native_phases(false, "Committed"),
            "completed"
        )));
    }
    #[test]
    fn dial_is_not_a_cut() {
        let v = view(HONEST, &[("SipInitial", "confirmed")], "completed");
        assert!(fails(|| assert_cut_once(
            &v,
            &native_phases(false, "Committed"),
            "completed"
        )));
        let phases = [
            "TelephoneAllocated",
            "TelephoneSubmitted",
            "TelephoneResources",
            "TelephoneProgrammeCommitted",
        ];
        let cut_only = view(&phases, &[("Device", "confirmed")], "accepted");
        assert!(fails(|| assert_telephone_once(
            &cut_only,
            TELEPHONE_COMMITTED,
            false
        )));
        assert!(fails(|| assert_at_most_dial(&cut_only)));
        let dial_only = view(&phases, &[("SipInitial", "submitting")], "accepted");
        assert_at_most_dial(&dial_only);
        assert!(fails(|| assert_at_most_cut(&dial_only)));
    }
}

/// E-e (validator fix 4): before the cut, a telephone replace holds at most
/// its dial in connect-durable, never a cut.
fn assert_at_most_dial(view: &connect_service::ReplaceInspection) {
    let b = begins(view);
    assert!(b.is_empty() || b == [Begin::Dial], "{view:?}");
}
/// E-e (validator fix 4): a native replace holds at most its cut, never a
/// dial.
fn assert_at_most_cut(view: &connect_service::ReplaceInspection) {
    let b = begins(view);
    assert!(b.is_empty() || b == [Begin::Cut], "{view:?}");
}

/// E-e (validator fix 1): the owner's phases in the stage of `outcome`
/// (see STAGES), in order, by name.
fn stage_sequence<'v>(view: &'v connect_service::ReplaceInspection, outcome: &str) -> Vec<&'v str> {
    let (_, family, _) = STAGES
        .iter()
        .find(|(o, _, _)| *o == outcome)
        .unwrap_or_else(|| panic!("no stage {outcome}"));
    view.owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"))
        .phases
        .iter()
        .map(|p| phase_name(p))
        .filter(|n| family.contains(n))
        .collect()
}
/// E-e: the media phase `phase` was begun once and recorded once with
/// outcome `ok` (was one Store media step and its effect).
fn assert_media_phase(view: &connect_service::ReplaceInspection, phase: &str, ok: bool) {
    let owner = view
        .owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"));
    let named = format!("phase: {phase:?}");
    let of = |name: &str| {
        owner
            .phases
            .iter()
            .filter(|p| phase_name(p) == name && p.contains(&named))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(of("MediaPhaseBegun").len(), 1, "{phase} begun: {view:?}");
    let recorded = of("MediaPhaseRecorded");
    assert_eq!(recorded.len(), 1, "{phase} recorded: {view:?}");
    assert!(
        recorded[0].contains(&format!("ok: {ok}")),
        "{phase}: {view:?}"
    );
}
