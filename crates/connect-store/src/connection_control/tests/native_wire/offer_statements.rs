//! What one `connection.offer` costs the Store, from preparation to the ready
//! completion, counted the way `statement_budget` counts a replacement, plus
//! every statement the triggers it fired ran. The number only goes down.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use crate::{NativeOfferObservation, NativeOfferRuntimeObservation, NativeReadyObservation};
use connect_protocol::native_streams::CodecBinding;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Top-level statements plus trigger body statements. Base 8a8c6c3 ran 156
/// top-level statements and 671 in trigger bodies. A trigger whose WHEN
/// clause is false still counts its whole body: SQLite reports the trigger
/// program, not each body statement.
const BUDGET: u64 = 827;

pub(in crate::connection_control::tests) struct RuntimeReady(
    pub(in crate::connection_control::tests) NativeReadyObservation,
    pub(in crate::connection_control::tests) Vec<CodecBinding>,
);
impl NativeOfferRuntimeObservation for RuntimeReady {
    fn observe(&self) -> connect_protocol::Result<NativeOfferObservation> {
        Ok(NativeOfferObservation::Ready(self.0.clone()))
    }
    fn bindings(&self) -> connect_protocol::Result<Vec<CodecBinding>> {
        Ok(self.1.clone())
    }
}

/// Runs one QUIC offer from preparation to completion. `step` is called
/// before each step and once at the end with its name.
fn one_offer(f: &Fixture, step: &mut dyn FnMut(&'static str)) -> crate::NativeOfferLease {
    one_offer_as(f, 0, step)
}

/// The same offer by the fixture's member `actor` (each member once per
/// fixture).
fn one_offer_as(
    f: &Fixture,
    actor: usize,
    step: &mut dyn FnMut(&'static str),
) -> crate::NativeOfferLease {
    let mut request = f.native_request_for(actor, 600, &format!("native-{actor}"));
    if actor > 0 {
        // A later member offers into the conversation member 0 already changed.
        if let crate::PeerCommand::NativeConnectionOffer(intent) = &mut request.command {
            intent.expected_revision = None;
        }
    }
    complete_offer(f, actor, &request, step).0
}

/// Run the actual Store completion, including the Ready journal audience.
/// A controlled observation stands in for physical media in this test.
pub(in crate::connection_control::tests) fn complete_offer(
    f: &Fixture,
    actor: usize,
    request: &crate::PeerAuthorityRequest,
    step: &mut dyn FnMut(&'static str),
) -> (crate::NativeOfferLease, Arc<crate::NativeMediaOrigin>) {
    let crate::PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!("expected the original offer")
    };
    let webrtc = intent.endpoint_transport().unwrap() == EndpointTransport::Webrtc;
    let proof = if webrtc {
        f.admit(request)
    } else {
        f.offer_writer(request)
    };
    step("prepare");
    let (attempt, origin) = f.begin_offer(actor, &proof);
    step("activation");
    let writer = if webrtc {
        drop(proof);
        f.store
            .resume_native_offer_activation_authority(
                &f.keys[actor],
                &origin,
                &attempt,
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap()
    } else {
        proof
    };
    step("complete");
    f.ready_offer(actor, &writer, &attempt, &origin);
    step("end");
    drop(writer);
    (attempt, origin)
}

impl Fixture {
    /// One member's offer, prepared, begun and reported ready.
    pub(in crate::connection_control::tests) fn observed_offer(
        &self,
        actor: usize,
        request: &crate::PeerAuthorityRequest,
    ) -> (crate::NativeOfferLease, Arc<crate::NativeMediaOrigin>) {
        complete_offer(self, actor, request, &mut |_| {})
    }

    /// As `observed_offer`, keeping the lease for `retire_offer`.
    pub(in crate::connection_control::tests) fn retained_offer(
        &self,
        actor: usize,
        request: &crate::PeerAuthorityRequest,
    ) -> Arc<crate::NativeMediaOrigin> {
        let (lease, origin) = self.observed_offer(actor, request);
        self.offers.lock().unwrap().push(lease);
        origin
    }
    /// The engine reports this exact physical slot gone. The real cleanup
    /// command retires it and advances its generation.
    pub(in crate::connection_control::tests) fn retire_offer(
        &self,
        origin: &crate::NativeMediaOrigin,
    ) {
        self.retire_runtime(origin.runtime_connection_id());
    }
    fn retire_runtime(&self, runtime: &str) {
        self.try_retire_runtime(runtime).unwrap();
    }
    fn try_retire_runtime(&self, runtime: &str) -> Result<()> {
        struct Retired<'a>(&'a crate::NativeOfferLease);
        impl NativeOfferRuntimeObservation for Retired<'_> {
            fn observe(&self) -> Result<NativeOfferObservation> {
                Ok(NativeOfferObservation::Retired {
                    runtime_connection_id: self.0.runtime_connection_id().into(),
                    generation: self.0.generation(),
                })
            }
        }
        let offers = self.offers.lock().unwrap();
        let lease = offers
            .iter()
            .find(|lease| lease.runtime_connection_id() == runtime)
            .expect("the original lease was retained");
        self.store
            .settle_native_offer_cleanup(lease, &Retired(lease))
            .map(drop)
    }

    /// `retire_offer` for the retained lease of this public connection id.
    pub(in crate::connection_control::tests) fn retire_connection(&self, connection: &str) {
        self.try_retire_connection(connection).unwrap();
    }
    pub(in crate::connection_control::tests) fn try_retire_connection(
        &self,
        connection: &str,
    ) -> Result<()> {
        let runtime = self
            .offers
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|lease| lease.connection_id() == connection)
            .expect("the original lease was retained")
            .runtime_connection_id()
            .to_owned();
        self.try_retire_runtime(&runtime)
    }
    /// Revoke one credential with the administrator's command.
    pub(in crate::connection_control::tests) fn revoke_key(&self, key: &str) {
        let admin = self.store.revalidate(&self.admin).unwrap();
        self.store.revoke(&admin, key).unwrap();
    }
    /// Replace one live credential's operations as the administrator.
    pub(in crate::connection_control::tests) fn set_operations(
        &self,
        key: &str,
        operations: &[String],
    ) {
        let admin = self.store.revalidate(&self.admin).unwrap();
        let identity = self.store.revalidate(key).unwrap().identity_id;
        self.store
            .set_credential_operations_for_test(&admin, &identity, key, operations)
            .unwrap();
    }
    /// The credential keeps everything except this one operation.
    pub(in crate::connection_control::tests) fn drop_operation(&self, key: &str, operation: &str) {
        let mut operations = self.store.revalidate(key).unwrap().scope.operations;
        let before = operations.len();
        operations.retain(|o| o != operation);
        assert!(operations.len() < before, "{operation} was not granted");
        self.set_operations(key, &operations);
    }
    /// The administrator removes this participant from the Conversation.
    /// Keep the returned record to add the same person again.
    pub(in crate::connection_control::tests) fn remove_member(
        &self,
        index: usize,
    ) -> connect_protocol::membership::MemberView {
        let member = self
            .store
            .membership_snapshot(&self.admin, &self.cid)
            .unwrap()
            .participants
            .into_iter()
            .find(|m| m.participant_id == self.pids[index])
            .unwrap();
        self.change_member(
            &self.admin,
            format!("remove-member-{index}"),
            connect_protocol::membership::MembershipAction::Remove {
                participant_id: self.pids[index].clone(),
                reason: None,
            },
        );
        member
    }
    /// Add a removed participant again, which starts its next epoch.
    pub(in crate::connection_control::tests) fn readmit_member(
        &self,
        member: connect_protocol::membership::MemberView,
    ) {
        // The administrator is member 0, so a continuing member manages the
        // room while others are out.
        let manager = self.store.revalidate(&self.keys[2]).unwrap().identity_id;
        assert_ne!(manager, member.identity_id);
        let manager = self
            .store
            .issue(&manager, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        self.change_member(
            &manager,
            format!("readmit-{}", member.participant_id),
            connect_protocol::membership::MembershipAction::Add {
                identity_id: member.identity_id,
                kind: member.kind,
                role: "participant".into(),
            },
        );
    }
    pub(in crate::connection_control::tests) fn change_member(
        &self,
        manager: &str,
        operation_id: String,
        change: connect_protocol::membership::MembershipAction,
    ) {
        let expected_revision = self
            .store
            .membership_snapshot(manager, &self.cid)
            .unwrap()
            .revision;
        self.store
            .execute_membership(
                manager,
                connect_protocol::membership::MembershipRequest {
                    operation_id,
                    conversation_id: self.cid.clone(),
                    expected_revision,
                    change,
                },
            )
            .unwrap();
    }
    /// Every later native command, attempt or control fact fails to commit,
    /// as on a failed disk, until `restore_native_facts`.
    pub(in crate::connection_control::tests) fn fail_native_facts(&self) {
        use connect_durable::session_journal as journal;
        self.store
            .connection()
            .unwrap()
            .execute_batch(&format!(
                "CREATE TRIGGER fixture_native_outage BEFORE INSERT ON durable_journal_facts
                  WHEN NEW.subject_kind IN ({},{},{},{})
                  BEGIN SELECT RAISE(ABORT,'controlled outage'); END;",
                journal::SUBJECT_NATIVE_COMMAND,
                journal::SUBJECT_NATIVE_ATTEMPT,
                journal::SUBJECT_NATIVE_CONTROL,
                journal::SUBJECT_NATIVE_DATA_WRITE,
            ))
            .unwrap();
    }
    pub(in crate::connection_control::tests) fn restore_native_facts(&self) {
        self.store
            .connection()
            .unwrap()
            .execute_batch("DROP TRIGGER fixture_native_outage")
            .unwrap();
    }

    /// The one signed grant a ledger offer needs from preparation to
    /// readiness. Production resumes such an offer only for WebRTC or a
    /// private preparation; an ordinary QUIC name is already the Session
    /// owner's, so a second admission of it is correctly refused.
    pub(in crate::connection_control::tests) fn offer_writer(
        &self,
        request: &crate::PeerAuthorityRequest,
    ) -> crate::PeerAuthorityGuard {
        self.store
            .admit_native_offer_preflight_refusal_authority(
                request,
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap()
    }

    pub(in crate::connection_control::tests) fn begin_offer(
        &self,
        actor: usize,
        proof: &crate::PeerAuthorityGuard,
    ) -> (crate::NativeOfferLease, Arc<crate::NativeMediaOrigin>) {
        let crate::PeerCommand::NativeConnectionOffer(intent) = &proof.request.command else {
            panic!("expected the original offer")
        };
        self.store
            .prepare_native_offer_with_peer(
                &self.keys[actor],
                proof,
                Some(intent.endpoint_transport().unwrap()),
            )
            .unwrap();
        let (attempt, _) = self
            .store
            .begin_native_offer_with_peer(&self.keys[actor], proof)
            .unwrap()
            .unwrap();
        let origin = self
            .store
            .native_media_origin_with_peer(&self.keys[actor], proof, &attempt)
            .unwrap();
        (attempt, origin)
    }

    /// Complete the offer with the production command. The controlled
    /// observation reports every offered stream and no physical media.
    pub(in crate::connection_control::tests) fn ready_offer(
        &self,
        actor: usize,
        writer: &crate::PeerAuthorityGuard,
        attempt: &crate::NativeOfferLease,
        origin: &Arc<crate::NativeMediaOrigin>,
    ) {
        let read = self
            .store
            .native_media_read_with_peer(origin, None, writer)
            .unwrap();
        let ready = runtime_ready(attempt, read.target());
        let completed = self
            .store
            .complete_native_offer_with_peer(&self.keys[actor], attempt, writer, &ready)
            .unwrap();
        assert_eq!(completed.state, OperationState::Completed);
    }
}

pub(in crate::connection_control::tests) fn runtime_ready(
    attempt: &crate::NativeOfferLease,
    target: &crate::PeerConnectionProjection,
) -> RuntimeReady {
    let bindings: Vec<CodecBinding> = target.offer["streams_offered"]
        .as_array()
        .unwrap()
        .iter()
        .zip(1..)
        .map(|(stream, local)| CodecBinding {
            stream_id: stream["id"].as_str().unwrap().into(),
            medium: stream["kind"].as_str().unwrap().into(),
            direction: stream["direction"].as_str().unwrap().into(),
            codec: match stream["kind"].as_str().unwrap() {
                "data" => json!({"name":stream["codec_preferences"][0]}),
                _ => json!({"name":"g.711-mu","sample_rate":8000,"channels":1}),
            },
            stream_local_id: local,
            stream_generation: 1,
            connection_generation: attempt.generation(),
        })
        .collect();
    RuntimeReady(
        NativeReadyObservation {
            private_consultation: target.private_consultation.clone(),
            handoff_preparation: target.handoff_preparation,
            conversation_id: target.connection.conversation_id.clone(),
            session_id: target.connection.session_id.clone(),
            runtime_connection_id: target.runtime_connection_id.clone(),
            participant_id: target.connection.participant_id.clone(),
            membership_epoch: target.connection.membership_epoch,
            endpoint_id: target.connection.endpoint_id.clone(),
            device_id: target.device_id.clone(),
            generation: attempt.generation(),
            // A muted private preparation is the engine's second stream fact.
            stream_revision: 1 + u64::from(target.private_consultation.is_some()),
            participant_revision: 1,
            streams: bindings.iter().map(|b| b.stream_id.clone()).collect(),
        },
        bindings,
    )
}

static FIRED: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// Body statements SQLite actually ran, by the trigger that last began.
static RAN: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Keeps trigger names only; statement text and values are dropped here.
/// SQLite traces each trigger program as it begins (also when its WHEN
/// clause turns out false) and then each body statement it runs.
fn note_trigger(sql: &str) {
    let text = sql.trim_start();
    if let Some(name) = text.strip_prefix("-- TRIGGER ") {
        FIRED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(name.trim().to_owned());
    } else if text.starts_with("--") {
        let last = FIRED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .last()
            .cloned()
            .unwrap_or_default();
        RAN.lock().unwrap_or_else(|p| p.into_inner()).push(last);
    }
}

/// Executed trigger body statements since the trace started, by trigger.
pub(in crate::connection_control::tests) fn executed_bodies() -> (u64, BTreeMap<String, u64>) {
    let ran = std::mem::take(&mut *RAN.lock().unwrap_or_else(|p| p.into_inner()));
    let mut by_trigger = BTreeMap::new();
    for name in &ran {
        *by_trigger.entry(name.clone()).or_default() += 1;
    }
    (ran.len() as u64, by_trigger)
}

/// Statements in a trigger body: semicolons between BEGIN and END outside
/// string literals.
fn body_statements(sql: &str) -> u64 {
    let upper = sql.to_ascii_uppercase();
    let Some(begin) = upper.find(" BEGIN") else {
        return 1;
    };
    let mut quoted = false;
    let mut count = 0;
    for byte in sql[begin + 6..].bytes() {
        match byte {
            b'\'' => quoted = !quoted,
            b';' if !quoted => count += 1,
            _ => {}
        }
    }
    count.max(1)
}

/// Each step's top-level statements on this thread.
fn top_level() -> Option<BTreeMap<&'static str, u64>> {
    let f = Fixture::new();
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let unowned = crate::authority_facts::unowned_writes();
    let mut counts = BTreeMap::new();
    let mut last: Option<(
        &'static str,
        crate::native_handoff_pilot_for_test::SqlCounts,
    )> = None;
    one_offer(&f, &mut |name| {
        let now = thread_snapshot();
        if let Some((previous, at)) = last.take() {
            counts.insert(previous, now.since(at).statements);
        }
        last = Some((name, now));
    });
    (crate::authority_facts::unowned_writes() == unowned).then_some(counts)
}

/// Starts noting the triggers this Store's writer fires; returns each
/// trigger's body size.
pub(in crate::connection_control::tests) fn start_trigger_trace(
    store: &crate::Store,
) -> BTreeMap<String, u64> {
    let bodies: BTreeMap<String, u64> = {
        let c = store.connection().unwrap();
        let mut q = c
            .prepare(
                "SELECT name,sql FROM sqlite_schema WHERE type='trigger' UNION ALL
                 SELECT name,sql FROM sqlite_temp_schema WHERE type='trigger'",
            )
            .unwrap();
        let rows = q
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .map(|(name, sql)| (name, body_statements(&sql)))
            .collect();
        rows
    };
    FIRED.lock().unwrap_or_else(|p| p.into_inner()).clear();
    RAN.lock().unwrap_or_else(|p| p.into_inner()).clear();
    store.connection().unwrap().trace(Some(note_trigger));
    bodies
}

/// Stops the trace: statements run in trigger bodies, in all and by trigger.
pub(in crate::connection_control::tests) fn finish_trigger_trace(
    store: &crate::Store,
    bodies: BTreeMap<String, u64>,
) -> (u64, BTreeMap<String, (u64, u64)>) {
    store.connection().unwrap().trace(None);
    let fired = std::mem::take(&mut *FIRED.lock().unwrap_or_else(|p| p.into_inner()));
    let mut by_trigger: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut total = 0;
    for name in fired {
        // A TEMP trigger installed after the schema read counts one statement.
        let body = bodies.get(&name).copied().unwrap_or(1);
        let entry = by_trigger.entry(name).or_default();
        entry.0 += 1;
        entry.1 += body;
        total += body;
    }
    (total, by_trigger)
}

/// Statements run inside the triggers the same offer fired on the writer.
fn trigger_bodies() -> (
    u64,
    BTreeMap<String, (u64, u64)>,
    u64,
    BTreeMap<String, u64>,
) {
    let f = Fixture::new();
    let bodies = start_trigger_trace(&f.store);
    one_offer(&f, &mut |_| {});
    let (estimate, by_trigger) = finish_trigger_trace(&f.store, bodies);
    let (ran, ran_by) = executed_bodies();
    (estimate, by_trigger, ran, ran_by)
}

#[test]
fn a_native_offer_stays_within_its_statement_budget() {
    let _exclusive = exclusive_unit_test();
    let mut counted = None;
    for _ in 0..8 {
        if let Some(counts) = top_level() {
            counted = Some(counts);
            break;
        }
    }
    let counts = counted.expect("not counted: other tests kept writing; run this test alone");
    let (triggers, by_trigger, ran, ran_by) = trigger_bodies();
    assert!(!by_trigger
        .keys()
        .any(|name| name.starts_with("connect_native_endpoint_")));
    assert!(!ran_by
        .keys()
        .any(|name| name.starts_with("connect_native_endpoint_")));
    for (name, (fired, body)) in &by_trigger {
        let executed = ran_by.get(name).copied().unwrap_or(0);
        println!("trigger {fired:4} fired {body:5} statements {executed:5} executed {name}");
    }
    let top: u64 = counts.values().sum();
    println!("steps {counts:?}");
    println!(
        "connection.offer top-level {top} trigger bodies {triggers} total {}",
        top + triggers
    );
    println!(
        "connection.offer top-level {top} executed trigger body statements {ran} total {}",
        top + ran
    );
    assert!(top + triggers <= BUDGET, "{} statements", top + triggers);
}

static VM_STEPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Counts every SQLite VM instruction the Store's primary connection runs,
/// trigger programs included (SQLite calls a period-1 progress handler once
/// per instruction executed). Reader-pool connections are not counted.
pub(in crate::connection_control::tests) fn start_vm_steps(store: &crate::Store) {
    VM_STEPS.store(0, std::sync::atomic::Ordering::Relaxed);
    store.connection().unwrap().progress_handler(
        1,
        Some(|| {
            VM_STEPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            false
        }),
    );
}

pub(in crate::connection_control::tests) fn finish_vm_steps(store: &crate::Store) -> u64 {
    store
        .connection()
        .unwrap()
        .progress_handler(0, None::<fn() -> bool>);
    VM_STEPS.load(std::sync::atomic::Ordering::Relaxed)
}

/// VM instructions of one offer, and the wall time of 200 offers (median of
/// three runs; each offer on a fresh fixture, only the offer itself timed).
/// Run alone: `--ignored --exact ...offer_vm_steps_and_time`.
#[test]
#[ignore = "measurement"]
fn offer_vm_steps_and_time() {
    let _exclusive = exclusive_unit_test();
    let mut steps = Vec::new();
    for _ in 0..3 {
        let f = Fixture::new();
        start_vm_steps(&f.store);
        one_offer(&f, &mut |_| {});
        steps.push(finish_vm_steps(&f.store));
    }
    println!("connection.offer vm steps {steps:?}");
    let mut runs = Vec::new();
    for _ in 0..3 {
        let mut total = Duration::ZERO;
        for _ in 0..200 {
            let f = Fixture::new();
            let began = std::time::Instant::now();
            one_offer(&f, &mut |_| {});
            total += began.elapsed();
        }
        runs.push(total);
    }
    runs.sort();
    println!("200 connection.offer wall {runs:?} median {:?}", runs[1]);
}

/// Replaces the writer program `name` in this Store: unchanged (`footprint`)
/// or without its row footprint and collision-victim checks.
pub(in crate::connection_control::tests) fn swap_program(
    store: &crate::Store,
    name: &str,
    footprint: bool,
) {
    let c = store.connection().unwrap();
    let sql =
        crate::authority_writer_boundary::schema::current_program(&c, name, footprint).unwrap();
    c.execute_batch(&format!("DROP TRIGGER \"{name}\"; {sql}"))
        .unwrap();
}

/// The writer programs a run fired, with how often.
pub(in crate::connection_control::tests) fn fired_writer_programs(
    by_trigger: &BTreeMap<String, (u64, u64)>,
) -> Vec<(String, u64)> {
    by_trigger
        .iter()
        .filter(|(name, _)| name.starts_with("connect_writer_"))
        .map(|(name, (fired, _))| (name.clone(), *fired))
        .collect()
}

/// VM instructions each writer program's footprint checks cost one offer:
/// the same offer with the program unchanged minus without those checks
/// (both after the same schema change). Run alone with `--ignored`.
#[test]
#[ignore = "measurement"]
fn offer_guard_check_costs() {
    let _exclusive = exclusive_unit_test();
    let f = Fixture::new();
    let bodies = start_trigger_trace(&f.store);
    one_offer(&f, &mut |_| {});
    let (_, by_trigger) = finish_trigger_trace(&f.store, bodies);
    let steps = |name: &str, footprint: bool| {
        let f = Fixture::new();
        swap_program(&f.store, name, footprint);
        start_vm_steps(&f.store);
        one_offer(&f, &mut |_| {});
        finish_vm_steps(&f.store)
    };
    for (name, fired) in fired_writer_programs(&by_trigger) {
        let with = steps(&name, true);
        let without = steps(&name, false);
        println!(
            "guard offer {name} fired {fired} with {with} without {without} cost {}",
            with as i64 - without as i64
        );
    }
}

/// Where one offer's wall time goes: SQLite statement time (VM, registered
/// functions, I/O), of which COMMIT (the WAL fsync), this thread's CPU time,
/// and blocking waits by call site. 200 offers on fresh isolated stores,
/// three runs, this thread only.
#[test]
#[ignore = "measurement"]
fn offer_time_split() {
    time_split(false)
}

/// The same split on a warm Store: member 0 offers first (untimed), then
/// members 1 to 3 offer and are timed. This leaves out the once-per-Store
/// costs (schema parse of each new connection, footprint learning, empty
/// statement caches) that a fresh fixture charges to its only offer.
#[test]
#[ignore = "measurement"]
fn offer_time_split_warm() {
    time_split(true)
}

/// Member 0's untimed first offer (its own frame, so a profile can omit it).
#[inline(never)]
fn warm_up_offer(f: &Fixture) {
    drop(one_offer_as(f, 0, &mut |_| {}));
}

fn time_split(warm: bool) {
    use crate::native_handoff_pilot_for_test::{sql_time, thread_cpu_time, waits};
    let _exclusive = exclusive_unit_test();
    // A profiler run may shorten it: CONNECT_OFFER_SPLIT=<offers>x<runs>.
    let (n, runs) = std::env::var("CONNECT_OFFER_SPLIT")
        .ok()
        .and_then(|v| {
            let (n, r) = v.split_once('x')?;
            Some((n.parse().ok()?, r.parse().ok()?))
        })
        .unwrap_or((200u32, 3u32));
    #[allow(non_snake_case)]
    let N = n;
    for run in 0..runs {
        let (mut wall, mut sql, mut commit, mut cpu) = (
            Duration::ZERO,
            Duration::ZERO,
            Duration::ZERO,
            Duration::ZERO,
        );
        let (mut statements, mut commits) = (0, 0);
        // Per step: wall, SQLite, commits, CPU (the step before "prepare" is
        // the peer request and admission).
        let mut steps: BTreeMap<&'static str, (Duration, Duration, u64, Duration)> =
            BTreeMap::new();
        let mut waited: BTreeMap<(&'static str, u32), (u64, Duration)> = BTreeMap::new();
        let actors: &[usize] = if warm { &[1, 2, 3] } else { &[0] };
        let mut done = 0;
        while done < N {
            let f = Fixture::new();
            if warm {
                warm_up_offer(&f);
            }
            for &actor in actors {
                if done == N {
                    break;
                }
                done += 1;
                let waits_before = waits();
                let before = sql_time();
                let cpu_before = thread_cpu_time();
                let began = std::time::Instant::now();
                let mut last = ("admit", began, before, cpu_before);
                drop(one_offer_as(&f, actor, &mut |name| {
                    let (now, sql, cpu) =
                        (std::time::Instant::now(), sql_time(), thread_cpu_time());
                    let entry = steps.entry(last.0).or_default();
                    entry.0 += now - last.1;
                    entry.1 += sql.total - last.2.total;
                    entry.2 += sql.commits - last.2.commits;
                    entry.3 += cpu - last.3;
                    last = (name, now, sql, cpu);
                }));
                wall += began.elapsed();
                cpu += thread_cpu_time() - cpu_before;
                for (site, (count, total)) in waits() {
                    let (c0, t0) = waits_before.get(&site).copied().unwrap_or_default();
                    let entry = waited.entry(site).or_default();
                    entry.0 += count - c0;
                    entry.1 += total - t0;
                }
                let after = sql_time();
                sql += after.total - before.total;
                commit += after.commit_time - before.commit_time;
                statements += after.statements - before.statements;
                commits += after.commits - before.commits;
            }
        }
        println!(
            "run {run}: per offer wall {:?} cpu {:?} sqlite {:?} ({} statements) commits {} x {:?} = {:?} outside sqlite {:?} off-cpu {:?}",
            wall / N,
            cpu / N,
            sql / N,
            statements / N as u64,
            commits / N as u64,
            if commits > 0 { commit / commits as u32 } else { Duration::ZERO },
            commit / N,
            (wall - sql) / N,
            wall.saturating_sub(cpu) / N,
        );
        for (name, (wall, sql, commits, cpu)) in &steps {
            println!(
                "   step {name}: wall {:?} cpu {:?} sqlite {:?} commits {}",
                *wall / N,
                *cpu / N,
                *sql / N,
                *commits as f64 / N as f64
            );
        }
        for ((file, line), (count, total)) in waited {
            if count > 0 {
                println!(
                    "   wait {file}:{line}: {:.2} per offer, {:?} per offer",
                    count as f64 / N as f64,
                    total / N
                );
            }
        }
    }
}
