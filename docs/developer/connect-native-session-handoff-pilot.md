# One signed native Session handoff

**Selective delivery on the Mac Studio.** Seven recipients fell to three with 57.1% fewer signed update bytes. [Measurements by participant and decoded audio](#selective-delivery-results) · [Selected implementation strategy](connect-session-runtime-proposal.md#selected-handoff-strategy) · [Assigned verification packets](connect-orchestration-verification.html#handoff-strategy-verification)

**December 2, 2026 · The Rust-owned Session and the SQLite control both passed.** Reservation fell from 1,109 to 12 top-level SQL statements. SDK submission to publication fell from 279.122 to 62.721 ms. The continuing audio leg had a longer gap in the Rust run. [Paired comparison and adoption recommendation](#rust-owned-session-comparison)

**Earlier route-projection pilot.** The signed native handoff passed its role, decoded audio, original effect and recovery checks. Required media evidence matched the command **128.912 ms** before actual publication. That was under 500 ms and above the 25 ms warm target. The physical switch took **1.136 ms with zero SQL**. The full ready-to-publication window included **3,880 Store statement events** across traced threads. Continue the bounded prototype and keep production adoption open. [Live results](#results) · [Sanitized machine-readable evidence](orchestration-readiness/native-session-handoff-pilot.json)

[Runtime proposal and worked examples](connect-session-runtime-proposal.md#statechart-review-and-worked-operations) · [Local HTML](connect-native-session-handoff-pilot.html) · [COS-03 verification](cos-03-progress.md)

## Scope and route

Run one EdDSA-signed `session.handoff` through the public Rust SDK, local native listener, Connect Service, Store and rvoip on the Mac Studio. Three native audio endpoints take part. The incoming speaker consults privately with the outgoing speaker before the change. The retained caller and incoming speaker become the public speaking pair. The outgoing speaker becomes an authorized receive-only Observer for this Session. The Conversation default stays in force for other Sessions.

Use one public logical operation ID and trace the original effect through durable admission, actual physical publication, a terminal receipt, and SDK recovery. The specific test is `signed_native_session_observe_runtime_pilot`. The ordinary signed cohort expands to two signing algorithms and four policy combinations. This pilot selects just one combination.

## Scope of the optimization

The opt-in path reuses a validated scene when the original begins. A single committed snapshot supplies the selected origins’ state, credentials, lifetime and revocation keys. Rust evaluates each proposed route against those immutable facts while the exact authority is held. The physical cut still rechecks current ownership, actual transport evidence, cancellation, deadline and selected formats. Existing durable intent and outcome commits retain their contract. Further movement of live Session authority out of SQL needs a separate implementation decision.

## Evidence available before the live trial

| Baseline | What was observed | Valid comparison |
| --- | --- | --- |
| Matched reservation and Begin controls on independent equivalent Session/Observe originals | Prepare executed 1,029 top-level statements on each path. Begin executed 1,724 on the existing path and 444 on the candidate. Each uses the same policy, media shape and Store schema. The candidate revalidated the full fresh scene against its prepared scope names before dispatch. | **1,280 fewer statements during Begin, a 74.2% reduction.** The reservation comparison shows that the candidate did not shift those statements into Prepare. |
| Matched Store control on one original, one held writer, three physical origins and six directed selections | Original selector executed 434 top-level SQL statements, including 422 SELECTs. Candidate executed 181, including 176 SELECTs. The six in-memory edge decisions executed zero SQL. Both returned the same route roles, original bindings, supported formats, lifetimes and subscription rights for the fixture. The primary command connection was held during both selections. | **253 fewer statements, a 58.3% reduction in this selection stage.** This has the same input and scope on both sides. |
| Authority, original and measurement controls | All six selected tests passed in 10.64 s. They check fresh-scene revalidation with the same attempt, equivalent Prepare/Begin counts, refusal after candidate revocation, invalid publishers/formats/foreign or expired original, matched six-route decisions under a held primary connection with selective withdrawal, and SQL counters on an actual reader, writer and separate worker. | Each comparison covers its own boundary. The two reductions do not establish a measured end-to-end SQL reduction. |
| Historical direct-controller run | A prior native audio fixture submitted the command via its HTTP controller helper. One completed Session/Observe case executed 6,696 SELECTs, 43 WITH statements and 33 writes in tagged Store calls. The prior run used earlier mixed Store/Service revisions. | This identifies expensive phases. The command transport, build and measurement boundaries differ from this signed SDK pilot. |
| Existing signed Rust fixture | Its source exercises EdDSA and ES256 × Session/Conversation × Observe/Leave, eight cases in total. We do not have a matched legacy signed Session/Observe readiness-to-publication latency measurement for this comparison. | One candidate observation can show whether it met the declared threshold. A signed-path speedup and a p99 require additional measurements. |

[Historical Store and live census](orchestration-readiness/session-runtime-live-sql-census.json) · [Existing signed SDK cohort](https://github.com/eisenzopf/connect/blob/3121332f13099e20d60530764a5ace5fcc761593/crates/connect-server/tests/support/canonical_native_connections/consultation/groups/sdk_movements.rs#L526)

## Verification criteria registered before the live trial

1. **Identity and authority.** The original completes once and can be recovered through the public SDK with the same identity. Check the retained endpoint, incoming role and Observer disposition. Preserve isolation of private consultation and prevent the Observer from publishing after the cut.
2. **Decoded audio.** Mark each source and sequence, decode at the actual receivers and verify required private and public directions. A receiver observation before the first physical entry proves it preceded any attempt to switch. A marker submitted after confirmed publication proves it belongs to the new audience. Classify in-flight packets between those facts separately. Report distinct observations, duplicates, unexpected audiences, last/first samples around the cut and interarrival gaps. A missing required leg or observed audience violation fails the functional trial. Report sampling limits and unresolved gaps explicitly.
3. **Latency.** Measure signed ingress, the instant when Core first matches usable duplex evidence to the original, adapter preparation, durable Begin, first physical entry (`physical_enter`), confirmed physical publication and terminal recording on a local monotonic clock. An entry is an attempt. Publication requires the actual rvoip outcome. Report both ingress-to-publication and command-ready-to-publication. The design target is 25 ms for a warm local ready handoff. Compare this one observation with 25 ms and the 500 ms ceiling separately. Cold work on a pre-warmed call remains part of ingress-to-publication.
4. **Store isolation.** Use calibrated actual statement counters from registered runtime Store connections. A temporary write, a pooled reader and a separate worker validate collection. Capture statement categories, scopes and elapsed time. Discard SQL text and bound values inside the callback. Fixture inspection connections and external backup/repair connections fall outside these counters. Distinguish work on the operation's scoped worker from process-wide activity during the same window. Report zero/nonzero for the six Rust route decisions, the physical cut, and command-ready-to-publication separately. Zero inside the selector alone cannot establish that the full ready handoff is independent of SQL.
5. **Adoption decision.** A correct run with the matched reduction supports retaining this bounded optimization for further comparison. A missed continuity, authority, identity, timing or SQL criterion stays visible even if Cargo returns success. Carrier capacity, video, alternate transports, a percentile and the Gate 6 matrix require their own evidence.

## Results

**One signed Session/Observe handoff passed.** The run started at 8:15:05 p.m. Pacific on December 2 on source `b063dc7a`. The 33.35 s fixture included setup, observation and cleanup. The SDK recovered the same original receipt using a fresh client. There was one original effect attempt, one rvoip publication and one terminal SDK result. The ingress marker fired twice because the fixture deliberately replayed the same command after completion. The role change stayed scoped to the Session and the outgoing speaker became a receive-only Observer. [Fixture and replay](https://github.com/eisenzopf/connect/blob/b063dc7a5f899dd86d9cc430320a279ebf820468/crates/connect-server/tests/support/canonical_native_connections/consultation/groups/handoff.rs#L1191)

| Observed interval | Elapsed | Statement events across all traced Store threads |
| --- | --- | --- |
| Signed ingress to Core matching current duplex readiness | 56.078 ms | 1,900 |
| Signed ingress to physical publication | 184.990 ms | 5,780 |
| Command-bound readiness to physical publication | **128.912 ms** | **3,880** |
| Adapter prepared to physical publication | 34.773 ms | 800 |
| Durable Begin recorded to physical publication | 11.412 ms | 177 |
| First entry into the physical cut to confirmed publication | **1.136 ms** | **0** |
| Physical publication to durable receipt | 72.406 ms | 2,222 |
| SDK submission to terminal SDK result | 345.196 ms | 9,925 |
| SDK submission to original receipt recovered by the fresh client | 1,845.551 ms | 12,615 |

The calibrated trace observed two writer registrations, 20 reader registrations and 22 positive connection checks. Interval counts include other runtime threads, signed status reads, transaction boundaries and nested SQL events. They do not attribute every statement to the physical cut. The six pure Rust edge decisions together took 0.165 ms and executed zero SQL in their own measured scopes. The synchronous rvoip call itself took 1.129 ms with zero SQL. The 1.136 ms publication interval also recorded zero across every traced Store thread. Recovery timing includes fixture observation and client setup. Intervals overlap and should not be added.

**Decoded audio and audience.** Each of three sources submitted 75 synthetic marker quanta on a 20 ms schedule. Before the first physical entry, the incoming and outgoing endpoints each decoded 34 distinct private markers from the other. After confirmed publication, the retained caller and new speaker decoded 39 distinct newly submitted markers from each other in each direction. The Observer also decoded 39 newly submitted markers from each authorized source. The trace found zero identified audience violations, zero duplicates and zero public-only markers before first entry. A later independent probe after the planning grant expired delivered 97 of 100 retained-source marker frames to each allowed receiver. [Marker and audience oracle](https://github.com/eisenzopf/connect/blob/b063dc7a5f899dd86d9cc430320a279ebf820468/crates/connect-server/tests/support/canonical_native_connections/consultation/groups/pilot_audio.rs)

| Receiver observation | Measured result |
| --- | --- |
| Continuing incoming speaker → outgoing Observer | 73 distinct markers from 75 submitted. Interarrival across publication was 31.471 ms. Maximum distinct interarrival anywhere on this leg was 54.133 ms. |
| Source change at the incoming endpoint | 37.104 ms from its last private outgoing-speaker marker to its first public retained-caller marker. |
| First decoded public audio after publication | Retained → incoming in 28.365 ms. Incoming → retained in 28.437 ms. |

The retained caller was on hold during the private consultation, so the trial observes the creation of the public duplex path. The continuing incoming-to-Observer leg supplies the cross-publication continuity measurement. Two received datagrams had no identifiable marker and remain unclassified. Data already in flight, or sent during the interval between first physical entry and confirmed publication, can make attribution ambiguous. This is a measurement at decoding receivers. Audible continuity for every sample and behavior under loss still require evidence.

**Decision for owner review.** Keep the original-bound Rust projection behind the pilot entry. Equivalent Prepare work stayed flat, Begin fell 74.2%, and route staging fell 58.3% in the matched controls. The full ready handoff missed the 25 ms target and recorded SQL. This sample cannot establish a p99, signed end-to-end speedup, or carrier capacity.

Of the 128.912 ms after readiness, **94.139 ms (73%) elapsed before the adapter was prepared**. The scoped measurements identify original reservation at 41.824 ms with 1,197 statement events, physical-fact capture at 28.369 ms with 665, and scene planning at 41.402 ms with 1,131. Scene planning straddles the readiness marker. These scopes and process intervals measure different boundaries. The next proposed change is to share one immutable, generation-bound Session projection across preparation, reservation and physical-fact capture. Preserve current authorization, revocation, expiry, cancellation and the same durable original attempt. Repeat the same signed comparison only on owner authorization. The full Gate 6 matrix remains paused.

[Sanitized timing, SQL and media evidence](orchestration-readiness/native-session-handoff-pilot.json) · [Product revision](https://github.com/eisenzopf/connect/commit/b063dc7a5f899dd86d9cc430320a279ebf820468). The private live log has SHA-256 `56f803ce596c266f40676c80f1296a5b21e147752f0d7e7fb11ddf82a926aa2a`. The tracked evidence file has SHA-256 `3fd78d9f2c2e18347ae6b9ad788e330eb32f68cf6c12110cbccad4759e504a3b`.

The six-control receipt has SHA-256 `c82c25f3f3c5d279832d66f37bf3a75aa9cdf2691dc061d262ba35b78077df75`. The earlier two-control receipt has SHA-256 `c4bb6210eb54c5954c128dea0a9d4b0b7c67d467289c9789a8cffc395b90fb97`. The independent SQL calibration receipt has SHA-256 `5792353147a73199e2ed56f986158d51e20f34e5b57b95c3dcb22f121bf2e191`. [Begin controls](https://github.com/eisenzopf/connect/blob/b063dc7a5f899dd86d9cc430320a279ebf820468/crates/connect-store/src/connection_control/tests/handoff_custody/final_admission.rs#L160) · [Route controls](https://github.com/eisenzopf/connect/blob/b063dc7a5f899dd86d9cc430320a279ebf820468/crates/connect-store/src/connection_control/tests/handoff_custody/installed_routes.rs#L386)

## Rust-owned Session comparison

**Registered before execution.** Compare the ordinary SQLite-backed implementation with a bounded Rust Session owner. Run one signed Session/Observe handoff per implementation, serially on the Mac. Both use the same compiled server and SDK fixture, independent fresh databases, the same three participant roles, PCMU markers and current authorization rules. The first run uses the ordinary path. The second selects the Rust owner. Report both outcomes, including a failed or incomplete handoff.

- **Authority.** Identify when the owner takes control, who may change its live state, how revocation and expiry invalidate it and who commits the role switch. An owner must arbitrate the real handoff from reservation through publication and reject stale or competing changes. Record hydration and handover separately from the timed command. Distinguish any SQLite-backed inputs or compatibility projections still in use.
- **Reservation.** Count actual SQL on the reservation worker, including nested journal calls. Report SELECT, WITH, data-changing and transaction statements, trigger events and elapsed time. The signing, planning and terminal stages have separate measurements. Include any state work moved before reservation.
- **End to end.** Measure SDK submission to physical publication, to the durably recorded result and to the SDK's terminal observation. Also report readiness to publication, first newly decoded audio and the interarrival gap on the continuing leg. SQL counted across all Store threads includes concurrent server work.
- **Controls.** Require one publication and effect attempt, a fresh SDK client's recovery of the same original, decoded private and public media, Observer transmit denial and cleanup. Require a counter-test for a state change before publication and a retry of the same original. Keep one observation per implementation separate from percentile and capacity claims.

### Paired results

**Two handoffs passed, one per implementation.** On December 2 at 9:11–9:12 p.m. Pacific, the Mac Studio ran the ordinary SQLite path first and the Rust-owned path second. Both ran the same compiled binary at `734c0330`, with one Session, three local native endpoints and one signed public Rust SDK operation per run. Each retained a single effect attempt, published once, survived the Observer leaving and recovered the same original receipt through a fresh SDK client. The intentional replay accounts for the second ingress hit. [Sanitized paired evidence](orchestration-readiness/native-session-owner-comparison.json) · [Tested source](https://github.com/eisenzopf/connect/commit/734c03300fb680560a3583871c46924233e6b72c)

**What Rust owned.** At consultation completion, the Rust implementation took ownership of the three endpoint bindings, their negotiated capabilities, the private audience and the roles used to decide this Session's handoff. The signed command bound the exact original, and the owner checked currentness under the same per-Session lock that governed the physical cut. A conflicting change or expiry could deny that cut. Local controls exercised credential revocation, cancellation, stale revisions, a competing original and replay. SQLite continued to supply external credentials, quota accounting, the durable operation and effect journal, receipt recovery and the SDK-visible projection of the committed roles. Established RTP delivery retained its existing generation and withdrawal checks. [Session owner](https://github.com/eisenzopf/connect/blob/734c03300fb680560a3583871c46924233e6b72c/crates/connect-store/src/peer_authority/connection_media/handoff/session_owner.rs) · [Journal transaction](https://github.com/eisenzopf/connect/blob/734c03300fb680560a3583871c46924233e6b72c/crates/connect-store/src/transitions/native_handoffs/owned_journal.rs)

**Setup cost.** The Rust ownership transfer ran before SDK submission and took **5.162 ms**. Its 238 top-level SQL executions comprised 233 SELECTs, three WITH statements and two transaction statements. The ordinary implementation had no transfer stage. Across all traced threads, all fixture setup including calibration recorded 67,602 events for SQLite and 68,108 for Rust. The transfer count is included in the Rust setup total. Each run calibrated two writers and 20 readers.

| Reservation worker | SQLite | Rust owner |
| --- | ---: | ---: |
| Calls | 1 | 1 |
| Time | 39.888 ms | 16.951 ms |
| SELECT | 1,094 | 6 |
| WITH | 8 | 0 |
| Data changes | 5 | 4 |
| Transaction statements | 2 | 2 |
| **Top-level SQL statements** | **1,109** | **12** |
| Nested SQL trace events | 88 | 70 |
| All SQL trace events on the worker | 1,197 | 82 |

The matched reservation executed **1,097 fewer top-level statements (98.9%)**. Its six remaining reads enforced shared quotas. The four writes reserved the original, stored the effect and handoff intent, and appended the journal event. These reservation figures use the real signed worker on both paths. The earlier 1,029-statement result used a separate Store fixture.

| Same monotonic timing boundary | SQLite | Rust owner |
| --- | ---: | ---: |
| SDK submission to signed ingress | 7.831 ms | 7.162 ms |
| Signed ingress to verified media readiness | 57.323 ms | 15.738 ms |
| Verified readiness to physical publication | 213.968 ms | 39.821 ms |
| Synchronous physical entry to publication | 0.917 ms | 0.925 ms |
| SDK submission to physical publication | 279.122 ms | 62.721 ms |
| SDK submission to durable result | 312.362 ms | 97.877 ms |
| SDK submission to SDK terminal result | 354.271 ms | 171.957 ms |
| SDK submission to fresh-client recovery witness | 1,866.635 ms | 1,659.653 ms |

The physical switch executed zero SQL across all registered Store threads in both runs. Across the entire readiness-to-publication window those threads recorded **6,765 and 1,046 events**, respectively. This window includes background and status work. The Rust run met the 500 ms local ceiling and missed the 25 ms warm design target by 14.821 ms. The fresh-client witness also includes the fixture's observation period and client setup.

| Scoped worker operation | SQLite, calls / top-level SQL / elapsed ms | Rust owner, calls / top-level SQL / elapsed ms |
| --- | ---: | ---: |
| Signed admission in Rust | — | 6 / 0 / 0.040 |
| Read original and context | 1 / 266 / 26.304 | 1 / 26 / 2.610 |
| Plan the affected media routes | 1 / 1,131 / 41.443 | 1 / 9 / 1.423 |
| Reserve original | 1 / 1,109 / 39.888 | 1 / 12 / 16.951 |
| Get physical facts | 1 / 665 / 28.195 | 1 / 0 / 0.590 |
| Read scene before Begin | 2 / 1,330 / 55.595 | — |
| Begin and seal selected routes | 2 / 1,882 / 60.152 | 5 / 48 / 6.671 |
| Rust decisions on selected routes | — | 6 / 0 / 0.188 |
| Perform physical cut | 1 / 0 / 0.911 | 1 / 0 / 0.919 |
| Record physical result | 1 / 110 / 7.641 | 1 / 110 / 11.385 |
| Project completed roles and receipt | 1 / 321 / 24.825 | 1 / 315 / 23.117 |
| Read signed status | 6 / 949 / 41.835 | 5 / 791 / 25.445 |

Each scope counts SQL executed on that worker, including calls it made to nested scopes. Durations accumulate over the listed calls. A dash marks an uninstrumented or unused named scope in that implementation. The five Rust Begin-and-seal calls handled readiness and contention within the same original effect attempt. Overlapping scopes and SDK intervals cannot be summed.

| Decoded audio observation | SQLite | Rust owner |
| --- | ---: | ---: |
| Incoming speaker to outgoing Observer, interarrival across publication | 22.926 ms | 60.470 ms |
| First retained caller audio at incoming speaker after publication | 21.153 ms | 68.714 ms |
| First incoming speaker audio at retained caller after publication | 21.121 ms | 68.979 ms |
| SDK submission to first decoded audio in both new public directions | 300.275 ms | 131.700 ms |
| Incoming endpoint, last old-speaker marker to first retained-caller marker | 20.800 ms | 85.890 ms |
| Continuing Observer leg, distinct decoded markers / submitted | 75 / 78 (96.2%) | 46 / 68 (67.6%) |
| Identified audience violations / duplicate markers | 0 / 0 | 0 / 0 |
| Fresh post-publication markers decoded in each new public direction | 36 | 25 |

The continuing Observer leg's gap **increased by 37.544 ms** with Rust ownership. The endpoints received first marked audio on each new public direction about 47.6–47.9 ms later relative to publication. Measured from SDK submission, both new public directions nevertheless decoded sooner in the Rust run. The current run's last old-speaker signal at the incoming receiver arrived just after publication and had been submitted before it. The sender cadence was 20 ms. The continuing leg decoded 96.2% of the submitted markers in the current run and 67.6% in the Rust run. These fractions measure source-marker coverage over the capture window. Establishing network packet loss would require matched wire observations. Both had one unmarked datagram at each of the outgoing and incoming endpoints. These timestamps measure when the fixture dequeued and decoded a marked packet. Speaker playout and the cause of the wider gaps remain unmeasured.

**Recommendation.** Retain the bounded Rust implementation for another comparison and defer production adoption. The paired observation demonstrates a lower reservation cost and an earlier switch and SDK result. The larger decoded gaps and 39.821 ms ready interval leave two open questions. A follow-up should vary execution order and capture sender cadence, relay ingress, route activation and receiver dequeue timing on the same monotonic clock. Repeated runs can then distinguish a scheduling difference from a repeatable media regression. One observation per implementation cannot establish a percentile or capacity across multiple Sessions. The trial collected no allocation-byte counts, query-plan row counts or disk-I/O measurements. The full Gate 6 matrix remains paused.

A separate Store crash-recovery test failed before its intended fault injection. Its child tried to open an installation still owned by the parent fixture and exited with code 101 instead of 86. A cached November 28 test-support binary reproduced the same failure at the same source line. That fixture remains open independently of the two signed handoff results. [Crash fixture](https://github.com/eisenzopf/connect/blob/734c03300fb680560a3583871c46924233e6b72c/crates/connect-store/src/tasks/tests/effect_crashes.rs#L30)

## Selective participant updates

**Protocol registered before running.** Compare two isolated signed native Session/Observe handoffs. Use the Rust Session owner in both arms, with the same executable on the Mac Studio. Run broad delivery first and selective delivery second. Admit four additional signed identities to the Session as control-only participants. The retained caller, outgoing speaker and incoming speaker keep their three native PCMU audio paths. All seven participants subscribe before the measured operation. Each registers a dedicated signed control connection. The six healthy readers drain their ordered control streams after the writer completes the selected deliveries. The outgoing speaker, who becomes the Observer, holds its control read through both the physical switch and the terminal SDK receipt. Its audio decoder continues independently. A signed keepalive reply on each stream also witnesses an empty update count.

| Question | Observation |
| --- | --- |
| Who learns of the handoff? | Record each recipient's role, update count and received bytes. Check all seven subscriptions. For selective delivery the expected recipients are the retained caller, incoming speaker and outgoing Observer. Confirm the unrelated participants are connected and can receive in the broad arm. |
| How much control traffic crosses the boundary? | Count the original signed JSON bytes and four-byte length prefix on verified update reads and match those frames to writer completions. Separately sample received UDP payload bytes on the seven control connections after setup and through each signed drain barrier. This second figure includes QUIC overhead and incidental traffic. The three media connections are measured separately. |
| How fast is the handoff? | Use SDK submission to physical media publication and SDK submission to terminal receipt on the local monotonic clock. Verify that fresh SDK recovery returns the original operation and the physical effect executes once. |
| Does the slow Observer keep hearing the incoming speaker? | Measure the interval between its last decoded incoming marker before publication and its first one afterward. Record the marker cadence, decoded coverage and overlap with the delayed control read. A 20 ms nominal frame interval provides context. |

The two observations can establish recipient selection, measured bytes and continued decoded media under the injected delay. A latency distribution and capacity at 100,000 Sessions require a separate workload.

## Selective delivery results

Both signed Session/Observe handoffs passed on the Mac Studio. Broad delivery wrote seven hints. Selective delivery wrote three, one each for the retained caller, incoming speaker and outgoing Observer. The four other Session members had the same local role and connection count after the handoff. Each remained subscribed and answered its signed drain barrier. [Sanitized paired receipts](orchestration-readiness/native-selective-update-comparison.json)

| Measured on the local Mac | Broad | Selective |
| --- | ---: | ---: |
| Session update recipients out of seven | 7 | 3 |
| Recipients examined by the Session owner | 7 | 3 |
| Signed and framed Session update bytes | 3,129 | 1,341 |
| UDP payload bytes received on seven control connections through their drain barriers | 7,919 | 5,984 |
| SDK submission to physical media switch | 47.895 ms | 47.511 ms |
| SDK submission to durable result | 95.277 ms | 94.749 ms |
| SDK submission to terminal result | 185.530 ms | 169.851 ms |
| Observer control read held | 1,873.297 ms | 1,865.042 ms |
| Observer decoded incoming audio gap across the switch | 17.020 ms | 37.026 ms |
| Observer distinct incoming markers / submitted | 65 / 69 | 55 / 67 |

| Participant | Broad hints / signed bytes | Selective hints / signed bytes |
| --- | ---: | ---: |
| Retained caller | 1 / 447 | 1 / 447 |
| Incoming speaker | 1 / 447 | 1 / 447 |
| Outgoing speaker, then Observer | 1 / 447 | 1 / 447 |
| Control-only participant 1 | 1 / 447 | 0 / 0 |
| Control-only participant 2 | 1 / 447 | 0 / 0 |
| Control-only participant 3 | 1 / 447 | 0 / 0 |
| Control-only participant 4 | 1 / 447 | 0 / 0 |

Selecting by the affected participant and original membership epoch saved **1,788 signed update bytes (57.1%)**. Both arms sent the same kind of authorized Session revision hint. The separate UDP totals include encrypted control traffic, QUIC acknowledgements and any unrelated notifications during each connection’s observation window. They exclude the IP/UDP headers and the three media connections.

The selective run changed SDK-to-switch time by **-0.384 ms**, terminal time by **-15.679 ms**, and the Observer’s decoded gap by **+20.006 ms**. The owner published the media switch before dispatching the hints in both arms. The audio gap measures receiver dequeue and decode of identified incoming PCMU markers at a nominal 20 ms cadence. Speaker playout and transport-buffer saturation were outside the trial.

The six healthy readers drained before the Observer resumed. A fresh signed Observer snapshot then recovered its committed role and topology revision. Each arm recovered its original signed operation and executed the media switch once. Each audio trace contains identified incoming markers on both sides of publication while the Observer reader was paused. Both traces recorded zero audience violations and zero duplicate markers.

Five local regression tests also passed. They cover scoped recipient selection and replay, a full queue beside a healthy reader, revocation before delivery, the scope and contents of a revision hint, and exact counting of signed frames through buffering. The paired JSON lists each test and its captured log digest.

The first two setup attempts stopped before SDK submission because the fixture used underscores in new identity aliases. Connect requires lowercase letters, digits or hyphens. The reported pair used valid aliases, completed on the same code revision and ran serially.

Use selective notifications for interests defined by a participant’s own role and routes. A subscriber tracking the entire Session topology has a different interest and needs its revision changes. The broad comparator is an explicit pilot mode. One ordered pair establishes the fan-out and byte difference for this handoff. It provides two timing observations. Repeat in alternating order before drawing conclusions about latency, and exercise slow or congested transport and multiple Sessions before estimating deployment capacity.

[Matched runner](https://github.com/eisenzopf/connect/blob/005a3471e358837eed838338d618b3d0bbd030dd/scripts/compare-native-session-updates.py) · [Dispatcher](https://github.com/eisenzopf/connect/blob/005a3471e358837eed838338d618b3d0bbd030dd/crates/connect-service/src/session_update_pilot.rs) · [Signed receiver fixture](https://github.com/eisenzopf/connect/blob/005a3471e358837eed838338d618b3d0bbd030dd/crates/connect-server/tests/support/canonical_native_connections/consultation/groups/pilot_updates.rs)
