# One signed native Session handoff

**December 2, 2026 · Registered before the live run.** The adoption question is whether a Rust projection of the affected routes can remove repeated Store work while preserving one real handoff, its permissions and its audible result. The same-original Store comparison has completed. The single live trial is pending.

[Runtime proposal and worked examples](connect-session-runtime-proposal.md#statechart-review-and-worked-operations) · [Local HTML](connect-native-session-handoff-pilot.html) · [COS-03 verification](cos-03-progress.md)

## Scope and route

Run one EdDSA-signed `session.handoff` through the public Rust SDK, local native listener, Connect Service, Store and rvoip on the Mac Studio. Three native audio endpoints take part. The incoming speaker consults privately with the outgoing speaker before the change. The retained caller and incoming speaker become the public speaking pair. The outgoing speaker becomes an authorized receive-only Observer for this Session. The Conversation default stays in force for other Sessions.

Use one public logical operation ID and trace the original effect through durable admission, actual physical publication, a terminal receipt, and SDK recovery. The specific test is `signed_native_session_observe_runtime_pilot`. The ordinary signed cohort expands to two signing algorithms and four policy combinations. This pilot selects just one combination.

## Scope of the optimization

The opt-in path reuses a validated scene when the original begins. A single committed snapshot supplies the selected origins’ state, credentials, lifetime and revocation keys. Rust evaluates each proposed route against those immutable facts while the exact authority is held. The physical cut still rechecks current ownership, actual transport evidence, cancellation, deadline and selected formats. Existing durable intent and outcome commits retain their contract. Further movement of live Session authority out of SQL needs a separate implementation decision.

## Evidence available before the live trial

| Baseline | What was observed | Valid comparison |
| --- | --- | --- |
| Matched Store control on one original, one held writer, three physical origins and six directed selections | Original selector executed 434 top-level SQL statements, including 422 SELECTs. Candidate executed 181, including 176 SELECTs. The six in-memory edge decisions executed zero SQL. Both returned the same route roles, original bindings, supported formats, lifetimes and subscription rights for the fixture. The primary command connection was held during both selections. | **253 fewer statements, a 58.3% reduction in this selection stage.** This has the same input and scope on both sides. |
| Authorization controls | Two focused Store tests passed. They cover rejection of a stale deadline, foreign original, duplicate route, unsupported media format and invalid Observer source, and check which installed routes a candidate credential revocation withdraws. The SQL instrumentation separately passed a reader, writer and worker-thread self-check. | Local safeguards and counter calibration. End-to-end audio still requires the trial. |
| Historical direct-controller run | A prior native audio fixture submitted the command via its HTTP controller helper. One completed Session/Observe case executed 6,696 SELECTs, 43 WITH statements and 33 writes in tagged Store calls. The prior run used earlier mixed Store/Service revisions. | This identifies expensive phases. The command transport, build and measurement boundaries differ from this signed SDK pilot. |
| Existing signed Rust fixture | Its source exercises EdDSA and ES256 × Session/Conversation × Observe/Leave, eight cases in total. We do not have a matched legacy signed Session/Observe readiness-to-publication latency measurement for this comparison. | One candidate observation can show whether it met the declared threshold. A signed-path speedup and a p99 require additional measurements. |

[Historical Store and live census](orchestration-readiness/session-runtime-live-sql-census.json) · [Existing signed SDK cohort](https://github.com/eisenzopf/connect/blob/3121332f13099e20d60530764a5ace5fcc761593/crates/connect-server/tests/support/canonical_native_connections/consultation/groups/sdk_movements.rs#L526)

## Live verification criteria

1. **Identity and authority.** The original completes once and can be recovered through the public SDK with the same identity. Check the retained endpoint, incoming role and Observer disposition. Preserve isolation of private consultation and prevent the Observer from publishing after the cut.
2. **Decoded audio.** Mark each source and sequence, decode at the actual receivers and verify required private and public directions. Report distinct observations, duplicates, unexpected audiences, last/first samples around the cut and interarrival gaps. A missing required leg or observed audience violation fails the functional trial. Report sampling limits and unresolved gaps explicitly.
3. **Latency.** Measure signed ingress, the instant when Core first matches usable duplex evidence to the original, adapter preparation, durable Begin, physical entry/publication and terminal recording on a local monotonic clock. Report both ingress-to-publication and command-ready-to-publication. The design target is 25 ms for a warm local ready handoff. Compare this one observation with 25 ms and the 500 ms ceiling separately. Cold work on a pre-warmed call remains part of ingress-to-publication.
4. **Store isolation.** Use calibrated actual statement counters from registered runtime Store connections. Distinguish work on the operation's scoped worker from process-wide activity during the same window. Report zero/nonzero for the six Rust route decisions, the physical cut, and command-ready-to-publication separately. Zero inside the selector alone cannot establish that the full ready handoff is independent of SQL.
5. **Adoption decision.** A correct run with the matched reduction supports retaining this bounded optimization for further comparison. A missed continuity, authority, identity, timing or SQL criterion stays visible even if Cargo returns success. Carrier capacity, video, alternate transports, a percentile and the Gate 6 matrix require their own evidence.

## Results

The one signed live result will be recorded here under its original run identity. The full matrix remains paused pending separate owner approval.

Local evidence digests for the preflight receipts are `c4bb6210eb54c5954c128dea0a9d4b0b7c67d467289c9789a8cffc395b90fb97` for the matched Store controls and `5792353147a73199e2ed56f986158d51e20f34e5b57b95c3dcb22f121bf2e191` for the independent SQL measurement self-check.
