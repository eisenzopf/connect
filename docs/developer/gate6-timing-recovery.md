# Gate 6 timing and worker recovery investigation

2026-11-08. Owner-requested investigation for the worker running the G6-058
integration matrix. Base: `e786485d` on `codex/gate6-media-continuation`;
isolated work: `codex/g6-timing-investigation`. This is an investigation and
handoff, not a G6-054/G6-058 completion claim or publication action.

## Decision

Keep timing and transport execution in rvoip. Connect supplies durable policy,
operation identity and lifecycle orchestration; applications use the public SDK.
Do not add a global timer service that every packet must await. Establish one
explicit cadence owner per audio mix, one source-clock mapping per synchronized
source group, and independently progressing transport writers and readers.

Use existing clock implementations first. Consolidate algorithms only after an
identified invariant fails across implementations. A clock-correctness defect,
late scheduling, queue contention, receiver buffering, and a failed test
collector are separate failure classes and need separate evidence.

## Architecture and distance to the product vision

The intended stack is:

```text
Parley UI / application / agent domain decisions
  -> public Connect SDK (conversation, message, session, consult, handoff)
  -> Connect server listeners + service + durable store/journal
  -> rvoip live connection/stream/scene orchestration and current policy checks
  -> native UCTP, WebRTC and SIP/provider adapters
  -> independently progressing endpoint media and control
```

The server composes durable jobs, credentials, authorization and lifecycle.
rvoip owns live media mechanics. Provider adapters attempt actions and report
outcomes; they do not own Connect storage or invent durable retries. This is the
right abstraction direction. An abstraction is not complete merely because an
interface exists: timing, bounded work, queue expiry, exact-generation cutover
and cancellation must also hold through the complete path.

The VoIP 3 product promise is conversation continuity across people, agents,
media and devices through that small SDK. The current Parley reference app is
useful proof of a local public-SDK surface. Its README records 37 installed checks
and 100 application component checks on named Mac/ARM profiles. Those are
recorded prior results, not rerun in this investigation; they do not establish
the complete consultation/handoff/provider journey or the G6-058 workload.
The public v0.1 release is explicitly local macOS scope. Current source documents
broader hosting work, but a carrier-operable product cannot be inferred from a
local demo or a count of implemented tasks. Reliable complete-path media,
recovery and operational qualification remain delivery gates.

Evidence: [repository overview](../../README.md),
[architecture responsibilities](../ARCHITECTURE.md),
[Parley execution scope](../../examples/parley-on-connect/README.md),
[approved product outcomes](../connect-gate-6-plan.html#outcome).
The reference app records the owner's November 2 ARM selection and x86 deferral;
resolve the exact current target with its owner rather than silently treating
older x86 planning text or newer ARM results as equivalent qualification.

The reported 2,000 failures are a warning about the development feedback loop,
not evidence that one developer is incapable or that the entire architecture
must be replaced. This investigation has not independently enumerated those
2,000 attempts. It does establish a missing concurrency isolation invariant,
while the active worker reports a separate collector failure. Repeating the full
matrix mixes these failure classes and hides causal progress. The plan needs
explicit experimental gates; the architecture needs enforceable execution
contracts; individual blame is not supported by the evidence inspected here.

## Correct the baseline before acting

The main checkout `d2297bd9` is older than the integration work. In `e786485d`:

- `connect-scene-audio-lock-boundary.patch` already releases the scene member
  lock around the audio mix and reacquires current members for direct routes.
- Audio recovery, retained queues, terminal timing summaries, worker joins,
  visual-recipient isolation and egress-clock handover have additional repairs.
- `scripts/check-gate6-browser-media.py` already classifies Core delivery
  refusal stages/problems; its scope warns that the historical audio-labelled
  event can include other media. The old 5,390-refusal total is not a current
  count or evidence that every refusal was an audio packet loss.
- Browser and deployment profiles have advanced. Use the integration worker's
  frozen actual candidate; do not rerun the old October profile by accident.

The integration chat's compact snapshot also reports a current native fixture
that tries to return approximately 300 KB of decoded-video receipts through a
64 KiB control response, plus separate deadline failures. This is reported
evidence from that worker, not a locally reproduced finding. That worker owns
its bounded receipt-metadata repair. Timing changes cannot fix an oversized
control response. Do not duplicate that patch here.

## Borrow established designs

These are primary implementation/documentation references, inspected November
8. The recommendations below borrow architectural contracts; this investigation
does not vendor their code or claim to have executed their test suites.

| Reference | Established mechanism | Apply to rvoip |
| --- | --- | --- |
| [PJSIP 2.16 Master Port](https://docs.pjsip.org/en/2.16/api/generated/pjmedia/group/group__PJMEDIA__MASTER__PORT.html) | A clock generator drives passive media ports in both directions. | Give the audio pipeline an explicit cadence owner; do not infer its clock from arrivals or control completions. A clock callback must have bounded work. |
| [GStreamer clocks](https://gstreamer.freedesktop.org/documentation/application-development/advanced/clocks.html) | Pipeline clock, buffer timestamps and running-time are distinct; sinks synchronize using the configured latency. | Separate capture coordinates, local monotonic scheduling and presentation. Do not overwrite source time with a delayed worker's wake time. |
| [GStreamer rtpbin](https://gstreamer.freedesktop.org/documentation/rtpmanager/rtpbin.html) | RTP sessions synchronize through RTCP sender reports; original reference timestamps can be retained as metadata. | Preserve RTP-to-reference mapping and its provenance across translation/mixing; bounded correction and reset rules belong in the contract. |
| [libwebrtc synchronization at e1eae8f](https://webrtc.googlesource.com/src/+/e1eae8f40c8ac3e7ba88cc1f537f6e3f9cdd1e2a/video/rtp_streams_synchronizer2.cc) | A periodic synchronization controller estimates audio/video RTP-to-NTP relationships and adjusts playout delays. | Synchronization control is distinct from packet forwarding and audio cadence; unknown mapping remains unknown. |
| [libwebrtc task-queue pacer](https://webrtc.googlesource.com/src/+/refs/heads/main/modules/pacing/task_queue_paced_sender.cc) | Outgoing packet pacing has its own queue-owned execution and scheduling. Inspected blob `ff30577c3656cc37e146efd84cc4c55e44dabb8c`. | Per-output pacing must not become a session-wide serialized network wait. |
| [RFC 3550](https://www.rfc-editor.org/rfc/rfc3550.html) | RTP sampling timestamps and RTCP reference-clock relationships support media synchronization. | SIP signaling timers are not the media sampling clock. Remote timestamps need explicit mapping, not subtraction of unrelated machine clocks. |

No new PTP/NTP infrastructure or one network-global master is justified by the
current evidence. Distributed playout synchronization across several machines
is a different requirement from preserving AV synchronization through one
server. A shared host clock cannot remove endpoint capture-clock drift.

## Existing ownership map

Paths below are relative to the prepared rvoip source unless marked Connect.

| Boundary | Current owner | Finding / required next proof |
| --- | --- | --- |
| Audio mix cadence | `foundation/rvoip-core/src/conference.rs` | One original Tokio worker, 20 ms interval, skipped missed ticks. It still acquires the unguarded member registry before the guarded branch. Investigate with original-worker media regressions. |
| Scene metadata and direct media | `foundation/rvoip-core/src/staged_streams/media_scene.rs` | Scene lock is released around audio, but audio and direct work still execute sequentially on the same worker. Measure actual work before deciding to split. |
| Codec/mix and original PCM | `foundation/rvoip-core/src/staged_streams/guarded_audio.rs` and its modules | Synchronous bounded processing and current source/target checks. Numerical source timelines and local cadence are distinct. Codec cost and lock cost need separate observation. |
| WebRTC ingress/egress | `webrtc/rvoip-webrtc/src/canonical/media.rs` | Owned spawned workers and per-port close/join exist. Sequentially awaiting already-spawned handles during cleanup does not serialize their execution. |
| Media graph fanout | `foundation/rvoip-core/src/media_graph.rs` | Separate sink pumps and bounded queues exist. Do not replace these with a session-wide writer. |
| WebRTC clock mapping | `webrtc/rvoip-webrtc/src/peer/source_clock.rs` | Shared audio/video source identity, rates, generation and RTCP mapping. |
| Native clock mapping | `uctp/rvoip-uctp/src/staged_media/source_clock.rs` | Canonical connection's bounded clock group; does not itself perform IO. |
| Native SDK control | Connect `crates/connect-client/src/sdk/worker.rs` | Single signed reader and correlated in-flight requests. Some branch work awaits negotiation/writes. This is an audit candidate, not a proven current deadlock. Media IO must be checked separately. |
| Durable authority | Connect service/store plus rvoip policy interface | Current authority and revocation fences remain mandatory. Compare minimal policy with production policy to isolate contention. Do not replace current checks with stale snapshots. |

## BridgeFu pump: preserve what is already solved

The owner's reminder changes the emphasis: do not describe rvoip as missing a
pump architecture. Its existing cross-transport bridge already uses independently
progressing media-graph sinks:

- `foundation/rvoip-core/src/orchestrator.rs`,
  `prepare_cross_bridge_for_commit`, obtains the two source graphs and installs
  directional routes. The public `bridge_connections` path uses these graphs.
- `foundation/rvoip-core/src/media_graph.rs`, `SinkQueue::offer`, enqueues
  without awaiting the destination and drops the oldest queued frame when full.
  The Add command spawns a separate task for each sink's `target.send` loop.
- `foundation/rvoip-core/src/bridge/frame_pump.rs` also retains a per-direction
  pump with its own transcoder. It must not be mistaken for the current complete
  graph-backed public bridge path, or called a common master timer.
- Existing `tests/bridge_pump.rs` explicitly tests full-target backpressure,
  independent enabled directions, slow graph initialization and a slow data
  direction. Their names alone are not fresh pass evidence; any executions in
  this investigation are recorded separately in the evidence file.

The multiparty path is separate: `orchestrator/participant_control.rs` creates a
`Conference::start_staged` worker. That worker calls `GuardedMediaScene::tick`,
which calls audio processing before direct forwarding. T1's unrelated registry
wait occurs before that call. Correct bridge sink ownership therefore does not
remove this separate wait, and T1 does not replace or redesign the bridge pump.
Likewise the per-peer sans-I/O WebRTC driver is another existing event-loop
owner, not a missing application master timer.

This finding strengthens the reuse decision: keep the proven bridge pump
pattern, map the actual failing scene to its execution owners, and close only
uncovered dependencies. A conference audio/direct split remains conditional on
measured starvation in this scene, not on a general claim that Rvoip lacks
independent workers. The external references validate these ownership contracts;
they are not a reason to rebuild working Rvoip components.

## Worker execution contract

An owned Tokio task is an independently polled future, not a dedicated OS thread.
Spawning each component helps only if no shared lock, serial command loop or
synchronous CPU-heavy callback can stop the others. Use one explicit owner per
long-lived IO loop and bounded queues between owners. Cancellation must reach
and join the original workers; joining already-running workers sequentially is
not the serial-execution problem.

The contract to enforce is: audio cadence progresses while a video output is
blocked; each output writer progresses independently; ingress/control can report
revocation while egress is blocked; resource replacement retires the exact old
generation before accepting its successor's authority; all original owners are
joined at the end. Source clocks are data with provenance, not a central async
service every worker waits on. CPU-heavy work needs bounded execution capacity
and ordering. Merely adding more Tokio tasks does not prove any of these claims.

The current combined scene worker is a candidate for an audio/direct split, but
the split requires a measured dependency and preserved cutover/privacy tests.
Do not create a task per individual packet or replace current authorization with
cached permission to meet cadence. A dropped/expired frame must remain visible
as a classified outcome.

## Distinct change sets

### T1: remove the unrelated conference-registry wait

Two regressions run the original `Conference::start_staged` Tokio task with
real authorized guarded audio/video routes while holding the unguarded member
registry. They require actual queued delivery, independently decode the audio,
and abort/join the original worker even on the negative attempt.

The minimal repair moves acquisition of `task_members` below the guarded
branch. It does not change the scene, its authority, clocks, queue capacity,
codecs, transport, or cleanup owner. This proves isolation under that controlled
lock hold; it does not prove the lock is held during a failing integration run.
Production call-site inspection principally finds it in cleanup for guarded
sessions, so do not present this as the established integration root cause.

### T2: observe original-worker scheduling, not only scene inter-tick gaps

Capture the actual deadline returned by Tokio's interval, task wake time and
completion time. Retain fixed numeric summaries on the original worker:

- scheduled deadline to wake: scheduling lateness;
- wake to completion: callback work, including any waits inside it;
- completion beyond scheduled deadline plus one period: missed work deadline;
- started/completed/interrupted tick counts, including cancellation during work.

The existing scene summary remains useful for metadata, lock, audio and direct
processing subdivisions. It cannot by itself distinguish a late scheduler wake
from a long preceding callback. New observations are diagnostics, not latency
qualification or a source-clock replacement. Correlate guarded workers by the existing scene identity. Emit only at original-worker
termination through the existing diagnostic target; no per-packet logging.

### T3: one bounded integration outcome collector

Owned by the integration worker. Preserve full decoded receipts in the owned
artifact, send bounded references/counts/digests through control, and verify the
artifact before accepting the verdict. Prove oversize failure before, success
after, plus truncation/digest/identity refusal. Do not increase the public 64 KiB
limit or replace decoded evidence with a boolean. This change is independent of
T1/T2 and should be evaluated on its own original failing cell first.

## Recovery sequence and decision gates

1. **Freeze one current candidate and inventory.** Record commit, patch lock,
   prepared-source hashes, executable/profile, browser/OS/architecture and the
   exact original test names. Distinguish the current ARM run from the approved
   native x86_64 target; neither automatically qualifies the other. Preserve
   original failures, including setup or collector failures.
2. **Fix the demonstrated collector blocker first.** Rerun exactly its original
   cell once. Separate collection, control deadline, privacy, media quality and
   cleanup outcomes. A failed collector makes the affected verdict unavailable;
   it does not automatically prove bad media or good media.
3. **Apply independently verified T1/T2.** Record each patch's before/after
   result. Run one unchanged failing integration scene with the bounded summary.
   Avoid changing browser, timing thresholds, codecs, buffering and observers in
   the same comparison.
4. **Choose a branch from measurements.** High wake lateness with small callback
   work directs investigation to executor/CPU contention. Large audio work
   directs it to codec/mixer cost or its locks. Large direct work directs it to
   fanout/admission. Ordinary scene costs with bad media require packet/clock/
   receiver investigation. A control timeout alone is not evidence of timer
   failure. An active hang may prevent terminal summaries; use an externally
   bounded capture, preserve the unjoined state, and never call forced cleanup
   a passing lifecycle result.
5. **Trace one original source through the active pipeline.** For a bounded
   observation window retain source/generation, RTP sequence and timestamp,
   reference mapping, monotonic admission/egress times, queue age and refusal
   reason. Correlate exact packets or sample intervals. Do not subtract p95s
   from different populations or subtract remote monotonic clocks. Determine
   the first boundary where content progression or mapping differs.
6. **Engine-versus-policy control.** Run the same source, codecs, media topology
   and observed output through actual rvoip with a minimal deterministic policy,
   then through Connect policy. Keep the media driver and clocks identical.
   Browser-native RTC remains a useful separate control, but bypasses both
   rvoip and Connect and cannot distinguish them.
7. **Make a structural split only for a reproduced dependency.** If direct work
   stalls audio (or vice versa), give audio cadence and direct forwarding owned
   tasks and separate mutable queues. Reconciliation must not retain their
   processing locks. Preserve exact-generation cutover, revocation, bounded
   retained media and joins of both original workers. Inject a stopped video
   recipient and prove unaffected audio, control and another recipient progress.
   If CPU work is the cause, use bounded codec execution with per-stream order;
   do not create an unbounded `spawn_blocking` job per frame.
8. **Qualify one complete path.** First establish the smallest public-SDK
   message/invite/duplex/end/history journey on one original direct path. Then
   run that path's required participant changes, upgrade, replacement and
   faults, including the required four-participant/six-slot/two-session workload.
   A two-peer diagnostic is not a completed G6-058 cell.
9. **Repeat only after the mechanism is stable.** Twenty consecutive unchanged
   candidate runs across fresh starts and at least two runner allocations is a
   proposed bounded repeatability check, not a production reliability estimate.
   Every attempt counts; a failure stops promotion. Preserve the existing media,
   privacy, recovery and cleanup thresholds. Expand transport/SDK/provider
   coverage only after this path is retained as a regression baseline.

## How to tell whether the work is converging

Keep one experiment ledger for the selected original cell. Each row records:
source/profile digest, hypothesis, exact failing boundary, single changed factor,
predicted observable difference, actual result, original-worker cleanup outcome,
and the next decision. A failed run stays in the denominator. Setup/collection
failure is its own category; do not relabel it a media pass or erase it on retry.

The first causal result here is specific: with the same held unrelated registry,
both audio and video time out before T1; both deliver after T1 with unchanged
test sources. This closes one concurrency hypothesis. It does not close the
separate AV-quality hypothesis. A larger passing component-test count is not the
convergence metric for the original failing cell.

For that cell, converge by reducing the earliest unexplained boundary: reliable
artifact collection first, then attributed scheduling/work/queue/clock behavior,
then decoded media satisfying the unchanged threshold, then recovery/privacy/
cleanup for the whole required workload. Keep the successful path as a retained
regression. Broaden the matrix only when this exact path remains repeatable.

## Stop rules

- Stop broad matrix reruns while a narrower original failure is unexplained.
- Stop clock/scheduler changes aimed at a collector-size or control-schema error.
- Stop adding retries, raising deadlines or enlarging queues without a proved
  mechanism and explicit contract review.
- Stop the same hypothesis after three controlled experiments fail to produce
  its predicted difference; improve the boundary observation or reject it.
- Do not rerun a passing suite unless code, a failure or an unresolved concern
  justifies it. Reserve repeated executions for the named repeatability gate.
- No acceptance promotion from sibling component tests or different revisions.

## Verified delivery and reproduction

- `3f1aadf0`: T1 regressions and registry isolation. **Before: 0 passed,
  2 failed. After: 2 passed, 0 failed**, with byte-identical regression sources.
- `15f5f7b1`: T2 original-worker timing and reproducible focused runner.
  **161 passed, 0 failed** across conference ownership, timing, guarded mixer,
  media scene and existing scene-summary regressions. Inputs and binary remained
  unchanged during the check. These are macOS arm64 debug component results.
- Existing public bridge controls: **4 passed, 0 failed**, covering full media
  target, independent directions, slow graph initialization and slow data
  direction. These run the actual Orchestrator/graph with mock streams; they do
  not claim real SIP/WebRTC endpoint qualification.
- Dependency preparation, repository formatting, Python syntax and whitespace
  checks passed. Existing compiler warnings remain in the private build log.

In a checkout containing both commits, run:

```sh
python3 scripts/check-gate6-timing-workers.py --output .local/timing-worker-check-1
```

The output directory must be new. The runner prepares pinned dependencies,
builds the original Core library tests, verifies required test inventory,
executes four bounded groups, and records all steps, hashes and failures.
If the dependency lock has advanced, preserve the old prepared directory and
prepare a fresh one using the repository's existing procedure.

When integrating into a newer candidate, append only these three patch records
and their files; do not overwrite the worker's newer source-lock. Preserve the
counterexample and isolation repair as a pair. T2 observes the original worker
and correlates its numeric summary with the existing scene ID; enable the
existing `rvoip_core::audio_summary=debug` target. It is already part of the named
transport diagnostic filter. No complete G6-058 result is claimed here.

## Handoff acceptance

Read the accompanying `docs/evidence/gate-6/timing-worker-investigation.json`
for actual commands, source/log/binary digests, negative attempts, after results
and unrun scopes. Review T1 and T2 as separate changes; the supplied T2 patch
and runner are based on T1. T3 remains the integration worker's change. The combined-scene split and a shared timing API
remain conditional work, not silently implemented architecture changes.
