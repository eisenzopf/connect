# A Rust session runtime for 100,000 concurrent Sessions

**Proposed for owner review · December 2, 2026.** Make Rust the authority for live Session state. A warm handoff should switch locally in tens of milliseconds. Qualify 100,000 concurrent Sessions under declared media and control loads before making a capacity claim.

[Current COS-03 verification](cos-03-progress.md) · [Governing orchestration plan](connect-orchestration-state-machine-plan.html#COS-03)

## What the measurements say

Eight successful local Store fixtures exercised original lookup, planning, the physical-outcome interface, and completion. Across the four combinations of Session or Conversation scope and Observe or Leave, the average was **5,255.5 top-level SQL reads, 36.5 data-changing statements and 18 commits per handoff**. The read range was 5,163–5,348. Prepare averaged 1,025.5 reads and Begin averaged 1,097. These are executed statements. The fixtures used three native connections and a controlled physical outcome. Client polling, SQLite trigger work, and media traffic are excluded from these counts. They establish the cost of this Store path, not a carrier-wide average. [Statement census and method](cos-03-progress.md#measured-store-statement-counts)

A separate live failure logged 531 refusals to acquire a database connection during one handoff. In 506 of those refusals the status call was using the command connection. Repeating the first half of a successful read amplified the collision. After isolating the planner, a live handoff could still record attempt 1 and expire before acquiring the final publication writer. Two runs of that same revision produced different outcomes. A five-second timeout had concealed both excess work and scheduler sensitivity. [Live results and traces](cos-03-progress.md)

On Connect's bundled SQLite 3.46.0 we also measured **bad access paths**, independently of the retry bug. Looking up an original by its indexed logical key took 17 SQLite VM instructions; the handoff primary-key lookup took 14. Repeating even these indexed queries costs work. Two other queries grew with data that had nothing to do with the requested Session.

| Query on an isolated copy of the handoff fixture | Small fixture | Add 10,000 unrelated records | Returned data |
| --- | --- | --- | --- |
| Fetch the count and page of causal events for one original | 1,595 VM instructions | 221,595 after adding events for the same recipient | The same two events |
| Look up installed routes for one Session | 83 VM instructions | 120,084 and 10,002 full-scan steps after adding Connection/lifetime pairs in 5,000 other Sessions | The same three routes |
| Repeat that route lookup with the proposed covering index | — | **86 instructions, zero full-scan steps** | The same three routes |

The index tested was `connections(session_id, observed_runtime_id, state, id, generation)`. It is a candidate for the SQL paths that survive migration. The Rust equivalent is an owner-local list of this Session's connections, plus direct indices for ID/generation lookup. For causal history, directly index operation→fact IDs, then apply current recipient visibility on the small candidate set. The synthetic data modeled the joined rows and matching values. These counts measure work, not milliseconds. [Measurement record](orchestration-readiness/session-runtime-baseline.json)

## Ownership and execution

<!-- runtime-diagram -->

The signed SDK sends UCTP commands to Connect Server. Connect authenticates the command, resolves its tenant and logical operation ID, and routes it to the owner of the affected resource. The existing typed statechart is the reviewable source of transition rules. A reducer consumes the event and a typed current view and emits changes, required evidence and correlated effects. Each rvoip adapter continues to own its transport, codec, sequencing and native readiness evidence.

| Component | Owns | Work on its normal path |
| --- | --- | --- |
| Conversation and policy owner | Membership, shared roles, authorization generations, and affected-resource subscriptions | Publish a new policy generation on a relevant change. A Session-scoped move reads a compatible version. A Conversation-wide role change coordinates only affected owners. |
| Session shard | Session lifecycle, active Connections and tracks, selected sender/receiver, readiness receipts, in-flight original operations, and expected revisions | Route by tenant and Session ID. Execute one bounded synchronous transition at a time for that Session. Release ownership before dispatching work that waits. |
| Media route | Published immutable route for each delivery direction, its generation, and the scoped fence that can disable it | rvoip resolves the route at setup. A packet uses an installed handle. On an authorized change, publish a new generation or synchronously invalidate the affected handle. |
| Bounded effect workers | Transport/codec preparation, external calls, persistence, and cleanup | Independent work runs concurrently. Each completion returns to the owner carrying the original ID, effect ID, attempt and owner generation. |
| Journal and recovery | Original identity and intent, externally significant attempts, outcomes, tombstones, and subscriber history | Commit the minimal records needed for the command's promised guarantees. Project or archive history independently. |

Reuse Connect's installed-media generation/fence and rvoip's prepared cut. Core already distinguishes a published cut from an explicitly unpublished token that can be retried. That distinction decides whether another physical attempt is safe. The existing sharded control registry is a starting point. Its process limit of 256 control owners is a work limit and supplies no evidence of 100,000 resident Sessions. [Installed-media handle](https://github.com/eisenzopf/connect/blob/4203f30e897dce0af4b32fe0323f0427d69c6d38/crates/connect-store/src/peer_authority/connection_media/established.rs) · [Generation and revocation](https://github.com/eisenzopf/connect/blob/4203f30e897dce0af4b32fe0323f0427d69c6d38/crates/connect-store/src/media_authorization.rs) · [rvoip cut and exact outcome in the pinned Connect patch](https://github.com/eisenzopf/connect/blob/4203f30e897dce0af4b32fe0323f0427d69c6d38/patches/rvoip/connect-managed-participant-cold-final-cut-and-owned-post-custody.patch) · [Control owner limits](https://github.com/eisenzopf/connect/blob/4203f30e897dce0af4b32fe0323f0427d69c6d38/crates/connect-service/src/orchestration_owner/capacity.rs)

## Data layout and access cost

Design for the questions the runtime actually asks. No SQL is required for the active Session, current route selection, ordinary live status, or packet delivery.

| Runtime question | Proposed structure | Cost and bound to verify |
| --- | --- | --- |
| Which Session owns this event? | Shard-local hash index from tenant and public Session ID to a generational slot in a slab | One keyed lookup followed by direct indexing. Keep bounded public IDs at ingress and use compact typed handles internally. Reject a stale slot generation after reuse. |
| Where should this packet go? | An installed direction-specific route handle, immutable selected endpoints and generation, and a scoped revocation fence | Direct access and a cheap validity check. No per-packet SQL, allocation, string hashing, actor mailbox or signaling mutex. Forwarding a source to k subscribed recipients costs O(k). |
| What must change on a handoff? | Compact adjacency lists of actual subscriptions; reverse indices from Connection/track/policy to affected routes | Update the affected edges. Avoid scanning every Session, building every possible participant pair or cloning the entire conference. Reuse unchanged route data across generations. |
| Has the required media arrived? | Per-candidate readiness slots keyed by track, direction and generation, with compact evidence flags or counters | One targeted update per readiness event. A stale keyframe, previous track generation or audio-only success cannot authorize a required video move. |
| What is the status of this operation? | Per-owner index from the authenticated original ID to a small current receipt, with bounded hot retention | One scoped lookup and a current visibility check. Full causal-event history is paginated separately. A cache eviction preserves duplicate protection through the ledger. |
| Which work or expiry is ready? | Bounded work queues for active Sessions and a sharded deadline heap or timing wheel | No per-idle-Session thread, polling loop, timer or preallocated mailbox. Reserve capacity for completions and revocations. One tenant or large conference cannot consume it all. |

Keep mutable control data on one owning shard and use immutable shared snapshots for readers. Publish only the changed route set. A cross-shard move reserves the named old/new generations with a single operation coordinator. Messages between owners carry revisions and have a deadline. No owner blocks holding a lock while waiting for another owner. Scope revocation precisely so a genuine permission change can stop delivery immediately while unrelated routes continue.

## One handoff, including failures

1. **Admit.** Authenticate the signed request, deduplicate the original ID and intent, read the named Session and policy generations, and reserve the specific move. Return explicit admission or backpressure within the request's control budget.
2. **Prepare.** Transport, codec and receiver preparation run concurrently wherever their inputs permit. The old route keeps serving. The target reports the required usable audio and decoded video evidence for its own generation. Slow remote readiness remains observable on the same operation.
3. **Switch.** Once the candidate is ready, the owning shard checks the frozen generations, current authorization and cancellation. rvoip performs one bounded compare-and-publish of the prepared route. Deliver an authenticated revocation immediately even if that cancels the move. A late completion for an old generation cannot reinstall it.
4. **Observe and retire.** Use receiver presentation evidence to retire the old route. Record the physical outcome under the original effect. If the physical result is uncertain, reconcile that attempt before any further physical action. An explicitly unpublished result can retry under the original deadline when its dependency changes.
5. **Bound retries.** An unchanged dependency cannot trigger an unbounded rebuild. Coalesce wakeups by dependency generation, carry the validated plan forward, and place an explicit work budget on each original. Count phase executions as well as completions. An elapsed deadline always yields an identifiable outcome.

## Where persistence belongs

Use **two logical tables for the orchestration ledger** as the starting design. Existing identity, Message, Artifact, grants, audit and tenant data keep their own contracts. The ledger does not store the live Session graph or receive packet updates.

| Table | Contents and access |
| --- | --- |
| Original operation | Keyed by installation epoch, tenant, stable principal and logical operation ID. Holds immutable intent digest, stable record ID, current operation revision, status and retention fields. Index the stable record ID and the bounded recovery/expiry work lists. |
| Journal entries and effect attempts | Append typed entries against the original. Give attempts stable effect and attempt IDs, phase, provider correlation and outcome. Enforce uniqueness for any irreversible dispatch. Index pending effects directly and order subscriber reads by an explicit cursor. Bound payloads and reference larger media/file objects separately. |

Within one durable boundary, write the operation revision and corresponding journal or outbox entries in the same transaction. Group already-queued independent records under one flush when it fits the latency budget. A batching window must be bounded and urgent revocations bypass it. Consumers can project history asynchronously. Benchmark contention on the pending and cursor indices at realistic retention volumes before freezing the physical schema.

**Recovery determines when a write must finish.** A local route change in the explicitly ephemeral profile can publish from Rust and enqueue observations. For an irreversible provider action, reserve the exact original attempt durably before dispatch. A physical outcome arrives later and gets a separate transaction. When durable acknowledgement is promised, acknowledge only after its commit. If storage is slow, preserve the old media path and expose the pending state. Local diagnostics may expire after an hour. The existing operation contract advertises a minimum 30-day post-close receipt window and longer duplicate-protection rules. Keep those records in the applicable profile or review a contract change explicitly. [Operation identity and retention](https://github.com/eisenzopf/connect/blob/4203f30e897dce0af4b32fe0323f0427d69c6d38/contracts/connect-operations.md)

For a carrier deployment, give each Session one active owner and an installation/owner epoch. Routing and external effect execution must reject an old owner's epoch after reassignment. Pilot a single owner per Session; implement failover only with an authoritative lease or ownership service, fencing enforced at the adapter/provider boundary where supported, and verified recovery of unsettled originals. During a partition, refuse new unsafe effects and continue only media permitted by its current fence and lease. Recover or re-establish sessions according to the declared profile. A process-local map alone cannot prevent split brain.

## Latency and capacity proposal

These are **proposed acceptance targets**, with no performance claim until measured. Capture all durations using monotonic clocks on each measuring host. Correlate events by operation and media generation. Report admission, remote preparation, publication, decoded presentation, cleanup and persistence separately.

| Measure | Proposed target inside the qualified load envelope |
| --- | --- |
| Warm local control command, from authenticated ingress to decision/response | p99 ≤10 ms and p99.9 ≤25 ms, including queue time. Track client round trip separately. |
| Ready handoff, from required receiver evidence at Connect to authoritative local route publication | p99 ≤25 ms and p99.9 ≤50 ms. Measure first decoded audio/video at the receiver separately, including gaps, freezes, duplicates and old-route continuity. |
| Local ready media handoff ceiling | Qualify only runs in which every admitted, ready, local cut completes in **under 500 ms**. Treat any miss as a failure. The normal target is tens of milliseconds. Track offered, rejected, expired, uncertain and completed counts, including overload. |
| Slow peer, remote ICE/SIP, cold decoder, process pause or network partition | Publish a bounded response or pending state with an original ID while the runtime is available. A peer that never produces a keyframe can never satisfy a successful video-handoff deadline. Keep the old route until readiness or explicit restriction. |

**100,000 concurrent Sessions is a deployment qualification target.** Demonstrate resident control state at 100,000 on the Mac Studio first. Then qualify sustained active media on sufficient local or separately approved carrier-class hosts. Report both per-node and aggregate measurements. A useful starting workload for owner review is 100,000 resident Sessions, 1,000 ready handoffs/s and 10,000 status reads/s for 30 minutes; then double the offered control rate for a 10-second burst. Vary tenant skew, one hot conference, reconnect storms, revocation fanout and one-node loss. Also test idle, audio-only, simultaneous audio/video and mixed transport populations. Preserve offered load in the report so shedding cannot manufacture a percentile.

**Size control and media independently.** A provisional budget of 8 KiB of live control state per two-endpoint Session is about 0.76 GiB for 100,000 Sessions. Measure process RSS, allocator overhead, indices, queues, generations retained by readers, and reclaim latency in addition to that payload. For 100,000 simultaneous duplex two-endpoint audio Sessions at 20 ms packetization, the service would receive about **10 million packets/s** and send roughly **10 million packets/s** for simple forwarding. At 64 kbit/s per source that is 12.8 Gbit/s of audio payload in each direction before headers. Video, mixing, transcoding and encryption change the budget. Size media workers and network interfaces from measured traffic profiles, with headroom and a node-failure reserve.

A mixed A/V example shows why the Session map and packet-forwarding capacity need separate proofs. At 1.5 Mbit/s of video plus 64 kbit/s of audio per endpoint, 200,000 transmitting endpoints generate approximately **313 Gbit/s of payload in each direction**. At a 1,200-byte effective video payload and a 20 ms audio packet, simple forwarding handles about **41 million packets/s each way**. These are arithmetic assumptions. Qualify transport encryption, loss/repair, relay, mixing, transcoding and node failure separately. Keep a large conference's fanout workers distributed by published source; a single Session owner can serialize control decisions without forwarding its packets.

## Implementation and evidence before rollout

| Step | Deliverable | Proof required |
| --- | --- | --- |
| 1. Baseline | Count actual SQL by phase, queries scanned and rows touched, generation rebuilds, queue/lock wait, holding time, allocations, and time to first decoded media. | Attach exact workloads and source revisions. Distinguish statement execution, lock refusal and effect invocation. |
| 2. Shadow owner | Build the typed Session data and indices from control events. Keep the existing path authoritative during this comparison. | Compare the Rust and existing decisions for every covered transition, including retries, cancellation, revocation and late delivery. Report every divergence. |
| 3. One authoritative pilot | Move one native handoff family behind the signed server and SDK entry. Publish the Rust generation to the existing rvoip adapter. Remove SQL reads from that live path. | Held/failed Store, concurrent status storm, stale-ready receiver, lost outcome, restart, and disjoint stalled handoff. Assert **zero runtime SQL reads or writes** for ordinary live status, media delivery and a prepared ephemeral route cut. Count necessary durable operations separately. |
| 4. Protocol and recovery parity | Migrate adapters and durable effect handling under explicit capabilities. Keep WebRTC negotiation, SIP dialog behavior, RTP clocks and QUIC/WebTransport transport behavior inside their adapters. | Test native, WebRTC, SIP, QUIC and WebTransport normal public entries, including lost receipts, replay, rollback before publication and provider uncertainty. Keep Message/file permissions and operations intact. |
| 5. Scale qualification | Preload 100,000 Sessions, drive the declared control and media profiles, and exercise faults while measuring latency and actual media. | Gate on p99, p99.9, worst case, offered throughput, admission refusals, memory after churn, and decoded continuity. Double a fixture's unrelated Sessions to prove one handoff's work does not grow with deployment size. Pair every new fast path with a counter-test that fails when the old dependency returns. |
| 6. Cutover | Enable one authoritative write path per Session, progressively route traffic, compare independent observations, and remove superseded SQL state ownership. | A bounded rollback drains or fences outstanding owners and attempts first. Prevent old and new implementations from concurrently publishing the same route. |

The release decision is whether to approve **Rust-owned live Session state, the two-table recovery-ledger prototype, and the proposed workload and latency gates** for implementation. This review introduces no protocol change, database migration or matrix authorization.
