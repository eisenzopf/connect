# Connect session runtime: current design

**Status: current design, December 13, 2026.** This page replaces the December 2 proposal of the same name. It describes the in-memory session runtime as merged in `crates/connect-session-runtime`, its boundary with durable storage, and the work still in progress. The strategy decision and the measurements behind it are kept in [Selected handoff strategy](#selected-handoff-strategy).

[Durable schema](connect-durable-schema.md) · [Boundary exceptions](runtime-boundary-exceptions.md) · [Native handoff pilot](connect-native-session-handoff-pilot.md) · [COS-03 verification](cos-03-progress.md) · [Orchestration plan](connect-orchestration-state-machine-plan.html#COS-03)

## The boundary (D6)

**Rule (owner, December 12, 2026): the runtime keeps live state in memory only; durable storage is a separate subsystem; the service wires them.**

| Part | Crate | Owns | Never does |
| --- | --- | --- | --- |
| Runtime | `connect-session-runtime` | Live Sessions, Connections, moves, consultations, membership while loaded, credential bindings, capacity, receipts, deadlines | SQL, I/O, clocks, packets. Its only dependency is `arc-swap`. |
| Durable store | `connect-durable` | Results that must survive a restart: accepted operations and outcomes, journal, external effect attempts, call records | Live state. It depends on neither the runtime nor connect-store. |
| Service | `connect-service` | Hosting the runtime, routing its effects, calling the durable store, feeding completions back as later owner turns | Deciding live state itself |

Each owner turn is one bounded synchronous step. Callers pass monotonic ticks. A turn returns typed effects in decision order. The host routes them on separate lanes with one rule: **media work goes first and never waits for a durable write.** A slow or held store delays only the durable record and the receipt, never a fence, a drain or established media. The packet path asks an immutable route table and never enters the runtime.

The runtime reads durable state in exactly two places, both listed as [boundary exceptions](runtime-boundary-exceptions.md): start-up recovery (entry 1) and the one-time conversation activation load (entry 3). No live decision reads the database. Exceptions are never taken silently.

## What is merged and what is in progress

| Item | State on `main` |
| --- | --- |
| Runtime crate with every module below | Merged, with unit, property and integration tests |
| Service host (`connect-service/src/session_runtime.rs`) | Merged. It hosts Sessions in shadow beside the Store path: the owner follows Store-reserved native replacements, takes the guarded cut decision first, and grants permits through the `store-projection` feature ([exception 7](runtime-boundary-exceptions.md#entries)). |
| `connect-durable` | Merged with schema 1, sharing the Store's file. The service does not call it yet. |
| `connect-durable` schema v3 | Designed and measured on a working branch; not merged. See [the schema](connect-durable-schema.md). |
| `connection.offer` switch | In progress. Behaviour tests through public clients and the restart outcome assertion are merged; the runtime-owned path is not the default. |
| `connection.replace` switch | In progress on its branch. |
| SIP (initial telephone) switch | In progress on its branch ([exceptions 10 and 11](runtime-boundary-exceptions.md#entries)). |
| Assistants switch | In progress on its branch ([exception 8](runtime-boundary-exceptions.md#entries)). |
| Sessions and membership switch | Not started. The membership owner is merged; joins still go through the Store. |
| Journal move into connect-durable | Not started. It moves as its own step after v3 lands ([exception 6](runtime-boundary-exceptions.md#entries)). |

Connection, handoff, membership, binding, capacity and recovery are merged in the runtime crate but are wired into the service only on the switch branches.

## Runtime modules

### Directory, slab and Session

**State.** A sharded directory maps (tenant, Session ID) to a generational slab slot. A stale handle can never reach a slot's new occupant. Each shard has a deadline queue in place of per-Session timers or tasks. A `Session` holds its attachments, directed subscription edges, participant permits and membership epochs, in-flight moves, and a receipt index.

**Rules.**
- One turn holds one shard lock for one bounded step and never waits on I/O.
- Work is proportional to the named attachments and their edges, never to deployment size.
- The owner publishes a new immutable `RouteTable` at the end of any turn that changed routes or sending, so a fence takes effect in the turn that decides it. A cut in flight also publishes the table that holds after the cut, and the adapter switches to it in the same step as its physical publication.
- The receipt index answers ordinary status from memory. Eviction removes only terminal receipts. Duplicate protection beyond hot retention belongs to the durable ledger.

### The Session gate

Every participant's media permission is a **permit** on the Session: membership epoch, may-send and may-receive. Only the membership owner publishes permits (`Session::permit`); tests use a feature-gated helper, and the Store projection is a listed exception.

- Each direction is governed separately. Losing send fences the participant's sending and outgoing routes now and keeps what it hears; losing receive keeps what it says. Losing the permit withdraws every route and send gate, as a revocation does.
- Regaining send (an Observer promoted) re-enables sending on active attachments in the same turn.
- A runtime SIP leg uses the same gate, decided by direction, with no Store read per packet.
- Once membership has published for a participant, the Store projection can never re-grant it, and never at or below the highest epoch it has granted.

### Moves: `connection.replace` and `session.handoff`

Both verbs reserve one original and run one executor. `ReplaceAttachment` moves one participant to a new device; `TransferResponsibility` gives another participant the speaking role and keeps only an explicitly requested receive-only observer leg for the old sender.

Phases: Reserving → Preparing → CutInFlight → (Uncertain) → Draining → Alone, with terminal Cancelled, Expired, Revoked and Refused.

- Negotiation starts only after the store commits the accepted original. Nothing is prepared while Reserving.
- Readiness is per track, direction and generation. The last required observation makes the move runnable; duplicates add no work; stale evidence is refused at the cut.
- One guarded cut rechecks the original, readiness and affected generations. Published moves to Draining (or straight to Alone when no drain was negotiated). Uncertain reconciles under the same original. Explicitly unpublished returns to Preparing, so another attempt is safe after a dependency changes.
- A cut that publishes after its successor's permission was withdrawn installs nothing for the successor and settles **Revoked**. The cut cannot be undone.
- Cancel and the preparation deadline act only before the cut. A cancel or deadline while Reserving settles at once and waits for the ordered writer's own report on the reservation; it never reads durable state.
- A replaced receiver retires on takeover, drain deadline, revocation or end. Each reason is recorded separately, so a deadline retirement is never counted as a successful presentation.

### Connection book: `connection.offer`

**State.** Prepare spec, Core ID index, bound adapter attempt, answer, readiness, lifetime and retire cause. This replaces `connection_offers`, `native_offer_operations`, `native_connection_lifetimes` and the live columns of `connections`.

**Rules.**
- At most three durable results per Connection lifetime: Accepted and Finished for the offer original, and Retired once a ready Connection ends. Prepare, answer and stale reports write nothing.
- A cancel, deadline or retirement that arrives before the store answers Accepted is held. A refused acceptance leaves no record at all.
- Outcomes: Completed → completed; Refused, Failed, Expired → failed; Cancelled, Ended → cancelled; Unknown → unknown.

### Handoff family: `session.consult`, `session.handoff`, `session.consult.return`

- **Consult** prepares the consultant's device muted. Applying the private audience is one owner step: outside receivers lose the primary, the primary and candidate hear only each other, and the retained remote gets hold treatment. Removed routes are kept in memory as the held programme. Nothing transient is written.
- **Handoff** is the move executor's `TransferResponsibility`. When the cut publishes, the held programme is restored through the transfer and the hold ends.
- **Return** restores the held programme exactly, limited to the pairs authorized at admission. The candidate, private for life, is closed, and the return completes when its retirement is observed.
- A route installed after a wait needs both ends still under the epochs recorded at admission, so a withdrawal before, during or after the cut drops the route.
- Revocation: before the audience applies, the consultation settles Revoked. After it applied, losing the agent or consultant ends the private context like an automatic return; losing the remote keeps the floor. A linked handoff whose successor was revoked during its cut settles Revoked.

### Binding and revocation

One shared `Binding` per live entry: identity, tenant, credential, key, device, source lease expiry, resources (at most 256) and preparation ID. A `BindingIndex` maps credential, key, device and identity to the entries bound under them.

- A revocation is an event. The index fences exactly the affected entries, in work proportional to them. Nothing is re-checked per packet and nothing is polled.
- Lease expiry is a scheduled deadline that fences.
- Connection, handoff and consultation entries bind through one index. An identity revocation also becomes a removal at every conversation the identity belongs to.

### Membership and Session lifecycle

- `Conversation` owns members, membership epochs, roles (`manager`, `observer`, ...) and pending invitations, and the Sessions that depend on each open epoch. Leaving or removal closes an epoch; readmission opens a new one.
- `SessionMembership` owns one Session's lifecycle (invited, accepted, ended) and presence (invited, present, left, removed), each pinned to its epoch.
- Owners exchange typed messages: a **Grant** registers the Session as a dependent in the same conversation turn; a **Revocation** removes the participant from every dependent Session and fences its routes; a Session that sees a revocation first refuses the stale grant, so a concurrent join cannot escape a removal.
- Each accepted command returns at most one durable intent, carrying the expected base revision. A refused intent fences the owner, which reloads and reconciles.
- **Priority lane.** Each owner has a bounded ordinary queue and a separate urgent queue with reserved capacity. Urgent items (revocations, admin removals) always run first, and their fences dispatch media-first without waiting for the writer.
- **Activation load.** One read when the first live Session for a conversation is admitted, under a register-then-read lock, with a deadline and stated size limits. The owner unloads only when no Session holds it and the writer has confirmed every intent.

### Capacity

The `capacity` ledger replaces the `terminal_reserve` column and every SQL sum and count in connect-store's `budget.rs`. Each entry holds a typed reservation (Native, Stream, Task, Operation, DataWrite, DtmfDelivery) in journal and receipt units counted exactly as `budget.rs` does. The ledger keeps running totals for the whole ledger and per tenant, so a check and a transition are O(1).

- Only new work is checked, at the scope that is over the limit. Held work never asks for room: a finish, cancel decision, reconciliation or release spends the reservation it already has, so held work can always finish even when totals are over.
- One table maps every command to one kind, tested exhaustively.

### Restart recovery and rehold

Live Session state is never restored from storage. At start-up the service passes the runtime's pure `recover` function the operations and external effect attempts an earlier owner epoch left unfinished, plus the wall time.

| Left by the dead process | Closes as | Stored as |
| --- | --- | --- |
| Accepted, no effect left the process | Interrupted; the client may retry the same original | `failed` / `interrupted` |
| Accepted, deadline passed | Expired (terminal) | `failed` / `expired` |
| Committing, or an attempt that was submitting | Unknown; reconcile later under the same attempt ID | `unknown` |

- Nothing is ever dispatched or resubmitted. Close-outs are conditional writes on the stored revision.
- Committing is written only just before an external attempt is sent, so an in-memory commit lost in a crash closes as Interrupted.
- **Rehold.** Before admitting new work, the service holds again the capacity of every operation that ends Unknown or Interrupted, using `CapacityLedger::rehold`, which never refuses for budget. Otherwise a full quota could block its owed finish for ever. Cancel has no durable record, so entries are held as not cancelled, over-reserving by at most one slot.

## What is written durably, and when

Only results are written. Transient phases (preparing, answered, cut in flight, draining) never reach disk.

| Moment | Durable write |
| --- | --- |
| Admission | Accept the original (1 statement); negotiation waits for this commit |
| Just before an external attempt leaves the process | Operation to committing and the effect attempt as submitting (2) |
| External attempt outcome | Settle the attempt (1) |
| Outcome | Finish the original (1–2), with its journal fact |
| Ready Connection ends | Retired |
| SIP call answered / ended | One call-record INSERT each |
| Membership change | Conditional revision update, then the record (2) |
| Key block exhausted | One block reservation per 2^20 keys |
| Start-up | Recovery close-outs |

A native replace is 4 statements in total. Statement and VM-step budgets per write are in [the schema](connect-durable-schema.md#measurements). During the transition the journal fact goes through connect-store's single journal writer.

## Runtime transitions and connect.yaml

**The runtime's transitions are currently hand-written, have drifted from `orchestration/connect.yaml`, and are being moved to generation from it** in a separate workstream. `connect-orchestration` compiles connect.yaml (model version 2) into the reducer that connect-service and connect-store use; `connect-session-runtime` does not use it.

Drift found while writing this page, for that workstream to resolve:

- **Restart recovery.** The chart has no rows for the Interrupted, Expired and Unknown close-outs.
- **Cancel.** The chart's `ORCH-OPERATION/cancel` assigns `cancelled` directly. The runtime path acknowledges "cancel requested" and reports cancelled only after the committed finish. The chart has no move-level cancel on `Connection.selection` and no consultation cancel.
- **Unpublished cut.** The runtime returns to Preparing for a later attempt. The chart's only no-cut row (`ORCH-REPLACE/definite-no-cut`) discards the candidate and releases the reservation.
- **Revoked successor.** The runtime settles Revoked when a cut publishes after the successor's withdrawal. The chart goes `withdraw-during-cut` → uncertain → `after-cut` → draining and sends a publication notice.
- **Reservation inspection.** The chart's `cancel-reserving-*` rows emit `executor.inspectOriginalReservation`. The runtime removed that read and waits for the writer's report.
- **Consultation.** The runtime applies the private audience as one owner step after a reservation. The chart models a Core publication (`publishing`, `uncertain`) and has no deadline or revocation rows for an unapplied consultation, nor for ending an applied context after a private party's revocation.
- **No-drain cut.** The runtime goes straight to Alone. The chart always passes through draining.

## Method: build beside, switch, delete

Each command moves in three steps:

1. **Build beside.** Implement the runtime path and its durable sink next to the Store path, with no behaviour change. The service host can follow the Store path in shadow and log disagreements.
2. **Switch.** Make the runtime path authoritative for that command only when its strict acceptance tests pass with no ignored tests ([criteria](runtime-boundary-exceptions.md#switch-acceptance-criteria)). Switched commands write no connect-store rows. Their live state in snapshots comes from runtime memory, and operation get, update and cancel come from connect-durable through one operation-read dispatch, with one `Durable::open` in the service.
3. **Delete.** Remove the old path's code, its triggers and its boundary-exception entry in the same change.

## Selected handoff strategy

**Selected December 2, 2026, and still governing.** Connect runs live Session decisions in a Rust owner and keeps durable results in SQLite. Core publishes the media route. After a committed change, a control worker sends each authorized subscriber only the update its view needs.

| Decision | Measured reason |
| --- | --- |
| Keep live Session decisions in Rust | In a matched signed handoff, reservation used 12 top-level SQL statements with the Rust owner against 1,109 with the SQLite owner. SDK submission to physical switch took 62.721 ms against 279.122 ms. |
| Send selective updates | With seven subscribers, three signed hints reached the affected people instead of seven; signed bytes fell from 3,129 to 1,341. |
| Gate rollout on decoded continuity | The continuing Observer's decoded gap was longer in the Rust run (60.470 ms against 22.926 ms) and with selective delivery (37.026 ms against 17.020 ms). The source of the gap is open. |

The Store path measured on the same fixtures averaged 5,255.5 top-level SQL reads, 36.5 writes and 18 commits per handoff, and one live failure logged 531 refusals to acquire a database connection. [Pilot results](connect-native-session-handoff-pilot.md#rust-owned-session-comparison) · [Selective delivery](connect-native-session-handoff-pilot.md#selective-delivery-results) · [Statement census](cos-03-progress.md#measured-store-statement-counts)

**Rollout.** Opt-in for new eligible Sessions through verification, with zero unauthorized or duplicate publication and an agreed decoded-gap non-regression margin. The plan tasks COS-04 to COS-10 own the exits, and the [Gate 6 implementation plan](../connect-gate-6-implementation.html#G6-058) owns matrix acceptance. The full G6-058 matrix still needs separate permission.

## Statechart review and worked operations

The chart remains the reviewable source of transition rules. The runtime adopts the proposal's simplifications: one move plan with typed variants for the two verbs, a direct wake from the last readiness observation into one guarded cut, an affected-route list derived once per move, and four device-change phases with reservation, cancellation, uncertainty and notice as typed substates. The drift listed [above](#runtime-transitions-and-connectyaml) is what generation from the chart must close.

- **Laptop to phone** (`connection.replace`). Reserve, prepare the phone while the laptop plays, publish once when its required tracks are ready, then retire the laptop on takeover, deadline or revocation. Work is a fixed number of keyed lookups, one update per relevant track and the changed edges. A standalone probe showed the same per-move counts at 1, 1,000 and 100,000 resident Sessions. [Probe](orchestration-readiness/session-layout-probe.rs)
- **Alice to Bob** (`session.handoff`). The same executor, adding role and scope checks. Alice's sending is fenced at the cut; she keeps only a permitted receive leg if she observes.
- **End a Session.** Advance the fence, which invalidates the Session's routes at once, then release adapters concurrently. "Access stopped" and "teardown confirmed" stay distinct.

## Latency and capacity proposal

These are acceptance targets, not claims.

| Measure | Target |
| --- | --- |
| Warm local control command, ingress to decision | p99 ≤ 10 ms, p99.9 ≤ 25 ms |
| Ready handoff, receiver evidence to local route publication | p99 ≤ 25 ms, p99.9 ≤ 50 ms |
| Local ready media cut | every admitted cut under 500 ms; any miss fails |
| Durable acknowledgement under group commit | one batch: at most 256 jobs or 1 MiB (measured p99 11.1 ms) |

**100,000 concurrent Sessions is a qualification target.** Show resident control state at that size on the Mac Studio first, then qualify sustained media on suitable hosts. A provisional budget of 8 KiB of live control state per two-endpoint Session is about 0.76 GiB. Simple forwarding of 100,000 duplex audio Sessions at 20 ms is about 10 million packets per second each way, so control and media capacity are sized and proved separately.
