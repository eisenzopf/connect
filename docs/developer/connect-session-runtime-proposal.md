# Connect Session runtime and current implementation

[Runtime and journal edit plan](connect-runtime-edit-plan.html) · **December 14, 2026 · Server cutover coded, behavioral verification pending.** The ordinary signed and HTTP Session handlers now enter the Rust owner. [Store schema 155](../../crates/connect-store/migrations/155_runtime_session_owner.sql) retires the mutable Session tables on fresh installations.

[Transaction map and measured boundaries](session-runtime-transactions.html) · [Durable schema](connect-durable-schema.md) · [Boundary exceptions](runtime-boundary-exceptions.md) · [Native handoff pilot](connect-native-session-handoff-pilot.md) · [COS-03 verification](cos-03-progress.md) · [Orchestration plan](connect-orchestration-state-machine-plan.html#COS-03)

## The boundary (D6)

**Owner decision of December 12.** Rust owns live Session state in memory. The Service connects the runtime to a separate durable journal. These boundaries describe the destination of the migration.

| Part | Crate | Owns | Never does |
| --- | --- | --- | --- |
| Runtime | `connect-session-runtime` | Live Sessions, Connections, moves, consultations, membership while loaded, credential bindings, capacity, receipts, deadlines | SQL, I/O, clocks, packets. Dependencies are `arc-swap` and `connect-orchestration`. |
| Durable store | `connect-durable` | Results that must survive a restart: accepted operations and outcomes, journal, external effect attempts, call records | Live state. It depends on neither the runtime nor connect-store. |
| Service | `connect-service` | Hosting the runtime, routing its effects, calling the durable store, feeding completions back as later owner turns | Deciding live state itself |

Each owner turn is one bounded synchronous step. Callers pass monotonic ticks. A turn returns typed effects in decision order. The host dispatches existing media, fences and retirement independently of storage. A new external submission first requires a committed attempt. A slow or held store delays only the durable record and the receipt, never a fence, a drain or established media. The packet path asks an immutable route table and never enters the runtime.

The cutover requires the Service to supply plain inputs after startup recovery and one-time conversation activation ([boundaries 1 and 3](runtime-boundary-exceptions.md)). Cold receipt resolution and explicit history reads also run outside the owner. No live decision reads the database.

## Rust transaction design

An ordinary command enters [Service::canonical_session_held](../../crates/connect-service/src/canonical_sessions.rs). The authenticated request and the conversation directory establish the issuer, the membership epochs and any resolved endpoint binding. The owner reserves the operation and its audience, stages the decision and checks the retained authorization at precommit. The [projection](../../crates/connect-service/src/session_runtime/membership_journal/projection.rs) keeps the original result separate from the live view. Only a matching committed receipt publishes the view, pending invitations and roster.

[Server startup](../../crates/connect-server/src/canonical.rs) activates the [host](../../crates/connect-service/src/session_runtime/membership_journal/host.rs) before accepting commands. The [recovery fold](../../crates/connect-service/src/session_runtime/membership_journal/recovery.rs) merges membership decisions, movement confirmations and lifecycle observations in sequence. A missing withdrawal after a provisioning loss must be durably recorded before the affected Session can open. A change of conversation role at the same epoch preserves the original Session role.

A [confirmed movement](../../crates/connect-service/src/session_runtime/membership_journal/topology.rs) has a separate typed input. Only the physical owner supplies it. A guarded connection transaction appends the fact and audience in that same SQLite transaction. The reservation releases on rollback. A committed receipt publishes the new revision and any affected roles. The ordered writer rebases its sequence after a shared transaction while holding the write lock. Physical adapter state, provisioning, records and some operation receipts still have independent Store transactions.

The [end handler](../../crates/connect-service/src/session_runtime/membership_journal/host.rs) binds the actual Core incarnation, device workers and the proposed terminal receipt to one Session slot. The host releases the admission guards before the join. The original generation and credential witnesses remain in force for precommit. A failed or uncertain release keeps the slot fenced. After verified physical release and a confirmed SQL rollback, the same logical command can obtain a fresh stamp for the journal retry. A changed original, changed digest or uncertain commit cannot reuse that stamp.

The [event page](../../crates/connect-store/src/events/journal.rs) merges addressed Session deliveries with other conversation events using a signed position for each sequence. The [Session reader](../../crates/connect-store/src/events/session_inbox.rs) checks tenant, conversation, recipient, membership epoch, original audience, current visibility and private consultation access before delivery.

### Existing owners and remaining wiring

| Existing type | Fields and responsibility | Integration work |
| --- | --- | --- |
| [Runtime, Shard, SessionKey, SlotRef](../../crates/connect-session-runtime/src/directory.rs) | Tenant and Session ID resolve through one sharded hash index into a generation-checked slab. Each shard owns an ordered deadline set. A stale slot cannot target a reused Session. | A reserved `Session` now holds the optional boxed membership owner in that same slot. Adopt it on ordinary ingress and keep one directory. |
| [Conversation](../../crates/connect-session-runtime/src/membership/conversation.rs) | Owner, revision, member and identity maps, pending invitations, reverse Session grants by participant, unresolved writes, closed epochs and limits. | Activate exactly once, maintain a complete alias index, replace SQL membership discovery. A grant release decrements only its original epoch and reference. |
| [SessionMembership](../../crates/connect-session-runtime/src/membership/lifecycle.rs) | Phase, creator, presence by participant, identity and connection indexes, epoch floor, pending source, roster revision, grace timer, join and ending state. | The staged writer can carry a captured pending invitation. Bind every queued wire reply to that exact source, even for same-epoch reissues. |
| [Session](../../crates/connect-session-runtime/src/session.rs) | Attachment map, appearances, edge versions, reverse routes, send and receive permits, private floors, moves, busy connections, receipt window, terminal hold, fences, leases and published route view. | Make this the sole live source. Remove Store projections only when all ingress and adapters use its generations and fences. |
| [ConnectionBook](../../crates/connect-session-runtime/src/connection/mod.rs), [RouteView](../../crates/connect-session-runtime/src/routes.rs) | Negotiation and physical generation stay with the owner. Packets read a published view and exact expiring permissions. | One publication boundary for native, WebRTC and installed SIP. Keep codec, hardware and wire state at the adapters. |
| [BindingIndex](../../crates/connect-session-runtime/src/binding.rs), [CapacityLedger](../../crates/connect-session-runtime/src/capacity.rs) | Reverse lookup from affected credential subjects to holders. Admission reserves finite units for pending and terminal work. | Couple command, effect, delivery bytes, recipients, worker slot and terminal release. Revoke without scanning unrelated Sessions. |
| [ReceiptIndex](../../crates/connect-session-runtime/src/receipts.rs), [recovery](../../crates/connect-session-runtime/src/recovery.rs) | Digest, revision, state and terminal eviction order. Rebuild obligations from durable evidence. | Carry full issuer and verb namespace, signed visibility, typed result and cold lookup correlation across all commands. |
| [Host and Dispatch](../../crates/connect-session-runtime/src/host.rs), [service lanes](../../crates/connect-service/src/session_runtime.rs) | Dispatch media, owner, Store, notice and timer effects after releasing the owner lock. | The membership writer uses bounded queue admission. Reserve capacity for ordinary integration, urgent revocation, completion and shutdown across the remaining lanes. |

### How the membership writer works today

[Startup](../../crates/connect-service/src/session_runtime/replace_wiring.rs) reads the journal in pages of 128. The [address catalog](../../crates/connect-service/src/session_runtime/membership_journal/catalog.rs) records tenant, conversation and Session keys. It rejects a gap, duplicate opening or orphan subject. Startup and subsequent allocation check the public name and the tenant-scoped numeric key in both directions. Only an unused reservation or retired roster may leave its slot. A later invocation reactivates a retired roster from its original facts. An empty media slot cannot replace it. It cannot grant live rights. The first admitted writer command for a cold Session validates its address, waits for activation until the caller’s real deadline and checks current grants before installation.

1. **Resolve.** [Directory and Admission](../../crates/connect-service/src/session_runtime/membership_journal.rs) bind a positive numeric principal, identity, participant, epoch and role to each active entry. Ambiguous aliases fail. The writer normalizes the command and hashes it with the issuer and installation-scoped resource keys. A duplicate on the same loaded roster returns its original revision under a fresh visibility check.
2. **Stage.** [Runtime::reserve_membership and stage_membership](../../crates/connect-session-runtime/src/directory/membership.rs) use the same shard and generation as the routes. The [owner](../../crates/connect-session-runtime/src/membership/lifecycle/staging.rs) permits one outstanding proposal. It [copies the bounded roster](../../crates/connect-session-runtime/src/membership/lifecycle/staging/proposal.rs) into a detached preview with an isolated route view. No live attachment, packet permit or active move is duplicated. The returned stamp binds an allocation-unique ticket, slot, issuer, original, deadline and audience. A concurrent conflicting digest is refused. Other overlaps return unavailable.
3. **Append.** Outside the turn the [receipt handler](../../crates/connect-service/src/session_runtime/membership_journal/receipt.rs) submits a single immediate fact and its recipients to [Tx::append_session_facts](../../crates/connect-durable/src/session_journal.rs). Queue refusal or a failed body build discards the staging attempt. After the INSERTs and before commit, the worker makes one current-admission comparison and asks the owner to check the stamp, deadline, revocation and base revision. A rejection rolls back the writes.
4. **Complete.** The worker owns completion even if the requester disappears. On confirmed commit, `finish_membership` matches the ticket, verifies the base and recalculates effects against the current routes. Only then can the host publish the decision. A submitted stamp survives its deadline. A relevant revocation fences live rights immediately. A committed change whose base can no longer be installed requires recovery.
5. **Resolve uncertainty.** The Service can match a lost result against the original sequence and complete fact on a healthy worker. A divergent or unreadable result leaves the owner blocked. On reopen, [Writer::recover](../../crates/connect-service/src/session_runtime/membership_journal/recovery.rs) reads the Session subject in bounded pages, reconstructs the historical aliases from committed issuers and targets, regenerates the exact facts, confirms the final active appearances against current provisioning, compares every field and checks the generation before [installing the complete roster](../../crates/connect-session-runtime/src/directory/membership.rs). A changed historical appearance requires reconciliation. A failure cannot publish a partial roster. Installation-wide recovery, fresh authority and public replay after a fenced writer still require integration. Rebuilding a roster must never recreate physical media or grants from a previous process.

6. **Revoke and recover.** [Conversation grants](../../crates/connect-service/src/session_runtime/membership_journal/grants.rs) record reverse dependencies and unwind tentative acquisitions on refusal. The [withdrawal handler](../../crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs) blocks admissions while it removes an identity across every dependent Session. It dispatches physical effects only after all affected slots have closed and appends each changed revision with a child ID derived from the original binding operation. A failed or cancelled propagation keeps the directory fenced. The ordered writer cannot append a later revision over the gap. Cold recovery registers only those grants that still exist in the final roster. A priority fence prevents an earlier committed grant from restoring media while the withdrawal waits for the owner’s receipt. The immediate fence also starts the YAML reconnect grace deadline when the last public flow disappears. The owner refuses to advance a stale roster during reload. Ordered withdrawals keep roster reads blocked until the worker confirms every affected batch and the owner consumes its one-use ticket for the specific slot, route owner, revision, participant and epoch. Recovery registers dependencies and publishes the new slot under one conversation lock. [Race tests](../../crates/connect-service/src/session_runtime/membership_journal/races.rs) cover two withdrawals behind a submitted commit, an epoch change following voluntary departure, refusal after a failed append, address aliasing and first use after restart.

### Planned coordination across other transaction families

The following Rust sketch describes extending the current single proposal to independent resource conflicts and compact deltas. These future types do not describe the current roster copy. Keep the existing Session slot and generation, with no SQL connection, network handle or asynchronous task in a Session.

```rust,ignore
struct OperationKey {
    tenant: TenantId,
    owner: IdentityId,
    mutation: OriginalId,
}

struct Stamp {
    slot: SlotRef,
    ticket: u64,
    original: OperationKey,
    digest: [u8; 32],
    conversation_revision: u64,
    roster_revision: u64,
    bindings: Box<[BindingEpoch]>,
    expires_at_tick: u64,
}

struct PendingTurn {
    stamp: Stamp,
    delta: OwnerDelta,
    conflicts: Box<[ConflictKey]>,
    reservation: ReservedUnits,
    phase: CommitPhase,
}

enum CommitPhase {
    Queued,
    Committing,
    OutcomeUnknown,
}

enum OwnerDelta {
    Appearance(AppearanceDelta),
    Attachment(AttachmentDelta),
    Selection(SelectionDelta),
    Move(MoveDelta),
    Terminal(TerminalDelta),
}

enum Completion {
    Committed { stamp: Stamp, first_seq: u64, last_seq: u64 },
    Rejected { stamp: Stamp, reason: Refusal },
    Indeterminate { stamp: Stamp },
}
```

* `ConflictKey` names a roster revision, physical connection generation, selector revision, route edge version or terminal fence. The affected set is bounded by the admitted participants, tracks and connections. A roster update serializes with other roster updates. Independent route cuts can proceed unless they share a key. No second copy of the entire Session is required.
* `BindingEpoch` names the checked identity, credential, device, signing key, endpoint, participant, membership and authority generation as applicable. `ReservedUnits` owns queue, byte, recipient, effect, recovery and terminal capacity. The reservation is neither clonable nor transferable to a different original. Drop before dispatch releases it. Uncertain dispatch retains the obligation.
* `AppearanceDelta` carries the issuer, operation, exact old and new epochs, pending invitation and changed permissions. `AttachmentDelta` carries the parent and physical generation. `SelectionDelta` carries the logical track and route versions. `MoveDelta` carries the original, cut witness and candidate generation. `TerminalDelta` holds the frozen evidence and release obligations. Each delta contains only the touched entries and the revision it expects.
* A conversation has its own serial owner indexed by tenant and conversation. Its active aliases map to a unique participant and epoch. Unresolved or ambiguous references are refused. Register dependencies before issuing grants. A Session holds grants, never a live borrow of the conversation. Neither owner waits for the other while holding a lock.
* The host holds an installation-wide, bounded map of in-flight `OperationKey` values to their owning slots. This catches duplicate IDs sent to a different Session before the durable uniqueness check. Concurrent identical callers join a single completion. A different digest conflicts. After terminal eviction the writer's unique key and authorized cold lookup preserve replay protection.

### Invitation rules in the staged path

The [typed invitation adapter](../../crates/connect-orchestration/src/typed/invitation.rs) runs the generated [YAML v3](../../orchestration/connect.yaml) transitions. [SessionMembership](../../crates/connect-session-runtime/src/membership/lifecycle/invitations.rs) supplies the authority, capacity, revision and prior appearance facts. A first targeted issue uses `ORCH-INVITE/first`. Additional invitations require `ORCH-INVITE/additional` from an active engagement. A second issue during the initial pending phase or grace is refused. Opening a solo roster has no invitation or delivery.

An applied original is required for `ORCH-INVITE/deliver`. Before publication, the proposal checks the original, revision, issuer and each target against the previous roster. A delayed answer for an earlier issue cannot accept its replacement. [Guard counterexamples](../../crates/connect-session-runtime/src/membership/lifecycle/tests/invitations.rs), [manager replay](../../crates/connect-session-runtime/src/membership/lifecycle/tests/replay.rs) and [staging tests](../../crates/connect-session-runtime/src/membership/lifecycle/staging/tests.rs) cover the valid active case, pending refusal, stale appearance, failed receipt and revocation. Chart authorization to deliver still requires the host to resolve an eligible live device at dispatch.

### Verification needed after the server switch

The [library scenario](../../crates/connect-session-runtime/tests/membership_owner.rs) exercises one Session with three guests, departure and reissue. The [isolated host suite](../../crates/connect-service/src/session_runtime/membership_journal/tests.rs) passed seventeen checks on the combined writer, including withdrawal before commit, disappearance of a waiter, expiry, recovery of a commit result, exact replay after restoring revision 3 and rejection of ambiguous aliases or an incomplete audience. Two isolated reinvitations took 520 and 517 µs, each with two data statements, two transaction controls and 198 progress callbacks. The timer starts at the writer and excludes transport admission and the later file read. [Detailed scopes](session-runtime-transactions.html#measure) distinguish the SQL-only prototype, ordered worker and historical Store trace.

The results above predate the handler switch. Exercise both signed and HTTP entry points against fresh schema 156. Capture the entire request, including SQL reads and writes, controls, triggers, VM steps and elapsed time. Counterexamples must cover a queued revocation, interrupted commit, same-ID conflict across Sessions, stale physical peers, exact replay after restart and independent release after end. Only the existing verification ledger can qualify those paths.

### Reproduce the local checks

Use one Cargo target on D2 and run the commands in order. The first test command runs the writer tests inside the service crate. The second runs the actual owner startup test. The isolated timing samples above came from compiling the same writer source with its direct dependencies in a separate test harness. Each test creates its own temporary state.

```sh
export CARGO_TARGET_DIR="/Volumes/D2-2019/Developer/Connect/.local/codex-cutover/targets/joined"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0
export RUST_MIN_STACK=67108864
bash scripts/prepare-dependencies.sh
cargo test --locked --offline -p connect-service --features test-support --lib \
  session_runtime::membership_journal::tests -- --test-threads=1 --show-output
cargo test --locked --offline -p connect-service --features test-support --lib \
  the_service_opens_once_recovers_and_starts_the_routed_owner -- --test-threads=1
cargo test --locked --offline -p connect-durable --features test-support \
  --test session_journal --test session_journal_design -- --test-threads=1 --show-output
python3 scripts/check-session-runtime-transactions.py
python3 scripts/check-orchestration-verification.py
```

The Python checks verify [source bindings](session-runtime-transactions.html#legacy), evidence mappings and the retired table list. The signed SDK, HTTP, restart, device and media checks still require fresh execution.

## Historical integration notes from December 13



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
