# Session storage design and transaction contract

[Runtime and journal edit plan](connect-runtime-edit-plan.html) · **Approved production boundary.** The [operations contract](../../contracts/connect-operations.md#L229) and [VoIP 3 decision VC-D05](connect-voip3-uctp-design.html#VC-D05) govern all 27 groups. The schema descriptions and measurements below record implementation checkpoints. Any other SQLite writer, mutable projection or parallel ledger is cutover work. It has no additional budget.

**December 14, 2026 · Cutover in progress.** [Transaction map and measurements](session-runtime-transactions.html#measure) · [Migration 13](../../crates/connect-durable/migrations/013_session_journal.sql) · [Writer tests](../../crates/connect-durable/tests/session_journal.rs) · [Requirements and evidence](connect-orchestration-state-machine-plan.json)

[Durable schema migration 13](../../crates/connect-durable/src/schema.rs) adds two append-only tables to the installation. The [ordered writer](../../crates/connect-durable/src/worker_commit.rs) can append Session facts and their recipients, validate links to earlier phases and read bounded pages after reopening. The earlier durable tables still serve other command families.

[Server startup](../../crates/connect-server/src/canonical.rs) restores the [membership writer](../../crates/connect-service/src/session_runtime/membership_journal.rs) before accepting requests. [Signed and HTTP commands](../../crates/connect-service/src/canonical_sessions.rs) use the same Rust owner. The measurements below predate that handler switch.

[Store schema 156](../../crates/connect-store/migrations/156_immutable_journal_decisions.sql) blocks changes to ordinary journal facts, including decision links. The [decision writer](../../crates/connect-store/src/transitions/rows.rs#L500) attaches the reserved decision ID as part of the original insert. The [two regression cases](../../crates/connect-store/tests/decision_journal.rs) cover changed and unchanged targets. This is a transitional integrity fix. [TX-018](connect-runtime-edit-plan.html#TX-018) still has to retire the mutable operation and decision tables.

[Store schema 155](../../crates/connect-store/migrations/155_runtime_session_owner.sql) removes `sessions`, `session_participants`, `session_control`, `session_presence_capabilities`, `main_sessions`, `session_bindings` and `session_reconnect_boundaries` during initialization. It also removes the five invitation tables, the obsolete reconnect policy table, both codec queue tables and the three old Session lifecycle fact tables. The [event page reader](../../crates/connect-store/src/events/session_inbox.rs) reads exact journal deliveries and applies current access without copying entries to the other conversation journal. A sealed cursor carries independent sequence numbers for these streams. A snapshot or history read pauses during an unsettled publication so it cannot skip a change with a durable sequence and a pending Rust receipt. Projection 1 captures the roster audience. Projection 2 records only active history shares for Session control. Each shared reader must still have the same membership epoch and current grant. That grant carries no mutation rights or private operation metadata. Schema 154 records the original conversation creator. This pre-alpha boundary requires a fresh installation. Opening an existing file with a different schema is refused. No automatic conversion runs.

| Transaction | Rust input and result | SQLite work for Session state |
|---|---|---|
| Open, invite, reply, cancel, leave, change role, end | [Staged membership](../../crates/connect-session-runtime/src/membership/lifecycle/staging/proposal.rs), exact issuer and target epochs, original result | One fact INSERT and at most one delivery INSERT |
| Upgrade or renegotiate | Prepared policy at the expected revision. A physical codec application needs separate adapter confirmation | Policy fact and audience in the same batch |
| Withdraw permission | Fence dependencies immediately. [Record each affected Session](../../crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs) | Bounded batches of facts and remaining audience |
| Replace, consult, return or hand off | [Confirmed movement](../../crates/connect-store/src/runtime_membership/topology.rs) under physical custody | Same two journal INSERTs within the guarded connection transaction. Other connection and operation writes are counted separately |
| Observe flow, departure, reconnect or deadline | [Lifecycle fold](../../crates/connect-service/src/session_runtime/membership_journal/delivery/lifecycle/receipt.rs) | A new observation batch uses the same two-write ceiling |
| Current Session, operation or invitation | Confirmed Rust view and current caller authority | Zero mutable Session-table queries. Provisioning and history work is separate |
| Reopen | Ordered address catalog and per-Session recovery | Read journal pages. Only missing authoritative withdrawals or newly observed recovery outcomes cause a new append |

One append means one atomic fact batch with its complete recipient set. Commands may emit multiple batches. The two-write budget excludes transaction control and covers trigger writes. No full command budget has been demonstrated for this build.

## Journal-only target for all transaction families

The table above describes the current Session cutover. The [top-down plan](connect-journal-validation-plan.md) and [checkpoint map](connect-contract-master.html#checkpoints) define the target for all 27 families. The only SQLite write destinations are the two journal tables below. Build operation, attempt, outcome, revision, grant, quota, receipt and cursor indexes in Rust by folding evidence in sequence. Issue no mutable SQL or trigger writes. A projection for a new subject needs a reviewed decoder and recovery proof before enabling its writer.

Count a checkpoint as one atomic append. A direct result with no durable recipient projection costs one INSERT. Any number of distinct delivery rows in the same bounded batch adds one INSERT. Count command totals separately. A dispatch-ready signed offer with an owner event on each of two appends uses four INSERTs. A queued offer with an intervening private issue uses five. A private provider attempt with an addressed result uses three. A previously reserved replacement cut and its result exclude the earlier reservation. The unbatched signed native example illustrates the cost of recording each milestone separately. It is not a required minimum.

A phase name alone never mandates a commit. Preserve the distinction between an unissued job, an attempt that may have run and a confirmed outcome. Require an earlier commit when the next action consumes a recorded witness. An indeterminate result stays held until actual new evidence arrives. Keep independent proof facts, even when they share a batch.

## What a transaction buys

| Boundary | Inputs and output | SQL in the target |
| --- | --- | --- |
| Admit and decide | Resolve current caller, scope, typed arguments and revision in memory. Run the generated YAML v3 rule on the owner. Produce a provisional change and a bounded durable request. | Zero |
| Complete a local command | One fact includes the original, outcome, revision and recorded change. An addressed fact includes the exact recipients. | One INSERT for all facts, zero or one INSERT for all delivery rows |
| Start externally observable work | Persist original acceptance and the exact issued attempt before dispatch. Combine in the first batch if both are ready. | One or two INSERTs in this commit |
| Finish that work | Commit evidence, result, any call boundaries and delivery rows together. A separate acceptance or observation is its own durable boundary. | One or two INSERTs per commit |
| Return live status, replay or dispatch an already committed notification | Require current authority on the exact original. Read the owner's receipt index or frozen delivery projection. | Zero |
| Read after eviction, startup, activation or explicit history request | Read an indexed range outside the owner. Revalidate access before returning any content. | Bounded SELECTs, zero writes |
| Revoke or end | Fence access immediately. Settle independently released resources using the original operation. Persist terminal evidence even when the original caller can no longer read it. | One or two INSERTs per durable boundary |

The ceiling applies to one logical journal append, including any trigger work. There are no triggers on this schema. Count BEGIN IMMEDIATE, COMMIT and any savepoint controls separately. The linked-phase INSERT can read and validate prior facts inside its SQL statement. The immediate reinvitation needs no such lookup. A typical reinvitation is **one commit with no SELECTs and two INSERTs**. An initial external attempt followed by addressed completion costs **two commits and three INSERTs** when the first commit is private. An acceptance visible to recipients adds one delivery INSERT. Multiple distinct user decisions remain separate originals. A move with independent prerequisites can have further evidenced boundaries. The transaction map counts these explicitly.

## The two tables

The [executable definition](../../crates/connect-durable/migrations/013_session_journal.sql) is authoritative for column names, nullability and indexes. Both tables are STRICT. All internal keys are positive signed 64-bit integers scoped to one installation. Keys allocated for principals are unique across tenants. A principal can represent an internal installation writer. External names stay in typed facts, with the sealed originating principal stored separately from the operator or observer who later produces evidence.

| Table and columns | Meaning |
| --- | --- |
| `durable_journal_facts.seq` | Installation-wide order assigned by the writer. The internal read API takes an exclusive sequence bound. A public cursor must also bind installation, purpose, identity and conversation. Reuse a number only if no commit ever exposed it. No AUTOINCREMENT. |
| `tenant_k, conversation_k, session_k` | Parent address. A missing parent is legal only for a fact outside that scope. Never infer the scope from a caller's header. |
| `subject_kind, subject_k, revision` | Exact changed resource and its resulting revision. An unversioned observation has a null revision. Session topology can start at revision zero. Physical generation stays separate. |
| `kind, format_version, occurred_ms` | Envelope phase, typed body version and UTC evidence time. Monotonic process deadlines never cross restart. |
| `actor_k, mutation_id, digest` | Original owner and stable logical operation ID. The membership writer hashes the normalized command, principal, issuer epoch, participant, tenant, conversation and Session keys with SHA-256. The envelope stores its format version separately. A later observation carries the owner and omits the ID and digest. |
| `original_seq, attempt_seq, terminal` | Every row points to the first fact of its command. Only a terminal result closes an operation. An attempt points to itself. Its observations carry that exact attempt sequence. |
| `body` | Versioned bytes described below. Immutable. No second mutable receipt, current-state blob, SQL authorization predicate or private material in a delivery key. |
| `durable_journal_deliveries(seq, recipient_k, membership_epoch, projection)` | One row per distinct recipient of one fact. The epoch binds the precise membership. Only explicitly credential-scoped events omit it. The projection selects the permitted fields, never a grant. |

### Keys and reads

* `journal_original` uniquely binds tenant, original owner and mutation ID, including IDs received on another transport. Different owners may independently use the same ID. Under one owner a changed delegated issuer, verb, target, revision or digest conflicts. Only an original carries that key.
* `journal_terminal` permits one final row per original. `journal_phases` streams its observations. `journal_settled` permits one definitive disposition per attempt. Unknown can later receive new attributed evidence. Never resolve it with a new attempt.
* `journal_subject` serves history for one resource. `journal_conversation` supplies ordered activation and range history. `journal_inbox` pages a single recipient after an exclusive cursor. The delivery host must intersect the original audience with current identity, epoch, credential, device, scope, masking and retention. Advance the scan cursor over invisible rows without exposing their contents.
* The [production read API](../../crates/connect-durable/src/session_journal.rs) exposes `session_original`, `session_result`, `session_history`, `session_subject`, `session_recovery` and `session_inbox`. The first two select the original and the latest fact respectively. A nonterminal latest observation can hide an earlier unsettled attempt. Fold all relevant phases before authorizing further work. A nonempty history page fetches facts and deliveries separately. The [direct SQL fixture](../../crates/connect-durable/tests/session_journal_design.rs) measures a different, isolated query shape.
* The admission host supplies numeric identity and Session keys today. Installation-wide range grants, authenticated public cursors and delivery-time access checks remain integration work. A future range grant must be durable before any number is handed out. A crash discards unused keys. A new physical connection never acquires the rights of an old generation.

### What goes into a fact

[Fact and Phase](../../crates/connect-durable/src/session_journal.rs) carry format version 1 and bounded body bytes. Numeric phases are **1** for an immediate result, **2** for admission, **3** for a final answer, **4** for an issued attempt, **5** for a definitive settlement, **6** for uncertainty and **7** for an observation. An original points to itself. Later phases refer backwards. A settlement and its command result may share a row when both are final. `BatchAttempt` names an admission earlier in the same batch and becomes an ordinary attempt on disk.

The current membership body uses canonical JSON for the normalized request, issuer, administrative and Session-management flags, initial flag, base and resulting revisions and resolved invitation targets. Delivery rows bind the audience to its epochs. The durable layer validates the envelope, phase links and bounds. The Service owns the body format and its projection. The following table specifies the payloads required for the complete migration, including wire receipts, provider evidence and restart data still to implement.

| Family | Required durable payload besides envelope fields |
| --- | --- |
| Identity, device, key, route and membership | Issuer, exact resource and epoch, policy version, role or grant delta, validity and revocation. Store references and verification material only. Private keys and provider credentials stay in protected custody. |
| Invitation and decision | Conversation revision, Session ID and expected revision, immutable issue ID, issuer and epoch, each target's participant ID, principal and epoch, media intent and capability offer, resulting revision, per-target reply or cancellation and exact reply bytes. A later issue to the same epoch gets a new ID. |
| Connection and selection | Parent Session, admitted subject, physical generation, original device and endpoint, signed source, selector ID, stream revision, negotiated profile and the result needed for replay. No RTP, jitter buffer or decoder state. |
| Move and handoff | Source, candidate, retained party, membership epochs, generations, transport, expected revision, responsibility or device change, approved reservations, cut witness and post-cut generation. Never infer publication from acceptance. |
| Assistant, telephone, connector and external work | Original address, provider type, installation-derived attempt key, authority version, exact requested effect, correlation and attributed outcome. Call answer and end include the leg, parent leg, direction, times and reason. |
| Message, record, artifact and receipt | Original author, audience, content reference or bounded content, type, size, digest, ancestry, masking or retention decision, covered cursor and receipt kind. Bulk bytes stay outside the owner and journal. |
| Terminal and recovery | Original fact and attempt references, original cause, last verified milestone, result or problem code, surviving obligation and exact eligible audience. A failure after a physical cut preserves the physical evidence. |

Only the service projects a body for a caller. The recipient field set never includes private internal evidence, sender secrets, another recipient's copy, or an unredacted raw fact. A single envelope can carry multiple related deltas with the same outcome and visibility. Distinct visibility or event semantics require separate facts in the same append.

## How one reinvitation works

1. The [host test](../../crates/connect-service/src/session_runtime/membership_journal/tests.rs) supplies a directory of four members and calls `Writer::execute` directly. The creator invites three guests, one accepts and leaves, then the creator reinvites that guest at revision 2. Both participant and identity aliases resolve through the supplied directory.
2. [Runtime::stage_membership](../../crates/connect-session-runtime/src/directory/membership.rs) operates on an isolated roster. [Generated invitation rules](../../crates/connect-orchestration/src/typed/invitation.rs) require an active engagement for an additional issue. The new appearance has no public route while the write is pending.
3. The [receipt handler](../../crates/connect-service/src/session_runtime/membership_journal/receipt.rs) submits one immediate fact and the exact recipient set to `Tx::append_session_facts`. The writer executes both INSERTs, then checks the admission once while they are reversible. Refusal rolls back both.
4. On confirmed commit the owner matches the stamp and base revision, checks the applied invitation witness, installs revision 3 and emits the decision. A cancelled request future cannot release submitted work. A changed digest conflicts. A queued answer for the previous invitation is refused even at the same participant epoch.
5. The test reopens the file. [Writer::recover](../../crates/connect-service/src/session_runtime/membership_journal/recovery.rs) replays four facts into a private roster, checks the current generation and installs revision 3. Replay returns the original revision without a second effect. A changed authority or incomplete audience cannot expose the staged prefix. Rebuilding all owners and replaying an authorized wire response on the real server remain integration work.

**Measured scopes.** The historical [Store fixture](../../crates/connect-store/src/session_control_tests/invitation_plan.rs) recorded 31 SELECT/WITH statements, 12 top-level writes and 7,588 SQLite progress callbacks for the whole Store reinvitation. Two isolated Service host calls took 520 and 517 µs, each with two data statements, two transaction controls and 198 progress callbacks. Each timer covers the writer call and excludes setup, network admission and the later recovery read. [Journal measurements](session-runtime-transactions.html#measure) separate synthetic append costs from both request traces. For example, the ordered worker wrote a 192-byte body for three recipients in 325 µs with two data statements, two controls and 175 progress callbacks. The direct SQL fixture recorded a median of 100 µs over nine timed writes of that size, 175 statement VM steps, zero reads and no trigger work. No end-to-end speedup follows from these samples.

## Ownership, transactions and failure handling

* **Policy.** The YAML v3 chart selects executable transitions. A host translates each checked event into typed inputs and routes the effects. It cannot create a second rule for HTTP, UCTP, native, SIP, WebRTC or an example. Adapters keep protocol semantics and never perform storage lookups on packet paths.
* **Admission and revocation.** Reserve bounded work and register the exact generations before a turn. Stamp actor, tenant, issuer, verb, device, endpoint, membership, policy, revision, lease and expiry as applicable. No broad SQL query cache. A scoped revocation invalidates outstanding permits synchronously and remains fenced through persistence failure. Acknowledge durable revocation only on confirmed commit. Refuse service if restart cannot establish the latest authority generation. A single precommit comparison under the publication guard linearizes with revocation. If superseded before that point the batch aborts. Later revocation stops use and delivery even after a valid commit.
* **Writer limits.** The [ordered worker](../../crates/connect-durable/src/worker_commit.rs) uses WAL and FULL synchronization on disk. One job may append one atomic batch of up to 256 facts and 4,096 delivery rows. Its 1 MiB binding budget counts each body and mutation ID plus 160 bytes per fact and 32 per delivery. The writer rejects the entire batch on overflow or a second append call. Session admission limits are independent. The [default configuration](../../crates/connect-durable/src/worker_open.rs) drains up to 256 queued jobs without a timer. It checks the group byte threshold after each job, so the final job may take a transaction past 1 MiB. Each grouped job uses a savepoint. A successful reply waits for the outer commit.
* **Ambiguous results.** The [worker](../../crates/connect-durable/src/worker_commit.rs) restores its allocator only after a proven rollback. It retires an untrustworthy connection and blocks further recovery reads on it. The Service can resolve a missing reply on a healthy worker by checking the original, sequence and full fact including all recipients. An unavailable read or mismatched record leaves the proposal blocked. Production recovery must reopen a verified writer, reconcile each unresolved original and rebuild its owner before resuming. A partial or divergent match never authorizes a new attempt.
* **Validation.** The typed writer checks positive keys, bounded original names, 32-byte digests, links to the original or attempt, known envelope versions, terminal shape and unique recipients with valid optional epochs. The Service supplies the exact recipients and must verify their current authority. SQLite enforces uniqueness of originals. An authorized lookup after a cold collision and disclosure of a full replay response still require Service integration.

### Remaining cutover requirements

* **Physical effects.** Reserve an attempt before crossing the provider boundary. A committed attempt alone cannot override a subsequent withdrawal. The adapter must consume the original live permit before sending. The operation may require multiple attempts of different types. Each has its own sequence and durable disposition. Never automatically repeat a possibly submitted effect. Move readiness, decoder progress, pending leases and packet counters are transient. Record a publication witness or keep the outcome uncertain. Silence and a missing row cannot prove rollback. Old senders are fenced at the actual cut.
* **Wakes.** Register before reading a generation. Coalesce wake hints, recheck the generation after arming and wait for the exact change, slot release, completion, cancellation or real deadline. No tick, query-result cache, polling read or synthetic readiness. A wake cannot authorize a transition.
* **Restart.** Validate installation identity, writer exclusivity and format first. Read from the last verified checkpoint and replay subsequent facts in sequence. Reconstruct indexes for open attempts, pending deliveries, membership epochs, original names, held capacity and deadlines. With no checkpoint, replay the retained journal from its first fact. Admit no commands on a partial rebuild. Reconstruct a conversation once on first activation under its owner. Concurrent first users share that load. Active media, leases and sockets are never reconstructed from SQL. Expired work closes as expired. Unsubmitted work closes as interrupted. A possibly performed effect stays unknown until evidence arrives. A committed result is returned under current authorization.
* **Retention.** Record durable checkpoint and retention decisions as private facts. The checkpoint names an immutable, hash-verified recovery image derived from facts, its last sequence, schema and installation. Build it off the serving path. Keep originals, terminal answers or the required conflict tombstones, outstanding effects, referenced evidence, current grants and delivery cursor floors across rotation. Retain the largest committed sequence and carry every original or conflict tombstone in the active unique index. A checkpoint alone cannot prevent a duplicate insert. Return a resynchronization requirement for cursors below the retained floor or above the restored high-water mark. During import preserve a monotone mapping from each legacy recipient cursor or force explicit resynchronization. Retire a segment only after a verified replacement is durable and no readers or unresolved references need it. Enforce erasure and masking before disclosure, including old backups under the operator's policy. Normal transactions never sweep, update or delete journal rows.
* **Cost.** One logical INSERT can change many rows and index pages. Record data reads, data writes, transaction control, trigger invocations and body statements, affected rows, VM instructions and wall time separately. Compare the same scope, inputs, build and disk profile. Keep external time and owner latency distinct from SQLite time.

## Removal and acceptance

| Dependency | Current state and verification requirement |
| --- | --- |
| `sessions`, `main_sessions`, `session_control`, `session_participants` and current capability projections | Removed in schema 155. Check invitation, reply, cancellation, leave, role, end, presence and reader behavior at each exact membership epoch. |
| `session_invitation_sources`, `session_invitation_targets`, decisions, cancellations, gateway rows and `durable_session_invitees` | Schema 155 removes the Store invitation tables. Issue and decision facts, the pending index and typed gateway effects supply the original binding. Test stale manager, changed epoch, rejoin, superseded reply, interruption and private destination. |
| `connections`, stream and replacement state, selector and provider binding projections | Rust attachment generations, subscriptions and sealed readiness witnesses. Test cleanup, crash between reserve and publication, exact SIP identity, first public frame and revocation. |
| Legacy operation, receipt, effect, call and mutable durable tables | Original, attempt, observation and final fact phases. Rehearse restart, duplicate conflicts, cold replay and ambiguous dispatch with the same logical IDs. |
| Legacy journal, trigger fanout, frozen audience and per-period delivery tables | Both new tables together. Switch all readers, cursor delivery, recovery and the one writer atomically. Never expose two journals or acknowledge after only the first INSERT. |

Quiesce intake and finish or explicitly classify in-flight work. Preserve an offline backup and installation secrets. For a retained installation transform verified history offline into a new file, preserving original identities, epochs, retention floors, dispositions and monotonic cursor continuity. Block the switch on missing evidence. Check counts and digests, replay twice, compare the public views, then atomically select the verified file before intake. For a new pre-alpha installation create the target file directly. No serving fallback or dual writes.

For each transaction require the normal library and signed server or HTTP paths, a successful case, a counterexample, revocation during the last permitted check, crash on both sides of commit, exact replay and a SQL trace with the old tables unavailable. Compare the complete operation and every individual commit. Two independent reviewers must check the failure evidence. The [existing qualification ledger](connect-orchestration-state-machine-plan.json) retains the original CO-R, COS, VC and gate identifiers. No matrix result follows from a design or fixture.

## Implementation history through durable migration 12

The following sections describe the existing storage implementation and earlier measurements. Mutable operation, invitation and effect records below are transitional. Their statement counts apply to the specified builds.

* [Migration 10](../../crates/connect-durable/migrations/010_offer_name.sql) makes a retained offer's public name unique.
* [Migration 11](../../crates/connect-durable/migrations/011_session_invitees.sql) stores original Session issuers, target epochs and one resolution per appearance.
* [Migration 12](../../crates/connect-durable/migrations/012_media_reservation.sql) uses the media reservation column for video bytes or a typed selector key.

See the [session runtime design](connect-session-runtime-proposal.md), [boundary exceptions](runtime-boundary-exceptions.md) and [recovery procedure](crash-recovery.md).

**Owner rule.** Durable tables are normalized and designed for fast writes at carrier scale. connect-durable keeps results only: an operation's accepted record and its final outcome, journal entries, call records and external effect attempts. It holds no live state and depends on neither the session runtime nor connect-store. The service turns the runtime's durable intents into calls on `Durable`.

## Why schema 1 is replaced

Schema 1 is correct but not designed for carrier write rates.

1. **Repeated strings on every row.** Tenant, owner, operation ID, command, state, kind, provider and resource kind are TEXT in every row and index, so each commit writes more bytes.
2. **The journal duplicates the event per recipient.** Each recipient row carries the whole body.
3. **Two extra writes per journal row.** `AUTOINCREMENT` updates `sqlite_sequence`, and a UUID `id TEXT UNIQUE` adds a second index entry.
4. **Wide inline JSON** where only a digest is needed. Observations belong in logs.
5. **Call records updated hours later**, rewriting a cold page.
6. **Counting at open is a full scan.**

## Design rules

- Each table has one writer module. There are no triggers, views, CHECK constraints or foreign-key enforcement. Each rule is a Rust check in the writer with a counter-test. Opening a file whose durable tables carry a trigger or view is refused.
- **Integer keys, owned by whoever creates the thing.** The writer holds no string-to-key maps and never reads before it writes (see below).
- **Dense, writer-assigned sequences.** There is no AUTOINCREMENT. On a savepoint or transaction rollback the writer restores its in-memory counter. At start-up the counter is seeded from `max(key)`, so keys from an uncommitted crash-time transaction are reused and leave no gap.
- **Append-only where the data is history** (journal, call ends). An in-place UPDATE happens only where the row is hot: an operation finishes seconds after acceptance, while its page is still cached.
- **Narrow composite-key tables use `WITHOUT ROWID`.** There is no inline JSON in hot tables.
- **Group commit.** One ordered worker drains its queue into one transaction, up to 256 jobs or 1 MiB, with no hold timer. Each caller waits on its own completion. The media path never touches this worker.
- File-backed installations share one SQLite file with connect-store and use WAL with `synchronous=FULL`. A background thread makes passive checkpoints. After a completed backfill the writer can catch up between transactions, after replies. The worker asks SQLite to trim idle WAL allocation at the next safe reset to 64 KiB per configured checkpoint interval slot. SQLite keeps every frame still required by active work. A disabled checkpoint interval leaves the file’s existing retention policy alone.
- **No caches and no polling.** Callers await a completion. `Durable::wait_outcome` and `Durable::wait_journal` are woken by the commit that satisfies them.

## Installation and restart

- The first durable writer binds the private installation ID and ID secret to the database with a SHA-256 fingerprint. File-mode backup and restore preserve the protected `.durable-installation` file alongside the database. A missing or mismatched secret, absent migration history, incompatible v2 outbox, or missing retained period table stops recovery.
- Durable schema 5 lacks the original membership epoch. [Installation integrity tests](../../crates/connect-durable/tests/installation_integrity.rs) require backup and startup to refuse such files containing replacements before migration. A current file with an unscoped open replacement cannot be closed using today's membership. Its operation remains open and its journal is unchanged. A v5 installation without replacements can apply migration 6.
- [Migration 7](../../crates/connect-durable/migrations/007_published_replacements.sql) builds a partial index on the existing operation rows for completed replacements with a Session ID. It orders each journal conversation key and Session by expected revision. Migration from 6 preserves original subjects and results.
- [Migration 8](../../crates/connect-durable/migrations/008_video_reservation.sql) adds a nullable setup field to the existing acceptance. Every earlier row has a null value. A read of an older receipt cannot create a reservation. The [recovery controls](../../crates/connect-durable/tests/video_reservation.rs) exercise migration from 7, interrupted re-admission, replay, changed mappings, malformed bytes and rollback.
- [Migration 9](../../crates/connect-durable/migrations/009_replacement_transport.sql) adds one nullable integer to the existing operation and rebuilds the ordered open-operation index once. Unknown is tested first. The set of rows and sort order are unchanged. Existing rows stay unattributed. The [upgrade fixture](../../crates/connect-durable/tests/transport_migration.rs) rolls the DDL back, checks the original schema and rows, then opens twice through the actual writer.
- Ephemeral mode leases the Store’s memory database to one writer at a time. Bootstrap and serving use the same activation keys. A new activation uses fresh keys. No durable sidecar, WAL or checkpoint worker is created in that mode.
- During the transition, Store supplies `conversations.conversation_k` when a Session opens. Store schema 147 declares this integer primary key with `AUTOINCREMENT` to prevent reuse after a deletion. The public conversation ID stays unique. The durable writer’s own dense sequences follow the block and counter rules below.

## Keys

| Key | Assigned by | External ID |
| --- | --- | --- |
| `tenant_k` | provisioning (rare) | carried in the credential binding, so the runtime has it |
| `principal_k` | provisioning, when an identity, credential or device is created | carried in the binding; never looked up per call |
| `conversation_k`, `session_k`, `call_k` | runtime, from durable key blocks of 2^20 | a keyed-permutation encoding of the key; no lookup |
| `op_k`, `effect_k`, `seq`, `invite_k` | durable writer, dense, inside the transaction | `op_k` and `effect_k` encode into receipt IDs |

- The runtime records "block B reserved" with one INSERT per block, not per call. On restart it skips to a fresh block, so a key used before a crash is never reused.
- External IDs use a format-preserving 64-bit keyed permutation under a per-installation secret. IDs can't be enumerated, and a forged ID decodes to a key that isn't live, so it is refused. The secret is created once at installation and survives restarts (see [boundary exception 11](runtime-boundary-exceptions.md#entries)).
- Conversations and sessions get one INSERT of their key row, with no TEXT UNIQUE index. Client-supplied IDs never become keys; the only indexed client value is the operation ID.
- A SIP Call-ID is stored as plain TEXT with no index. Retransmits are matched by the runtime's in-memory Call-ID index for live calls only.

## Tables

### Operations

`durable_operations`: one row per logical operation.

| Column | Meaning |
| --- | --- |
| `op_k` INTEGER PRIMARY KEY | writer-assigned, dense |
| `tenant_k`, `owner_k` | issuing tenant and principal |
| `operation_id` BLOB | client's logical mutation ID (up to 128 bytes) |
| `command` | INTEGER code |
| `digest` BLOB(32) | request digest; idempotency compares this, with no intent body |
| `session_k` | nullable |
| `state` | code: accepted, committing, succeeded, failed, cancelled, unknown |
| `code` | failure code (`interrupted`, `expired`, ...) |
| `revision` | raised on every update; recovery close-outs are conditional on it |
| `owner_epoch` | owner incarnation |
| `terminal_reserve` | admitted capacity for Native kinds; NULL otherwise |
| `expires_at`, `accepted_at`, `committing_at`, `finished_at` | Unix milliseconds |
| `accepted_revision` | revision of the current admission, fencing stale acknowledgements after a retry |
| `journal_conversation_k` | stable Store journal address |
| `conversation_id`, `session_id`, `connection_id`, `expected_revision` | public resource IDs and asserted revision of the original command |
| `actor_participant_id`, `actor_epoch` | submitting participant and exact membership epoch |
| `initiator_identity`, `retained_identity` | original Session subjects checked against current recipient scope |
| `retained_connection_id`, `candidate_connection_id` | other original connections, with the source in `connection_id` |
| `replacement_transport` | Verified destination class selected before acceptance. Native QUIC or WebTransport uses 1, WebRTC uses 2 and installed telephone uses 3. Earlier records and ordinary offers carry NULL. |
| `video_reservation` | Optional versioned BLOB containing the immutable WebRTC preview and public receiver mapping, reservation ID, nonce and signed bridge opt-in |

- `UNIQUE(operation_id, owner_k)`, scoped by tenant, is the idempotency backstop. Duplicates are checked first in the in-memory owner window, so the index is reached only when the owner has no entry. The column order lets time-ordered IDs append across owners.
- Partial index `durable_operations_open` on open states (accepted, committing, unknown). Start-up recovery reads only open rows.
- `durable_operation_outcomes (op_k, outcome)` holds a stored answer that a replay must return. It is written in the finish transaction only when the outcome has a payload.
- **What the runtime's states become.** Recovery's Interrupted is stored as `failed` with code `interrupted`; Expired as `failed` with code `expired`. Recovery maps the code back, and a test fails if the code is dropped or mismatched.
- **No `cancel_requested` column.** A cancel is acknowledged only as requested, and the outcome comes only from the committed finish. At restart, an Unknown operation is held again without a cancel discount, over-reserving by at most one slot until reconciliation, which fails safe.
- **SDKs generate time-ordered operation IDs** (UUIDv7 layout). Random third-party IDs are accepted at the measured cost below.

### Journal

- `durable_journal_events`: keyed by `seq` (the client cursor), plus one index `(conversation_k, seq)`. Columns: conversation, kind, `op_k`, resource kind, key and revision, source kind, correlation, compact body, observed time. The external event ID is derived from `seq`.
- `durable_journal_deliveries (seq, recipient_k, recipient_epoch)`, `WITHOUT ROWID`, primary key `(seq, recipient_k)`. All of an event's delivery rows are appended together.
- **Reads.** A recipient catching up gets its conversations from the live owner, or the activation load if none is loaded. For each conversation it range-scans events by `(conversation_k, seq > cursor)` and point-checks `(seq, recipient_k)`. Live delivery is pushed from memory and doesn't read the table.
- **Retention.** Per-period tables for events and deliveries, dropped whole. A period closes on the service's retention schedule or when the writer reaches `Config::period_rows` rows (see [boundary exception 9](runtime-boundary-exceptions.md#entries)).
- Recipient checks (participant, epoch, resource revision) run in Rust before the write.
- **Current replacement path.** The service registers the [Store journal writer](../../crates/connect-store/src/runtime_journal.rs) on the durable worker connection. Each conditional finish, its optional result, outstanding effect settlements and the client entries commit together. Replay returns the committed operation. A missing address, partial append or duplicate entry during a new finish aborts that job. This path uses neither a separate outbox nor a conversation interning table.
- **Recovery.** The startup job reads open operations and unresolved effects, closes records conditionally and writes the corresponding client entries in the same transaction. Within each batch of up to 128 entries it resolves a given principal and conversation once. No recovered state grants current authority. The existing Store event readers stay paired with their writer until the separate journal move in [boundary exception 6](runtime-boundary-exceptions.md#entries).

### External effects

`durable_external_effects`: `effect_k`, `op_k`, provider code, state (submitting, then confirmed, failed or unknown), owner epoch, provider reference, created and settled times.

- The provider idempotency key is derived from `effect_k` plus the installation ID, so there is no unique index on it, and inserts are appends.
- The row is written as Submitting and committed before the send. It is never written as Prepared, and it is settled once. Only attempts that leave the process are recorded.

### Call records

- `durable_call_answers`: `call_k`, Call-ID as unindexed TEXT, tenant, conversation, session, `op_k`, `parent_call_k` for consult legs, direction, from and to URIs, answer time. The row also serves as the session's key row when it is the session's first call.
- `durable_call_ends (call_k, ended_at, end_reason)`, `WITHOUT ROWID`.
- Answer and end are each one sequential INSERT. Every answered leg gets a row, consult legs included.

## Statements per intent

| Intent | Statements |
| --- | --- |
| Accept | 1 INSERT |
| Accept, exact replay after a window miss | 2 statements, one no-op INSERT and one SELECT |
| External attempt begin | 2 (operation to committing, effect INSERT) |
| Settle | 1 |
| Finish | 1–2 (outcome row only with a payload) |
| Journal fact to N recipients | 2 (event, one multi-row deliveries INSERT) |
| Call answered / ended | 1 / 1 |
| New conversation or session | 1 key-row INSERT |
| Membership or invitation write | 2 (conditional revision UPDATE, then the record) |

The four-statement `connection.replace` fixture in [durable budgets](../../crates/connect-durable/tests/budgets.rs) covers a bare accept, finish and a direct durable journal fact. Its scope excludes an external attempt and Store delivery.

### Original WebRTC video reservation

A replacement with a WebRTC video target uses the original accept INSERT to save the two previous logical stream IDs, preview A and public B, the reservation ID, nonce and pre-cut bridge choice. Both server IDs derive from the installation's ID codec, caller namespace, operation ID and command digest. This lets an interrupted attempt with the same original present exactly the same fields. The writer compares the stored source on every duplicate outside the live window. A changed field conflicts. Recovery does not allocate a physical receiver or grant decoder readiness.

The [setup decoder](../../crates/connect-durable/src/video_reservation.rs) checks a one-byte version and a closed JSON body within 2,048 bytes total. Each identifier must meet the public protocol character set and 128-byte limit. SQLite never filters or sorts this setup. A null setup requires no allocation. SDP, transport bindings, per-packet counts and private decoder evidence remain outside the row.

The [Mac component fixture](../../crates/connect-durable/tests/video_reservation.rs) stored 249 bytes of setup. VM steps include transaction control. The following counts come from that fixture and exclude the shared Store journal and packet IO.

| Operation with one reservation | Data statements | Control statements | VM steps |
| --- | ---: | ---: | ---: |
| Accept | 1 | 2 | 85 |
| Read one unfinished operation | 1 | 0 | 45 |
| Close as Interrupted | 1 | 2 | 165 |
| Re-admit the same original | 3 | 2 | 233 |
| Finish with payload | 2 | 2 | 183 |
| Replay the finished original after a window miss | 2 | 2 | 119 |

For the existing unscoped budget fixtures, migration 8 raised accept from 83 to 84 VM steps and duplicate accept from 108 to 109. Finish stayed at 159, close-out at 166 and reconciliation at 163. Conditional terminal writes already know the operation key and advance the checked revision by one. Reads return the committing timestamp while open and the result payload once finished. The [published index fixture](../../crates/connect-durable/tests/published.rs) remained at 13 packed 4,096-byte pages for 1,024 scoped receipts. Its five-record purge used 12 data statements, six control statements and 763 VM steps. The 64-row purge used eight data statements, four control statements and 4,367 VM steps.

### Migration 9 results on the Mac Studio

The writer checks the [adapter code](../../crates/connect-durable/src/codes.rs) when it stores or decodes a replacement scope. An offer cannot carry a replacement adapter. A new attributed replacement requires a transport, only WebRTC can include a video reservation and a telephone leg cannot reuse a pending native candidate. Public native cursors remain mandatory for historical native replacements. A non-native receipt must identify the adapter at admission and carry the unsupported native audience marker. The [cold observation reader](../../crates/connect-service/src/session_runtime/publications/history/adapter.rs) also checks any public WebRTC release against its original operation, target, source, track and physical writer. This reader never activates a transport.

Installing version 9 adds no table or index to steady-state storage. Rebuilding the open index reads the operation history once during migration. In a 1,024-row fixture with 16 open entries, the three DDL statements used 5,540 VM steps, one sort and 72 database pages before and after. This excludes bootstrap and transaction control. The first and second launches each read the 16 open rows in one statement and 586 VM steps. This small fixture does not bound upgrade time on a large installation.

The [append controls](../../crates/connect-durable/tests/operation_append.rs) cover normal, purged, rolled-back and reopened operation keys. The writer selects the next key in memory. If the tail remains present, it checks the integer row ID SQLite assigned against that prediction. A mismatch invalidates the transaction. A purge reaching the tail or a high-water ledger beyond the last current row forces the next insertion to supply the key explicitly. Duplicate and rolled-back inserts do not advance the high-water mark. Each accepted handle belongs to a single writer instance and epoch. A live finish checks its original operation ID and uses the handle's immutable epoch and acceptance time. Recovery reads these fields from the row. Each conditional terminal UPDATE binds the checked next revision while matching the prior revision.

The [write budgets](../../crates/connect-durable/tests/budgets.rs) measured 80 VM steps for the generic accept, 108 for a missed-window duplicate, 159 for a finish, 173 with a payload, 168 for close-out and 163 for reconciliation. The ceilings and data statement counts are unchanged. The WebRTC fixture measured one data statement and 81 VM steps on admission both with and without the 249-byte reservation. With that reservation, recovery used 46 steps, interruption 169, re-admission 235, finish with payload 183 and completed replay 118. Both versions retain the statement counts in the reservation table above. The published-history fixture used the same 13 packed index pages for 1,024 scoped receipts and 768 VM steps over three purge batches for five results.

### Shared Store replacement path

The [service binding tests](../../crates/connect-service/src/session_runtime/durable_binding_tests.rs) measure SQLite trace callbacks including Store trigger programs. The Mac Studio component run used metered test builds. BEGIN and COMMIT add two control statements per isolated transaction. Grouped jobs share a transaction and retain their own savepoints.

| Tested step | Issued data statements | Traced data statements | Migration 6 VM steps | Migration 7 VM steps | Migration 8 VM steps |
| --- | ---: | ---: | ---: | ---: | ---: |
| Finish without a result or entries | 1 | 1 | 152 | 162 | 162 |
| Finish without a result, one Store entry | 2 | 5 | 709 | 719 | 719 |
| Finish with a result, one confirmed attempt and two Store entries | 4 | 10 | 1,338 | 1,355 | 1,355 |

A fresh accept uses one INSERT including all original scope columns. The first external attempt adds a Committing update and an effect INSERT before dispatch. The last row above counts only the finish transaction. The six additional traces come from the three Store trigger programs on each inserted journal row. These component counts exclude media, network and concurrency measurements.

The [large-result test](../../crates/connect-service/src/session_runtime/durable_journal_payload_tests.rs) compares backups taken before and after one 60 KiB result and a full batch of 128 notifications. All deliveries go to the same owner, the only authorized recipient. The snapshot grew by 8,040,448 bytes when each delivery stored its own result copy. With one result and compact references it grew by 163,840 bytes under migrations 6, 7 and 8. The test checks all public events, the stored result and its replay after restore, revocation and narrower recipient grants. A malformed last notification rolls back the entire batch. The measurement is a file-size comparison on this fixture.

The [restart batch test](../../crates/connect-service/src/session_runtime/replace_recovery_batch_tests.rs) interrupts 129 operations for one principal in one conversation. Recovery issues two scans, 129 conditional updates, two principal reads, two conversation reads and two ordered journal inserts. SQLite reports 524 data traces including 387 Store trigger programs, plus BEGIN and COMMIT. Migration 7 used 78,031 VM steps, up from 76,741 on migration 6. The test fails the second journal batch after insertion, checks that all 129 operations remain pending and no entries are visible, then checks exactly 129 ordered entries after retry and a second recovery pass.

The [WAL retention test](../../crates/connect-durable/tests/wal_retention.rs) commits a 1 MiB event and then a small event after a successful backfill. With a ten-commit checkpoint interval, the previously observed 1,231,912-byte allocation fell to 655,360 bytes on reset. Both runs reduced the active log from 299 to three frames. The test reads the first body and both sequence numbers after reopening. The sustained-write check in [worker rules](../../crates/connect-durable/tests/rules.rs) measures allocation before taking the frame sample and rejects SQLite’s busy sentinel as a measurement.

The same 129-operation restart fixture on migration 8 traced 526 statements, including two control statements, and measured 78,418 VM steps. This fixture covers recovery of original owner scopes without a WebRTC video reservation.

### Recovering public replacement observations

The [snapshot projection](../../crates/connect-store/src/events/publications.rs) applies each committed replacement before freezing the first page. A live owner supplies the observed target and revision from memory. Until the finish commits, a pending observation makes a new snapshot temporarily unavailable. The conversation snapshot still uses the existing scoped reader for other command families. Page continuations recheck current visibility.

After Session release or restart, the authorized snapshot uses the typed operation visitor in the same transaction. It reads one outcome at a time in publication order. Each receipt must match its original conversation, Session, actor epoch, retained peer and signed activation boundary. A recovered target is retired. Its receipt grants no media access. The service does not schedule purges of durable operations. Any future purge must preserve an operation while its public topology is still required.

The [index fixture](../../crates/connect-durable/tests/published.rs) measured 13 additional packed 4,096-byte pages (53,248 bytes) for 1,024 successful scoped receipts with 36-byte Session IDs. The index seek reported zero full-scan steps and zero sorts. A separate five-record fixture pruned three batches in 12 data and six control traces, 758 VM steps. The 64-row unscoped [purge budget](../../crates/connect-durable/tests/budgets.rs) retained eight data statements and four control statements, with 4,303 VM steps on migration 7 and 4,171 on migration 6. These synthetic measurements do not establish carrier throughput.

## Capacity kind

Capacity kind is derived from `command` by one Rust table, tested exhaustively against what each command writes, following `connect-store`'s `budget.rs`. `connection.offer` and `connection.replace` are Native (replace is Native only, by ruling, although budget.rs also counted it as a ledger-v1 operation). `stream.*` is Stream, `data.write` is DataWrite and `dtmf.send` is Dtmf. Handoff, consult and return take the kind their budget term gives. Every other ledger operation is Operation.

## Counts at open

- Purges are not ranges. Each purge adds the rows it deleted (`changes()`) to `purged_total` in a one-row purge ledger. Live operations = `max(op_k) - purged_total`, which is exact with out-of-order finishes and purges. Deliveries use the same scheme with the retention ledger.
- Per-tenant counts are kept in memory. Each tenant's totals are written once, when a retention period closes. At open they are rebuilt from the closed periods plus a scan of the current period only. There is no snapshot timer.
- A test runs random accept, finish, cancel, rollback and out-of-order purge sequences and compares with `COUNT(*)` after every step.

## Historical v3 design measurements

The numbers in this section predate the current shared Store binding and migration 6. They are from the v3 working branch on the Mac Studio (December 12, 2026), release builds unless noted. Statements, VM steps and pages are not load-sensitive. Wall times from the first run were taken while other builds loaded the disk and are upper bounds. The group-commit run was repeated after no compiler processes remained, but other CPU load was present.

### Write budgets

Exact data statements, with a VM-step ceiling of the measured value plus 25%.

| Write | Statements | VM steps |
| --- | --- | --- |
| provision tenant / principal | 1 | 29 / 32 |
| key block reserve (per 2^20 keys) | 1 | 27 |
| new conversation / session | 1 | 24 / 22 |
| operation accept | 1 | 73 |
| operation accept, duplicate | 2 reads, 0 writes | 87 |
| operation finish / with payload | 1 / 2 | 127 / 141 |
| replace total | 4 | 260 |
| effect begin / settle | 2 / 1 | 115 / 78 |
| close-out / reconcile | 1 / 1 | 134 / 130 |
| journal append, 1 / 16 / 256 recipients | 2 | 68 / 329 / 4,409 |
| call answered / ended | 1 / 1 | 37 / 24 |
| membership admit / role / depart / readmit (no cache) | 2 | 59 / 66 / 66 / 81 |
| invitation issue / close | 2 | 61 / 68 |
| period close, 3 tenants, any period size | 8 | 510 |

### Delivery layout

Pages written per fact, WAL with `synchronous=FULL`, deliveries spread over 1,000 active conversations.

| Recipients | v2 (recipient-clustered) | v3 (seq-clustered) |
| --- | --- | --- |
| 1 | 2.17 | 3.26 |
| 2 | 3.32 | 3.33 |
| 16 | 18.95 | 3.99 |
| 256 | 272.13 | 7.70 |

With a stated mix of 5% one-recipient, 85% two-recipient, 9% 16-recipient and 1% 256-recipient facts, v3 writes 3.43 pages per fact against 7.36 for v2. v3 pays on catch-up: one range scan per member conversation, about 12 µs per recipient at 16 recipients against 6 µs for v2. An inline fast path for one or two recipients would save about 1.1 pages per fact at a second storage shape; it is measured and not implemented.

### Operation-ID index at 10 million rows

1,000 lone accepts against 10 million existing operations, with the page cache evicted by reading about 48 GB of other files. The file was not larger than RAM.

| IDs | Accept p50 / p99 / max | Pages / accept | VM steps |
| --- | --- | --- | --- |
| time-ordered | 169 / 312 / 7,831 µs | 3.23 | 73 |
| random | 265 / 14,656 / 65,854 µs | 3.31 | 73 |

Random IDs also made the bulk build slower (67 s against 26 s).

### Group commit

10,000 accept and finish pairs.

| Mode | Total | Ack p50 | Ack p99 |
| --- | --- | --- | --- |
| sequential, awaited one by one | 3,785 ms | 172 µs | 268 µs |
| group commit, 512 callers, cap 256 jobs | 121 ms | 2.8 ms | 11.1 ms |

No acknowledgement exceeded 20 ms. The p99 is the opening burst of 512 simultaneous callers. Under disk contention from other builds, the p99 was 185 ms.

### Correctness evidence

- connect-durable tests: 76 passed (boundaries 4, budgets 5, counters 10, recovery 8, rules 49). connect-store's shared-file test: 2 passed. Clippy with `-D warnings`: clean.
- Counters match `COUNT(*)` over 900 random steps, per tenant included. Period totals match a full recount across reopen and rollback.
- A mutation pass killed the targeted mutants except one equivalent case: a lone failure without the defensive ROLLBACK is indistinguishable unless the ROLLBACK itself fails.
- Found and fixed: under sustained writes the WAL never restarted (948 frames), because the writer always began its next transaction before the checkpoint could restart it. It now stays at 3–18 frames.

### Not done

- No run on a fully idle disk, and the OS cache could not be dropped (that needs root).
- No index measurement with a file larger than RAM.
- Both validators must clear the code before it merges.
