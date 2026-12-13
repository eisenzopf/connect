# connect-durable

Durable results of Connect commands. Live call state stays in
`connect-session-runtime`. This crate stores only what must survive a restart:

- operations (accepted record and final outcome, with an outcome payload only
  when there is one)
- journal facts (one event row, one narrow delivery row per recipient)
- external effects (attempts that leave the process)
- call records (answer and end, append-only)
- sessions, conversation membership and invitations

The service turns the runtime's durable intents into calls here. This crate
depends on neither the runtime nor `connect-store`, and `tests/boundaries.rs`
checks that.

## Schema: normalized for carrier write rates

`migrations/001_durable.sql` (the v2 design, replaced in place before any
production writer existed):

- Every row is keyed by an INTEGER the single writer assigns densely from an
  in-memory counter seeded at open from `max(key)`. No AUTOINCREMENT, no UUID
  column or index. Server-issued IDs are the encoded key
  (`ConversationKey::external()` gives `cv_1a`, `from_external` parses it), so
  conversations, sessions, invitations, effects, calls and events have no text
  column, UNIQUE index or map.
- Fixed vocabularies (`Command`, `OperationState`, `FailureCode`, `EventKind`,
  `ResourceKind`, `SourceKind`, `Provider`, `EffectState`, `Direction`,
  `EndReason`, `Role`, `InvitationState`) are INTEGER codes in `src/codes.rs`.
  `Command::capacity_kind()` is the one mapping to the runtime capacity kind;
  only `Native` operations store a `terminal_reserve`, every other kind NULL.
- Client strings (tenant, principal) are interned in two dictionaries. The
  writer's map holds only pinned entries: `tx.tenant()` / `tx.principal()` pin,
  `durable.release(pins)` unpins. A hit costs nothing; a miss is one read on
  the UNIQUE column; a new name is one INSERT, once.
- `operation_id`, `correlation` and `idempotency_key` are BLOBs of 1 to 128
  bytes; longer values are refused before any statement.
- No triggers, views, CHECK constraints or foreign-key enforcement. Every
  rule is a Rust check in the table's one writer module, with a counter-test
  in `tests/rules.rs`.

## Opening

```rust
let durable = Durable::open(&state_path, Config { owner_epoch, ..Config::default() })?;
```

`owner_epoch` (a positive `u64`) identifies this process and is stamped on
every operation and attempt row it writes. Opening changes no rows. It
rebuilds the counters in O(1) (11 bound and ledger reads, the same at 50 or
2,000 rows; `durable.open_cost()`), and the file runs WAL with
`synchronous=FULL`. The write connection never checkpoints; a separate
thread runs a passive checkpoint every `Config::checkpoint_every` commits.

## Writing: one closure is one job; queued jobs share a commit

`durable.write(|tx| ...)` runs the closure on the single worker thread. The
worker drains the write jobs already queued, up to `Config::group_jobs`, into
one `BEGIN IMMEDIATE ... COMMIT`, with no hold timer: a lone job commits at
once. Each job runs in its own SAVEPOINT. A job that fails (its closure
returns an error, or a writer refused a change after its statement ran) rolls
back alone and its caller gets its own error; the others commit. When the
bytes bound by the group reach `Config::group_bytes` the transaction commits
and the next one starts. `Done::group` says how many jobs shared the commit.
`try_write` returns `Error::Busy` when the queue is full and never waits.
Reads, waits, loads and maintenance never join a group.

A native `connection.replace` is four data statements:

```rust
// Pinned once while the owner is loaded.
let owner = durable.write(|tx| { let t = tx.tenant("t-1")?; tx.principal(t, "alice") }).await?.value;

// Accept: one INSERT (tenant, owner, binary ID, command, digest, reserve).
let handle = durable.write(move |tx| match tx.accept(AcceptIntent {
    owner, operation_id: &op_id, command: Command::ConnectionReplace,
    digest: &digest, session: Some(session), terminal_reserve: Some(r),
    expires_at: None })? {
    Accept::New(handle) => Ok(Some(handle)),
    // Same ID and digest: the stored record. Check current authorization.
    Accept::Replay(record) => { reply_with(record); Ok(None) }
}).await?.value;

// Finish with its journal fact: event INSERT, delivery INSERT, finish UPDATE.
durable.write(move |tx| {
    tx.append(&JournalEvent { recipients: &audience, operation: Some(&handle.link()), .. })?;
    tx.finish(handle, Outcome::Succeeded(None))   // no payload: no outcome row
}).await?;
```

A different digest under the same ID is `Error::Conflict`. A row that failed
`Interrupted` is re-accepted as a new attempt on the same row; the handle
carries the revision it wrote, so an older handle can no longer finish it.
Any other stored row, Unknown included, answers the retry with its record.
There is no cancel column: `Outcome::Cancelled` is the committed finish.
Terminal writes spend the reservation the runtime made at admission; the
writer has no capacity check and never refuses them for budget.

### Journal

`tx.append(&JournalEvent { .. })` checks everything first (each recipient's
frozen epoch within its current membership, no recipient twice, the
resource revision against `Basis`, provenance, operation link), then writes
the event and one multi-row INSERT of its deliveries (up to 256 rows per
statement). Each event carries `delivery_total`, the running delivery count,
so the journal budget is counted per delivery row in O(1). The event ID is
`event_id(seq)`.

### External effects

`tx.begin_effect(&mut handle, EffectIntent { provider, idempotency_key, .. })`
writes the attempt as Submitting and marks the operation Committing (two
statements); commit before sending. `tx.settle_effect(effect, settlement,
provider_ref)` settles once. A repeated `(provider, idempotency_key)` is
refused, also after Unknown or settled.

### Call records

`tx.call_answered(..)` is one INSERT per answered leg (consult legs name
their `parent`) and returns the `AnsweredCall` handle; `tx.call_ended(call,
ended_at, reason)` is one INSERT, once, never before the answer. The SIP
Call-ID is plain text with no index.

### Membership and invitations

`tx.new_conversation(tenant)` and `tx.new_session(conversation)` are one
INSERT each. `member_admit`, `member_depart`, `member_role`,
`invitation_issue` and `invitation_close` each carry a `MemberWrite` with the
conversation's `base_revision`; a stale one is refused with
`Error::Stale { current }`, which the owner uses to fence and reload. Each is
two statements (record, revision); a conversation that is not loaded adds one
primary-key read. `durable.load_conversation(c)` pins the revision in memory
and returns the snapshot in one query per table, bounded at 256 active
members, 1024 member records and 256 pending invitations. Invitation expiry
is computed from `expires_at`, never written.

## Restart recovery: the runtime decides, this crate writes

At start-up the service reads `tx.reads().unfinished_operations()` and
`unfinished_effects()` (partial indexes only), maps them to the runtime's
recovery input, and applies each decision as a conditional write:
`tx.close_operation(op, from_state, from_revision, Close::Interrupted |
Expired | Unknown)` and `tx.close_effect_unknown(effect, row_epoch)`. Rows of
the current epoch are refused. Nothing is resubmitted. Reconciliation later
calls `tx.settle_effect` and `tx.reconcile_operation`.

## Maintenance, off the write path

- `durable.purge_operations(finished_before, batch)` removes finished rows
  (Succeeded, Cancelled, Failed other than Interrupted) by `op_k` range, one
  small transaction per batch. Accepted, Committing, Unknown and Interrupted
  rows stay. Each batch records the cumulative count and the key bound in a
  one-row ledger, so the live count `max(key) - removed_total` stays exact.
- `durable.retain_journal(through_seq, batch)` records its target, sweeps
  deliveries at or below it one batch of recipient keys per job, then deletes
  events by `seq` range one batch per job. The ledger keeps the counters exact
  after every job, and sequences continue above it after everything is gone.

## Counters

`durable.counters()` returns `live_operations`, `journal_events` and
`journal_deliveries`, each one atomic load, published after the commit that
changed them. They are derived from the dense key bounds and the two ledger
rows, never from COUNT(*), and no row is written per admission.
`tests/counters.rs` checks them against COUNT(*) through random accept,
finish, close-out, purge, retention and reopen sequences.

## Reading and waiting (no polling)

`durable.read(|r| ...)` runs after every earlier queued write committed:
`r.operation(owner, id)`, `r.operation_by_key(op)`, `r.journal_after(recipient,
after, limit)`, `r.effect(effect)`, `r.call(call)`. `durable.wait_outcome(op)`
and `durable.wait_journal(recipient, after)` are woken by the commit that
satisfies them.

## Budgets

Set `Config { meter: true, .. }` and every `Done` carries a `Cost` from
SQLite's trace hook and a period-1 progress handler. `tests/budgets.rs`
asserts the data statements exactly and VM steps against a ceiling for every
write. Lone jobs, steps include BEGIN and COMMIT (debug build, December 12,
2026):

| Write | Data statements | VM steps |
|---|---|---|
| Accept | 1 | 73 |
| Accept, duplicate (no write) | 2 (no-op INSERT, read) | 87 |
| Finish | 1 | 127 |
| Finish with payload | 2 | 141 |
| Replace total (accept; finish + journal fact) | 4 | 251 |
| Effect begin (+ operation Committing) | 2 | 124 |
| Effect settle | 1 | 82 |
| Close-out | 1 | 134 |
| Journal fact, 1 / 4 / 16 recipients | 2 | 59 / 116 / 320 |
| Call answered / ended | 1 / 1 | 37 / 24 |
| Tenant or principal: hit / miss / new | 0 / 1 / 2 | 8 / 20 / 43 |
| New conversation / session | 1 / 1 | 24 / 22 |
| Membership or invitation write, loaded / unloaded | 2 / 3 | 56-76 / 63 |
| Load snapshot (read) | 3 | 44 |
| Purge batch that removes rows | 3 | |
| Retention: start / sweep batch / event batch | 1 / 3 / 3 | |

Release wall time and pages written per delivery against schema 1 are in
`tests/wall_time.rs` and `tests/pages.rs` (the schema 1 harness replays
`tests/fixtures/schema1.sql`).

## Adding a table

Give it a `durable_` name, an INTEGER key, one writer module and a line in
`migrations/`. No trigger, view, CHECK, REFERENCES or JSON column. Write a
Rust check for each rule, a counter-test for each check, and a budget for
each write.
