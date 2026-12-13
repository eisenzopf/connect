# connect-durable

Durable results of Connect commands. Live call state stays in
`connect-session-runtime`. This crate stores only what must survive a restart:

- operations (accepted record and final outcome)
- journal entries
- external effects
- call records

The service turns the runtime's durable intents into calls here. This crate
depends on neither the runtime nor `connect-store`, and `tests/boundaries.rs`
checks that.

## Opening

```rust
let durable = Durable::open(&state_path, Config { owner_epoch, ..Config::default() })?;
```

`owner_epoch` identifies this process. It is stamped on every operation and
attempt row the process writes.

## Restart recovery: the runtime decides, this crate writes

Opening the store changes no rows. At start-up the service does the
following in one `write`:

1. Read `tx.reads().unfinished_operations()` and `unfinished_effects()`. These
   are plain rows: record ID, key, state, revision, owner epoch, deadline, and
   the effect's state and epoch.
2. Map the rows to the runtime's `recovery::RecoveryInput` and call
   `recover`.
3. Apply each decision as a conditional write:
   - `tx.close_operation(record_id, from_state, from_revision, Close::Interrupted)`
     for an Accepted row. It becomes Failed with code `interrupted`, and the
     client may retry it.
   - `Close::Expired` for an Accepted row past its deadline. It becomes Failed
     with code `expired`.
   - `Close::Unknown` for a Committing row.
   - `tx.close_effect_unknown(id, row_epoch)` for every submitting attempt of
     a dead process.

Each write applies only if the row still has the state and revision that
were read. Rows of the current epoch are refused. Nothing is ever
resubmitted. When reconciliation later learns the result, call
`tx.settle_effect` and `tx.reconcile_operation(record_id, revision, outcome)`.

The file is the same SQLite file connect-store uses. The crate owns only
`durable_*` tables. See `lib.rs` for how the file is shared and when the
journal moves here.

## Writing: one closure is one transaction

`durable.write(|tx| ...)` runs on the single worker thread inside
`BEGIN IMMEDIATE ... COMMIT`. It commits when the closure returns `Ok`. If a
writer refuses a change after its statement already ran, the transaction rolls
back even when the closure ignores the error. `write` waits for queue space.
`try_write` returns `Error::Busy` when the queue is full and never waits. Use
`try_write` on any path that must not wait on storage. Media never calls this
crate.

A replace is two short transactions and four data statements:

```rust
// At accept: one operation row and its journal entry.
let key = OperationKey::new(tenant, owner, operation_id);
let done = durable.write(move |tx| {
    match tx.accept(AcceptIntent { key: &key, command_type: "connection.replace",
        digest: &digest, conversation_id: Some(&cid), session_id: Some(&sid),
        intent_json: None, expires_at: None })? {
        Accept::New(handle) => {
            tx.append(&[entry_for(&handle.link(), basis)])?;
            Ok(Some(handle))
        }
        // Same operation ID and digest: answer with the stored record. Check
        // current authorization before acting on it.
        Accept::Replay(record) => { reply_with(record); Ok(None) }
    }
}).await?;

// At the finish: one update and its journal entry. `finish` consumes the
// handle, so nothing can finish twice or begin an effect afterwards.
durable.write(move |tx| {
    tx.append(&[finished_entry(&handle.link(), basis)])?;
    tx.finish(handle, Outcome::Succeeded(Some(&outcome_json)))
}).await?;
```

A different digest under the same operation ID returns `Error::Conflict`.
Suppose an operation failed `interrupted` and the client retries it with the
same digest. The retry is accepted again as a new attempt
(`handle.attempt()`). A handle from an older attempt can no longer finish it.
Any other stored row, Unknown included, answers the retry with its record.
`Outcome::Failed { code, outcome_json }` refuses the codes `interrupted` and
`expired`, which only close-out writes.

The operations table holds results only: Accepted, then a final outcome.
Committing is written only by `begin_effect`, immediately before an external
attempt is sent. Work in memory never writes here.

### Journal

`tx.append(&[JournalEntry { .. }])` runs every check before one INSERT per 16
rows and returns the assigned sequences. The entry carries
`Basis { membership, resource_revision }`: the recipient's current membership
and the resource's current revision, as the runtime knew them when it decided.
The writer checks the following:

- The frozen participant is the active participant.
- The epoch is between 1 and the current epoch.
- No membership is named when none is active.
- The revision equals the current one.
- `operation_*` kinds link their operation.
- The body is valid JSON of at most 1 MiB.

When the entry gives no provenance, the writer derives it the way the old
`journal_append` did.

### External effects (SIP INVITE, assistant provider calls)

```rust
durable.write(move |tx| tx.begin_effect(&handle, EffectIntent {
    id: &effect_id, provider: "sip-initial", idempotency_key: &call_id,
    provider_ref: None })).await?;      // committed (Submitting) BEFORE sending
send_invite().await;
durable.write(move |tx| tx.settle_effect(&effect_id, Settlement::Confirmed,
    Some(&dialog_id), None)).await?;   // once
```

`begin_effect` is the only way to write an attempt. It writes the attempt as
Submitting and marks the operation Committing, so it costs two statements.
The intent has no field for a state or a reach, so a prepared attempt or an
in-process effect cannot be recorded. A repeated `(provider, idempotency_key)` is refused, also after the effect
becomes Unknown or settled. A second settle is refused. A provider reference
that is already known is never replaced.

### Call records

`tx.call_answered(CallAnswered { .. })` writes the record once, at answer.
`tx.call_ended(call_id, ended_at, reason)` updates it once, at the end, and
`ended_at` must not be earlier than `answered_at`. A running call writes
nothing.

## Reading and waiting (no polling)

- `durable.read(|r| r.operation(&key))` returns the record, for status and
  replay. The read is ordered after every earlier queued write. The other
  readers are `r.journal_after(recipient, after, limit)`, `r.effect(id)` and
  `r.call(id)`.
- `durable.wait_outcome(key).await` returns once the operation is no longer
  Accepted. The commit that finishes it wakes the caller.
- `durable.wait_journal(recipient, after).await` returns the recipient's next
  entries. The commit that appends them wakes the caller.

## Budgets

Set `Config { meter: true, .. }` and every `Done` carries a `Cost`. SQLite's
trace hook counts the statements (`data_statements()` excludes
BEGIN/COMMIT). A progress handler with period 1 counts the VM steps.
`tests/budgets.rs` asserts the budget for every call.

| Call | Data statements | VM steps |
|---|---|---|
| Replace (accept and finish, each with one journal entry) | 4 | 369 |
| Effect begin (marks the operation Committing) | 2 | 135 |
| Effect settle | 1 | 90 |
| Call answered | 1 | 40 |
| Call ended | 1 | 78 |
| Outcome read | 1 | 30 |

VM steps include BEGIN and COMMIT. In a release build, 10,000 accept-plus-finish
pairs (20,000 commits, WAL, `synchronous=FULL`) take about 3.6 s on the Mac
Studio.

## Adding a table

Give it a `durable_` name, one writer module and a migration in
`migrations/`. Do not add a trigger, view or CHECK constraint. Write a Rust
check for each rule, a counter-test for each check, and a budget for each
call.
