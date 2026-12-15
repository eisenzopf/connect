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

## Durable records in the v3 design

The [schema notes](../../docs/developer/connect-durable-schema.md)
distinguish the standalone journal from the shared Store binding. The
current migration is 7. The service writes a replacement's public address,
original membership epoch and covered identities in its acceptance INSERT.
At startup and live finish it appends the client fact through the existing
Store journal inside the worker transaction (runtime boundary 6).
The operation outcome owns the result bytes once. Completed replacements
have a partial index on the existing operation rows. The scoped
`operations::visit_published_replacements_in` reader streams outcomes
from a single Session inside the original authorized snapshot transaction.

- **No string-to-key map on the write path.** Provisioning writes `tenant_k`
  and `principal_k` (`tx.provision_tenant`, `tx.provision_principal`: one
  INSERT each, rare); the runtime carries them in its credential binding and
  passes `TenantKey::new` / `PrincipalKey::new` to every write.
- **Runtime keys in durable blocks.** `conversation_k`, `session_k` and
  `call_k` come from a `KeyAllocator` the runtime holds. Each block of 2^20
  keys costs one INSERT (`tx.reserve_block(kind)`); a restart reserves a
  fresh block before assigning, so no key is reused. Writers refuse a key
  outside every reserved block (in memory, no read).
- **Writer keys** `op_k`, `effect_k`, `seq`, `invite_k` are dense, assigned
  inside the transaction from counters seeded at open from `max(key)`; any
  rollback (savepoint, transaction, failed group) restores them.
- **IDs that cannot be guessed.** `durable.ids()` is an `IdCodec`: a 64-bit
  Feistel permutation (10 rounds, HMAC-SHA-256 round function) under the
  per-installation `Config::id_secret`. `ids.encode(key)` gives
  `cv_<16 hex>`; `ids.decode::<ConversationKey>(text)` needs no read. A
  forged or enumerated ID decodes to a key that is not live.
- **Derived idempotency keys.** The provider idempotency key is
  `installation_id ‖ effect_k` (`durable.idempotency_key(effect)`), never
  stored and never indexed.
- **Operation-ID index as backstop.** The runtime owner answers duplicates
  from its in-memory window first; `UNIQUE(operation_id, owner_k)` catches
  the rest. It leads with `operation_id`, so time-ordered IDs (UUIDv7, as
  our SDKs generate) insert at its right edge.
- **Operation IDs must be time-ordered from our SDKs.** Every Connect SDK
  generates UUIDv7-style operation IDs (millisecond clock first), so new
  IDs land at the right edge of `UNIQUE(operation_id, owner_k)`. Random IDs
  from third-party clients are accepted, at the measured cost: with 10
  million existing rows and the file evicted from the OS cache, a lone
  accept is p50/p99 169/312 µs with time-ordered IDs and 265/14,656 µs
  (p99 14.7 ms) with random IDs; the same 73 VM steps and about 3.3 pages
  written either way (`tests/op_index.rs`).
- **Journal clustered by sequence**, in per-period tables: events keyed by
  `seq` with one `(conversation_k, seq)` index; deliveries `WITHOUT ROWID`
  with `PRIMARY KEY (seq, recipient_k)`, so a fact's delivery rows are
  appended together.
- Fixed vocabularies are INTEGER codes in `src/codes.rs`, including
  `CAPACITY`, the one table of budget terms per command derived from what
  each path writes in connect-store's `budget.rs`.
- **No caches.** Membership and invitation writes run the conditional
  `UPDATE durable_conversations SET revision=revision+1 WHERE
  conversation_k=? AND revision=? AND tenant_k=?` first, then the record:
  two statements on every path. Only a refusal reads the row, to answer
  `NotFound`, `Forbidden` or `Stale { current }`. The only in-memory map is
  the per-tenant counts.
- No triggers, views, CHECK constraints or foreign-key enforcement. Every
  rule is a Rust check in the table's one writer module, with a counter-test
  in `tests/rules.rs`.

## Opening

```rust
let durable = Durable::open(&state_path, Config {
    owner_epoch, installation_id, id_secret, ..Config::default()
})?;
```

`owner_epoch` (a positive `u64`) identifies this process. `installation_id`
(16 bytes) and `id_secret` (32 bytes) come from the installation's private
state. All-zero values are refused and the secret stays outside SQLite.
A SHA-256 fingerprint binds these bytes to the database. Restoring
the database also requires its protected `.durable-installation` file.
A missing or foreign key cannot mint replacement IDs. An older file with
unscoped replacements is refused before migration. In ephemeral mode the
application instead leases the activation's shared memory database and
keeps its secret in memory. Opening rebuilds the counters in O(1) with
nine bound, ledger and catalog reads (`durable.open_cost()`). It rebuilds
the per-tenant counts from the closed periods' totals plus a scan of the current period
(`durable.tenant_rebuild_cost()`). File-backed writers use WAL with
`synchronous=FULL` and a separate checkpoint thread.

## Writing: one closure is one job; queued jobs share a commit

`durable.write(|tx| ...)` runs the closure on the single worker thread. The
worker drains the write jobs already queued, up to `Config::group_jobs`
(256), into one `BEGIN IMMEDIATE ... COMMIT`, with no hold timer: a lone job
commits at once. Each job in a group runs in its own SAVEPOINT; a job that
fails rolls back alone. The group commits early when its jobs bound
`Config::group_bytes` (1 MiB). If the transaction itself fails, every job of
the group fails and every counter is restored. `try_write` returns
`Error::Busy` when the queue is full.

After the checkpoint thread backfills the WAL, the writer copies the few
frames committed meanwhile, between transactions and after replying, so
its next transaction can restart the WAL (`durable.wal_restarts()`).
When checkpointing is enabled, the writer also asks SQLite to trim idle
WAL space on safe resets. Active frames and long readers can delay reuse.

The four-statement `connection.replace` budget in `tests/budgets.rs`
measures accept, finish, a direct event INSERT and a delivery INSERT.
The service binding also measures external attempts, result bytes, effect
settlement and the shared Store journal's per-row triggers. See the
[measured statements](../../docs/developer/connect-durable-schema.md#shared-store-replacement-path)
for the exact scope of each test.

## Retention: periods dropped whole

Closing a period is a **coarse retention-schedule call**, never per-request
work. It does not scan the period: the writer keeps the current period's
per-tenant accepts and deliveries in memory (undone with their job, seeded
at open by the one current-period scan the rebuild already does) and
writes them as the totals rows, so a close costs the same 8 statements and
about 510 VM steps (3 tenants) whatever the period's size. A close at
`period_rows` that fails is logged, counted in
`durable.period_close_failures()`, and retried one threshold later; writes
continue in the open period meanwhile. Close rarely (for example daily, from the service's
retention schedule) or by size. This is entry 9 of the boundary exceptions
list.

With `Config::period_rows` set, the worker closes the current journal
period right after the commit that brings it to that many rows (events
plus deliveries); no clock is involved. `durable.close_period()` closes it
explicitly. Closing it writes each
tenant's totals for the period once, records the period's bounds and opens
the next period's tables. `durable.drop_period(p)` drops the oldest closed
period's tables whole. `durable.purge_operations(..)` and
`purge_operation_range(..)` retire eligible finished operations of closed periods.
One transaction removes the old results and appends private expiry facts in
groups of at most 256. The writer retains each scoped ID, command and digest
in memory and restores the same evidence at open. Exact retries return
`Gone` and changed intents conflict. Decisions keep their original targets.
An installation with historical purges that lack this evidence fails closed.

## Counters

`durable.counters()`: `live_operations = max(op_k) - purged_total`,
`journal_events = max(seq) - dropped_seq`, `journal_deliveries = last
delivery_total - dropped_total`; one atomic load each, published after the
commit. `durable.tenant_counts(t)`: per-tenant operations and deliveries,
kept in memory, undone with their job. `tests/counters.rs` checks all of
them against COUNT(*) under random accept, finish, cancel, close-out,
rollback, out-of-order purge, period close/drop and reopen.

## Reading and waiting (no polling)

`durable.read(|r| ...)` runs after every earlier queued write committed.
A recipient catching up names its conversations:
`r.journal_after(recipient, &conversations, after, limit)` range-scans
events by `(conversation_k, seq)` and point-checks `(seq, recipient_k)`.
`durable.wait_outcome(op)` and `durable.wait_journal(recipient,
conversations, after)` are woken by the commit that satisfies them.

## Restart recovery: the runtime decides, this crate writes

The service reads `unfinished_operations()` and `unfinished_effects()`
(partial indexes), and applies the runtime's decisions with
`tx.close_operation(.., Close::Interrupted | Expired | Unknown)` and
`tx.close_effect_unknown(..)`. Interrupted is written as Failed with code
`interrupted`, Expired as Failed with code `expired`; `record.status()` maps
them back and refuses a dropped or misplaced code. The owning process
(current owner epoch, holding the handle) may also `finish` with `Expired`
when its own deadline fires, from Accepted or Committing; `finish` refuses
`Interrupted` and any handle of another epoch. There is a Cancelled
state and no cancel-requested column.

## Budgets and measurements

`Config { meter: true, .. }` puts SQLite's own statement and VM-step counts
in every `Done::cost`. `tests/budgets.rs` asserts data statements exactly
and VM steps against a ceiling for every write. `tests/pages.rs` compares
the v2 and v3 journal layouts, `tests/op_index.rs` measures the
operation-ID index at 10 million rows, and `tests/wall_time.rs` measures
release wall time. The numbers are recorded in
`.local/wait-tests/durable-v3-progress.txt`.

## Adding a table

Give it a `durable_` name, an INTEGER key, one writer module and a line in
`migrations/`. No trigger, view, CHECK, REFERENCES or JSON column. Write a
Rust check for each rule, a counter-test for each check, and a budget for
each write.
