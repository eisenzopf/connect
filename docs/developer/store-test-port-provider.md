# Provider dispatch and retention tests moved to the Session and journal owners

These 13 `connect-store` library tests cover code that commit ef7281a2c changed
when it removed polling. On 41a79d466, 11 failed because their setup or reads
used SQL tables the product no longer serves. The two retention tests already
passed; `store-test-port-b.md` records their port.

Results are from a Claude cloud sandbox (x86-64 Linux). They have not run on the
owner's Mac or the ARM VM.

## Product fault found and fixed

`Store::admit_provider_reconciliation` refused every status check with
`unsupported-connector-operation`. It looked for the connector's manifest in
the SQL table `connector_manifests`, but with a Session owner mounted
`register_connector_manifest` records the manifest in the owner's journal. Only
a manifest left in SQL by a prior installation was found. So
`Worker::reconcile` in `connect-server/src/providers.rs`, which registers the
manifest and then asks for admission, could not learn the outcome of an
uncertain send. The check now reads the owner's index, as `require_operation`
already did. Four of the tests below fail without the fix.

By reading, only server tests call `Worker::reconcile`; no other server code
does. Those server tests were not run here.

## Decisions

"Ported" keeps the behaviour under test. Every changed expectation is listed.

| Test | Decision | Changed setup or expectation |
| --- | --- | --- |
| `provider_dispatch::tests::current_source_changes_between_claim_and_dispatch_deny_without_admission` | ported | The job's state is read from the owner. The refusal now names which change was admitted. |
| `provider_dispatch::tests::dispatch_deadline_is_bounded_by_the_original_credential_expiry` | ported | The sender uses a real two-second credential instead of an edited SQL row. |
| `provider_dispatch::tests::recovery_distinguishes_unadmitted_local_claims_from_possible_effects_and_restored_pending` | ported, expectation changed | Recovery of a restored copy returns 0, not 1: it settles only claimed jobs. The queued job stays `pending` until the copy tries to claim it. That claim returns nothing and leaves it `uncertain` and never admitted. The end state is as before. |
| `provider_dispatch::tests::admitted_custody_and_queued_route_order_survive_backup_without_a_second_creation` | ported, expectation changed | Recovery returns 1, not 2, for the same reason. The second job now waits as `pending` behind the uncertain first one. The test then settles the first and checks that the copy still cannot send the second. "One admitted" is now checked per job. |
| `provider_dispatch::tests::restored_provider_recovery_drains_1030_conversations_in_bounded_exact_batches` | ported | Only jobs a prior installation left in SQL use these batches, so all 1,030 are written before the owner is mounted. Before, one came from a live send. Expectations unchanged. |
| `provider_dispatch::tests::context_revalidation_is_watermark_bounded_and_does_not_export_changed_session_metadata` | split | The message half stays, and now also checks the selected text. The Session half moved to `connect-service`, because only the Session owner there writes Session facts: `session_runtime::ending::tests::session_history::a_claimed_provider_request_keeps_the_session_state_it_selected`. It also checks that the next claim does select the end. |
| `provider_reconciliation::tests::reconciliation_is_read_only_exact_current_and_cannot_be_forwarded_into_creation` | product fault fixed | Test unchanged. |
| `provider_reconciliation::tests::status_custody_blocks_actual_source_retirement_until_transport_releases_it` | product fault fixed | Test unchanged. |
| `provider_reconciliation::tests::status_transport_retains_retired_runtime_kernel_ownership_until_cleanup` | product fault fixed | Added: retiring the owner cancels `ended()`, the wake that replaced polling. |
| `provider_reconciliation::tests::status_deadline_uses_original_source_credential_expiry_without_changing_the_attempt` | product fault fixed, ported | The sender uses a real three-second credential. |
| `transitions::provider_sessions::tests::fresh_provider_dispatch_caps_original_attempt_by_shortened_current_credential` | ported | The mounted grant's expiry is moved by the test-support fixture, because no command moves one. |
| `events::tests::runtime_history_retention_prunes_with_conversation_reader_held` | already ported | Added: the time each sweep returns for the next one. |
| `events::tests::runtime_history_retention_reuses_pages_across_one_hour_boundaries` | already ported | Unchanged. |

`provider_dispatch::tests::retired_worker_keeps_pending_authority_until_last_transport_clone_and_does_not_adopt`
already passed. It now also checks that retiring the worker cancels `ended()`.

## What makes each test fail

Each row is one break, switched on in a scratch build. With all breaks off, the
same binary passes.

| Test | Break |
| --- | --- |
| `current_source_changes...` | Dispatch admitted despite a revoked credential, a disabled route or a removed member (three breaks, each named by its own message); a rejected claim recorded as `uncertain`. |
| `dispatch_deadline...` | The sender's expiry left out of the deadline. |
| `recovery_distinguishes...` | Recovery treats an admitted claim as never sent, or an unadmitted one as possibly sent; a claim ignores that the job came from another installation. |
| `admitted_custody...` | A claim ignores the other installation, the unresolved first send, or the send in progress on the route. |
| `restored_provider_recovery...` | The 64-conversation limit removed; the file identity ignored; read authority taken instead of write. |
| `context_revalidation...` | The selection is rebuilt without its watermark. |
| `reconciliation_is_read_only...` | The permit allows an effect; the connector name is not compared. |
| `status_custody...` | The identity scopes are not held, so the revoke succeeds. |
| `status_deadline...` | The sender's expiry left out of the deadline. |
| `status_transport...` | The retired owner still counts as current; the permit does not hold the owner; retiring does not cancel `ended()`. |
| `fresh_provider_dispatch_caps...` | The original expiry is kept. |
| `runtime_history_retention_prunes...` | Rows a task needs are not protected; the scan position is not saved; the cutoff is off by a second; a full page asks for no next sweep; the next sweep ignores the minimum age. |
| `runtime_history_retention_reuses...` | The cutoff is off by a second. |
| `retired_worker_keeps...` | Retiring the worker does not cancel `ended()`. |
| `a_claimed_provider_request_keeps...` (`connect-service`) | The selection is rebuilt without its watermark, so the later end is read and the unchanged request is refused. |

Not proved by a break: the last refusal in `status_custody...` (`unauthorized`
after the revoke), and in `runtime_history_retention_reuses...` the refusal
while a reader is open and the page-reuse bound.
