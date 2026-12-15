# Connect • Top-down validation plan

[Runtime and journal edit plan](connect-runtime-edit-plan.html) · **December 14, 2026 · Approved design and implementation checkpoints.** [Master validation index](connect-top-down-validation.html) · [Start with the 21 actions](connect-contract-master.html#actions) · [SDK transactions by method](#sdk-transactions) · [Interactive SDK routes](connect-contract-master.html#sdk) · [27 transaction groups](connect-contract-master.html#checkpoints) · [53 tracked findings](connect-contract-master.html#gaps) · [Checkpoint CSV](connect-journal-checkpoints.csv)

The six [VoIP 3 scopes](connect-voip3-uctp-design.html#verbs) and 21 actions are unchanged. The approved [production runtime](connect-voip3-uctp-design.html#VC-D05) owns live state in Rust. The ephemeral test profile has no restart guarantee. The [operations contract](../../contracts/connect-operations.md#L166), [YAML v3](../../orchestration/connect.yaml) and [SDK revision 6](../../contracts/sdk-gate-6-api.json#L69) now carry the decisions below.

**Current verification.** All 28 SDK methods have Rust, Node, browser and Python source links. The 249 chart rows include 230 current selectors and 19 historical rules. Six of 53 findings have source corrections. The other 47 remain open. Read the [service results](#service-verification) before treating any implementation as qualified. Production work still includes independent cancellation identity, explicit close with active children, ordered event replay and eliminating live SQL dependencies.

**Storage decision.** Rust owns live state, grants, capacity, indexes, receipts and in-flight work. SQLite persists one immutable fact batch and, only for addressed events, one batch of recipient rows. No additional writes to domain, operation, outcome, effect, quota or lookup tables. Recovery and history may read the journal. Protected bytes and secrets have their own custody and IO costs. A direct reply alone does not require a delivery row.

**Review order.** Work from the public promise to the contract, YAML v3, server and SDK. Each finding below appears at its earliest review point. Resolve that decision before accepting changes downstream. A reference is evidence of scope. Qualification requires the selected rule, actual handler, durable facts, reconstructed state and observed client behavior on the same case.

## 1. Model and public surface

| Findings | Approved direction and remaining proof |
| --- | --- |
| ALIGN-004 | [Explicit close](connect-voip3-uctp-design.html#state-model) fences new work and joins owned Sessions before closure. Only idle expiry requires an empty set at admission. The server still refuses active children. Bind the new close selectors to the owner and verify restart during release. |
| ALIGN-013 | Verify the three new shared methods through the normal server and all four SDK bindings. Retain the 25 original method IDs and their command mappings. |
| ALIGN-035, ALIGN-041 | For each open envelope specify sender, recipient and supported profile. Keep signed target preparation, media callbacks, ICE and transport-specific behavior on their owning adapter or specialized handle. Prove the reachable caller on every claimed platform. |

| Approved shared helper | Existing command and Rust precedent | Required proof |
| --- | --- | --- |
| `Conversation.close` | [conversation.close](../../crates/connect-client/src/canonical/calls.rs#L140) | A lost reply replays the original reason and receipt. `Client.close` only disconnects transport. |
| `Conversation.history` | [message.history](../../crates/connect-client/src/canonical/calls.rs#L252) | Return authorized messages and the next cursor. Distinguish historical pages from the live events subscription. |
| `Conversation.report_read` | [message.read](../../crates/connect-client/src/canonical/calls.rs#L353) | Require a stable mutation ID, current epoch and opt-in. Reject forged provider delivery and duplicate advancement. |

History and read reporting extend the existing Message actions. Reinvitation is a scoped variant of `session.invite`. Preserve the negotiation, role, leave, pause and resume handles. Operation status, cancellation and reconciliation are shared services across the model.

## 2. Contract

| Findings | Change or preserve |
| --- | --- |
| ALIGN-011, ALIGN-012, ALIGN-051 | Enforce the [two-table boundary](connect-durable-schema.md) and [operation replay requirements](../../contracts/connect-operations.md#L166). The [device](../../contracts/device-replacement.md#L185) and [ICE](../../contracts/webrtc-ice-restart.md#L109) profiles now require immutable evidence and protected references. Prove recovery of the exact request, baseline and answer under current authority. |
| ALIGN-003, ALIGN-016, ALIGN-046 | Use the [installation cursor](../../contracts/connect-events.md#L7), retention floors, resync and original digest tombstones. Bind [loss-safe waits](../../contracts/connect-operations.md#L157), reconnect recovery and actual deadlines. Prove progress after a dropped hint. |
| ALIGN-002, ALIGN-008, ALIGN-010, ALIGN-015 | Specify the aggregate codec operation and child evidence, immediate revocation during a joined end, protected signal correlation, and transient repair versus an explicit ICE restart. A lost result cannot authorize resubmission. |
| ALIGN-014, ALIGN-042, ALIGN-044, ALIGN-049 | Preserve [HTTP request and reply scopes](../../contracts/openapi-canonical-http.json) and all five departure causes. Verify initial invitations, reinvitations, peer replies and authorized settled-decision refusal without disclosing existence to denied callers. |
| ALIGN-039, ALIGN-040, ALIGN-045 | Prove the [revision 6 declaration](../../contracts/sdk-gate-6-api.json) in each binding. Verify required continuation fields, independent command-kind validation, language naming, optional capabilities, scoped decisions and raw access. Preserve the target ID and state at decision. |

**Checkpoint rule.** Coalesce only evidence that is already available, jointly authorized and safe across a crash. An issued attempt and its observed outcome can never share a checkpoint. An earlier queue acknowledgment needs its own append if issuance depends on later evidence. Record each genuinely new uncertainty once. Never replay physical work because a reply was lost. Count a child only once when its admission is already in its parent batch. The [65 paths](connect-contract-master.html#checkpoints) distinguish commands, child operations, events, partial paths and an intentionally unbatched example. They are design cases, not measured end-to-end budgets.

| Approved append budget by decision or path | Transaction IDs from the map |
| --- | --- |
| None in all 4 groups | `read`, `history`, `notice`, `transport` |
| At most one in 10 groups | `invite`, `reply`, `member`, `message`, `receipt`, `file`, `chunk`, `identity`, `admin`, `recovery` |
| Multiple on at least one path in 13 groups | `change`, `end`, `offer`, `control`, `repair`, `select`, `replace`, `consult`, `handoff`, `room`, `decision`, `signal`, `external` |

For example, a signed offer ready for dispatch can persist its issue and addressed acceptance together, then persist the observed result and delivery. That costs 2 + 2 writes. Accepting it while still cancellable in a queue requires a later private issue record before dispatch, costing 2 + 1 + 2. Both use only journal inserts. In the [CSV](connect-journal-checkpoints.csv), sum `writes_here` within one `branch_id`. The repeated `branch_writes` value is the total. Compare alternatives separately and include each child once.

## 3. YAML

| Findings | Expected selection and counter-test |
| --- | --- |
| ALIGN-018, ALIGN-030 | The [empty initial invitation](../../contracts/openapi-canonical-http.json#L638) selects [ORCH-INVITE/solo](../../orchestration/connect.yaml#L9327) in the Rust owner. The issuer is present with accepted intent. No target receives an invitation. Require public readiness before activation. The legacy open-solo selector is excluded. Verify normal server dispatch and race cancellation with acceptance. |
| ALIGN-007, ALIGN-019 | Require the correlated applied witness before successful control or movement settlement. Trace all consultation, return, role transfer and preparation variants. Inject refusal, a stale generation, withdrawal and unknown outcomes. Check the retained leg and absence of a second cut. |

Keep [YAML v3](../../orchestration/connect.yaml) as the sole executable transition authority. The review manifest records expected outcomes, representative rule IDs and counterexamples. It cannot select transitions. Test the rule actually selected at each real entry point. A composite action, a read or physical packet flow can have no separate mutation row.

## 4. Server

| Findings | Implementation order and exit condition |
| --- | --- |
| ALIGN-053 | The [fresh installation](connect-contract-master.html#review=recovery) writer passes its startup regression. Keep upgrade, stale-epoch denial and recovery checks with the original view semantics. |
| ALIGN-038, ALIGN-048, ALIGN-052, ALIGN-029 | Establish one scoped original namespace, versioned subject dispatch, complete phase fold and authorized delivery reader first. Recover across eviction, restart, mixed subjects and incomplete batches. Refuse serving on unknown versions or lost evidence. |
| ALIGN-009, ALIGN-020, ALIGN-027, ALIGN-050 | Move grant epochs and capacity reservations to Rust. Authorize at admission, permit at most one fresh precommit check, fence revocations immediately and restore held capacity before admitting work. Prove no live policy or quota SELECTs. |
| ALIGN-001, ALIGN-005, ALIGN-006, ALIGN-028 | Migrate cancellation receipts, private ICE, immutable decision links, assistants and telephone custody. Reconcile an uncertain physical attempt from the original rather than redialing. Preserve current denial and joined cleanup. |
| ALIGN-017, ALIGN-021, ALIGN-022, ALIGN-023, ALIGN-043 | Migrate lifecycle, membership, original display names, frozen recipients and monotone receipts. Test blocked close without polling, epoch changes and private replay. |
| ALIGN-024, ALIGN-025, ALIGN-026, ALIGN-036 | Move byte staging outside SQLite, bind publish to digest and generation, and journal task, record and policy results. Trace remaining library writers and readers before deleting old tables, triggers and tests. |

## 5. SDK

### SDK transactions

The [frozen SDK contract, revision 6](../../contracts/sdk-gate-6-api.json#L69) defines 28 shared methods. Each links to Rust, Node, browser and Python implementations. Follow a transaction group to its Rust owner and proposed journal checkpoints. A route can include alternative transports and a later retry or observation. Count only the path actually taken when measuring cost.

<!-- sdk-transactions:start -->

**28 methods map to 17 primary transaction groups.** 24 require a logical operation ID. The remaining calls are `conversation.snapshot`, `operation.status`, `events`, `message.history`.

| Frozen method ID | TypeScript target | UCTP command | Primary group | Awaited result | Coverage |
| --- | --- | --- | --- | --- | --- |
| [`conversation.create`](connect-contract-master.html#route=conversation.create) | `Client.conversations.create` | `conversation.create` | [`room`](connect-contract-master.html#review=room) | `Operation<Conversation>` | Shared sources |
| [`message.private`](connect-contract-master.html#route=message.private) | `Conversation.send` | `message.send` | [`message`](connect-contract-master.html#review=message) | `Operation<MessageAcceptance>` | Shared sources |
| [`conversation.snapshot`](connect-contract-master.html#route=conversation.snapshot) | `Conversation.refresh` | `conversation.get` | [`read`](connect-contract-master.html#review=read) | `ConversationSnapshot` | Shared sources |
| [`participant.add`](connect-contract-master.html#route=participant.add) | `Conversation.participants.add` | `conversation.participant.add` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`participant.update`](connect-contract-master.html#route=participant.update) | `Participant.update` | `conversation.participant.update` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`participant.remove`](connect-contract-master.html#route=participant.remove) | `Participant.remove` | `conversation.participant.remove` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` | Shared sources |
| [`session.invite`](connect-contract-master.html#route=session.invite) | `Conversation.sessions.invite` | `session.invite` | [`invite`](connect-contract-master.html#review=invite) | `Operation<Session>` | Shared sources |
| [`session.accept`](connect-contract-master.html#route=session.accept) | `Session.accept` | `session.accept` | [`reply`](connect-contract-master.html#review=reply) | `Operation<Session>` | Shared sources |
| [`session.reject`](connect-contract-master.html#route=session.reject) | `Session.reject` | `session.reject` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` | Shared sources |
| [`session.cancel`](connect-contract-master.html#route=session.cancel) | `Session.cancelInvitation` | `session.cancel` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` | Shared sources |
| [`session.consult`](connect-contract-master.html#route=session.consult) | `Session.consult` | `session.consult` | [`consult`](connect-contract-master.html#review=consult) | `Operation<ConsultationResult>` | Shared sources |
| [`session.consult.return`](connect-contract-master.html#route=session.consult.return) | `ConsultationOperation.returnToRetained` | `session.consult.return` | [`consult`](connect-contract-master.html#review=consult) | `Operation<Session>` | Shared sources |
| [`session.handoff`](connect-contract-master.html#route=session.handoff) | `Session.handoff` | `session.handoff` | [`handoff`](connect-contract-master.html#review=handoff) | `Operation<HandoffResult>` | Shared sources |
| [`session.update`](connect-contract-master.html#route=session.update) | `Session.update` | `session.update` | [`change`](connect-contract-master.html#review=change) | `Operation<Session>` | Shared sources |
| [`session.end`](connect-contract-master.html#route=session.end) | `Session.end` | `session.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Session>` | Shared sources |
| [`connection.offer`](connect-contract-master.html#route=connection.offer) | `Session.connections.offer` | `connection.offer` | [`offer`](connect-contract-master.html#review=offer) | `Operation<Connection>` | Shared sources |
| [`connection.update`](connect-contract-master.html#route=connection.update) | `Connection.update` | `connection.update` | [`control`](connect-contract-master.html#review=control) | `Operation<ConnectionUpdateReceipt>` | Shared sources |
| [`connection.replace`](connect-contract-master.html#route=connection.replace) | `Connection.replaceDevice` | `connection.replace` | [`replace`](connect-contract-master.html#review=replace) | `Operation<MoveResult>` | Shared sources |
| [`connection.end`](connect-contract-master.html#route=connection.end) | `Connection.end` | `connection.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Connection>` | Shared sources |
| [`stream.subscribe`](connect-contract-master.html#route=stream.subscribe) | `Connection.streams.subscribe` | `stream.subscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` | Shared sources |
| [`stream.unsubscribe`](connect-contract-master.html#route=stream.unsubscribe) | `Connection.streams.unsubscribe` | `stream.unsubscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` | Shared sources |
| [`operation.status`](connect-contract-master.html#route=operation.status) | `Operation.status` | `operation.get` | [`read`](connect-contract-master.html#review=read) | `OperationSnapshot` | Shared sources |
| [`operation.cancel`](connect-contract-master.html#route=operation.cancel) | `Operation.cancel` | `operation.cancel` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` | Shared sources |
| [`operation.reconcile`](connect-contract-master.html#route=operation.reconcile) | `Operation.reconcile` | `operation.reconcile` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` | Shared sources |
| [`events`](connect-contract-master.html#route=events) | `Conversation.events` | `conversation.subscribe` | [`history`](connect-contract-master.html#review=history) | `EventStream` | Shared sources |
| [`conversation.close`](connect-contract-master.html#route=conversation.close) | `Conversation.close` | `conversation.close` | [`room`](connect-contract-master.html#review=room) | `Operation<Conversation>` | Shared sources |
| [`message.history`](connect-contract-master.html#route=message.history) | `Conversation.history` | `message.history` | [`history`](connect-contract-master.html#review=history) | `CanonicalHistoryPage` | Shared sources |
| [`message.read`](connect-contract-master.html#route=message.read) | `Conversation.reportRead` | `message.read` | [`receipt`](connect-contract-master.html#review=receipt) | `Operation<ReceiptAcknowledgement>` | Shared sources |

<!-- sdk-transactions:end -->

**How to read the mapping**

- `Conversation.events` subscribes to events via `conversation.subscribe`. The `Conversation.history` contract pages messages via `message.history`. Neither the subscription nor `Conversation.refresh` reports a read receipt.
- `Session.inviteParticipants` [reuses the invite command](../../contracts/sdk-gate-6-api.json#L560) for an existing Session. The `Conversation.close` contract is distinct from `Client.close`, which closes a transport.
- `connection.update` maps primarily to `control`. Its chart also covers `select`, `repair` and `signal` where the negotiated profile permits them. [Browser ICE restart](../../contracts/sdk-gate-6-api.json#L569) is a specialized repair path. Verify the actual selector and adapter for each operation.
- Review [SDK declarations and specialized calls](connect-contract-master.html#bindings) for additional entry points, including [`Conversation.receipts`](../../crates/connect-client/src/sdk/receipts.rs#L47) for observations, `AdministrativeClient.provision` and local accessors. The frozen list alone cannot prove coverage of these surfaces.

### Transaction groups without a dedicated frozen method

These 10 groups complete the 27-group review. Each link leads to its own sources, proposed journal behavior and open questions. Check the indicated entry point before proposing a new public method.

| Group | Entry point or owner to verify |
| --- | --- |
| [`repair`](connect-contract-master.html#review=repair) | Browser `restartIce` and the transport adapter for candidate exchange. |
| [`file`](connect-contract-master.html#review=file) | HTTP artifact operations begin, finish or delete a file. |
| [`chunk`](connect-contract-master.html#review=chunk) | HTTP upload handlers accept bytes for a staged artifact. |
| [`signal`](connect-contract-master.html#review=signal) | Native signaling, `dtmf.send` and negotiated connection controls. |
| [`notice`](connect-contract-master.html#review=notice) | Server notifications and SDK event or media consumers. |
| [`identity`](connect-contract-master.html#review=identity) | Trusted provisioning, enrollment and delegation handlers. |
| [`transport`](connect-contract-master.html#review=transport) | Client connection, authentication and protocol service messages. |
| [`external`](connect-contract-master.html#review=external) | Assistant and telephone adapters, provider work and webhooks. |
| [`admin`](connect-contract-master.html#review=admin) | Policy, task and record operations through their service or HTTP endpoints. |
| [`recovery`](connect-contract-master.html#review=recovery) | Check that server startup and recovery workers can reconstruct state from journal facts. |

### SDK acceptance

| Findings | Exit condition |
| --- | --- |
| ALIGN-047 | Validate browser restore with independent result-kind provenance. Refuse altered references before network IO. Round-trip every approved handle, reply, error, status, replay and recovery case across the applicable Rust, Node, browser and Python paths. Compare against the approved contract before updating package proofs. |

## 6. Evidence

| Findings | Exit condition |
| --- | --- |
| ALIGN-031, ALIGN-032, ALIGN-033 | The SDK source verifier now follows the Rust owner. Conversation, membership and event generators now preserve the family overlay. Update writer inventories. Preserve original assertions and historical scope. |
| ALIGN-034, ALIGN-037 | Bind each positive and counterexample case to a real test. Show actual v3 rule selection, SDK result or refusal, Rust state and journal trace in both directions. Compare before and after restart. Obtain two independent reviews for critical changes. Preserve original gate and failure IDs. |

### Service verification

**December 14 · Runtime edit plan.** The [ordered edits](connect-runtime-edit-plan.html#order) cover 27 transactions, 65 checkpoint paths and twelve concrete replacements for periodic waits. Check the [event contract](../../contracts/connect-operations.md#L157) before changing a timer. The 81 proposed tests are additions to the design review. They do not bind a CO-R case.

**Focused results on the Mac with D2 build storage.** Fresh schema 156 startup passed. Both [decision journal tests](../../crates/connect-store/tests/decision_journal.rs) passed for active and terminal cancellation. A target link is written at insertion and the installed immutability trigger rejects relinking in an isolated copy. A direct unauthorized update is also denied on the original database. Operation and effect tables still receive writes. The two-write limit per append still needs verification across the full request. Five Rust client conversation tests, 751 Node and browser checks and 82 Python checks passed in their respective runs. The signed and HTTP public server still require combined evidence.

**Expanded service check.** The next run passed 61 of 63. The grouped withdrawal fixture skipped publication of the accepted revision. The retained-original fixture skipped seeding the main Session from the catalog on reopen. The [withdrawal fixture](../../crates/connect-service/src/session_runtime/membership_journal/races.rs) now goes through the grouped writer. The [reopen fixture](../../crates/connect-service/src/session_runtime/membership_journal/tests/retained_original.rs) uses the startup catalog and retains exact receipt equality. Rerun pending.

```sh
cargo test --locked --offline -p connect-store --test durable_startup --test decision_journal -- --test-threads=1
cargo test --locked --offline -p connect-client --lib -- --test-threads=1 canonical::tests::sdk_worker::conversation:: sdk::conversation_commands::
cargo test --locked --offline -p connect-service --lib -- --test-threads=1 control_precommit session_runtime::replace_submit::tests session_runtime::durable_keys::tests session_runtime::offer_journal::tests:: session_runtime::membership_journal::tests session_runtime::membership_journal::races conversation_close session_runtime::membership_journal::delivery::lifecycle::reconcile final_observation_guard settled_session_decisions_require_current_http_target_access
```

**December 14 follow-up.** The [fresh Store regression](../../crates/connect-store/tests/durable_startup.rs#L82) passes with the [real writer](../../crates/connect-durable/src/schema.rs#L71). A clean install creates the final media column without reparsing the visibility view during a rename. Existing installations keep their upgrade path. The grouped writer, journal, membership staging, control and close suites passed 33 focused cases on the Mac. In the first expanded service run, 34 of 40 passed. Six offer and lifetime fixtures still entered without their Session host. The [shared writer fixture](../../crates/connect-service/src/session_runtime/offer_journal/tests.rs#L52) now admits real membership. Repeat those cases and the new recovery tests before qualification.

**SDK checks.** Focused runs passed 82 Rust, 733 Node and browser, and 80 Python cases. Fifteen browser admission unit checks also passed. Four saved continuation fixtures survived an independent Node, Python and browser round trip. The public close path still needs a complete roster, durable child joins, verified replay and final audience delivery.

**Original failures.** On December 14, the focused service run passed 12 of 24 tests and failed 12. Serial execution of the same binary produced the same failures. This run covered the receipt change before the final historical selector exclusions. The orchestration and Session runtime suites checked those exclusions separately.

| What ran | Result and evidence |
| --- | --- |
| Replacement receipt and admission | 12 passed. The [receipt check](../../crates/connect-service/src/session_runtime/replace_submit_tests.rs#L186) verifies target ID, observed state, disposition, scope and refusal when cancellation was never registered. Independent durable replay after the target changes remains open. |
| Offer and control | 11 failed during [snapshot setup](../../crates/connect-service/src/session_runtime/durable_open.rs#L332). The [fixture](../../crates/connect-service/src/session_runtime/offer_journal/tests.rs#L41) asks for a snapshot before loading [current membership](../../crates/connect-store/src/audience.rs#L50). Start the real host with its shared writer and repeat the original signed and HTTP assertions. |
| Offline identity provisioning | 1 failed at [key provisioning](../../crates/connect-service/src/session_runtime/replace_submit_tests.rs#L523). A separate [direct open check](../../crates/connect-service/src/session_runtime/durable_keys.rs#L71) reproduced the storage failure before key assignment. Neither changing the fixture disk nor serial execution eliminated the failures. |

**Original fresh database control.** The writer opened an empty file. Opening a fresh Store at schema 155 failed with and without the transition callback. Bundled SQLite 3.46.0 reparses `visible_journal` during the [migration 012 rename](../../crates/connect-durable/migrations/012_media_reservation.sql#L4). [Durable open](../../crates/connect-durable/src/worker_open.rs#L127) runs migrations before callback registration. An isolated DDL replay failed first on `connect_session_source_v1` and then on `connect_session_original_v1`. Registering both names with their [actual arities](../../crates/connect-store/src/runtime_membership/journal_audience.rs#L14) let the DDL parse without invoking either function. That control only checked parsing. The real writer must preserve current audience checks.

Reproduce the service checks on isolated Mac fixtures after dependency preparation. The second command adds the direct open diagnostic outside the 24-test run.

```sh
cargo test --offline --locked -p connect-service --lib -- --test-threads=1 session_runtime::replace_submit::tests session_runtime::offer_journal::tests::dispatch session_runtime::offer_journal::tests::controls
cargo test --offline --locked -p connect-service --lib -- --exact session_runtime::durable_keys::tests::keys_are_assigned_once_and_carried_by_the_credential_binding
```

### Validation commands

Run from the integration checkout. The first commands check mapping integrity and induced faults. The alignment probe must pass. Strict qualification still rejects unresolved implementation and test obligations.

```sh
python3 -B scripts/check-orchestration-verification.py
python3 -B scripts/check-orchestration-contract-audit.py
python3 -B scripts/check-runtime-contract-audit.py
python3 -B scripts/check-contract-master.py --self-test
python3 -B scripts/check-top-down-validation.py --self-test
python3 -B scripts/check-runtime-edit-plan.py --self-test
python3 -B scripts/check-top-down-validation.py --strict
python3 -B scripts/probe-contract-alignment.py
```

Use the Gate 6 verification Python for the schema probe. A reviewed change to the model, contracts, v3 or checkpoint schedule requires a deliberate update to the [expected links and source signatures](connect-action-expectations.json). Regeneration with `--write` cannot approve those changes. Keep the [orchestration ledger](connect-orchestration-state-machine-plan.json) authoritative for test bindings. Of 126 planned positive and counterexample cases, 121 currently lack a binding. A binding alone does not demonstrate a passing behavior.

The ledger records a digest of the review manifest. It pins the canonical VoIP 3 design, all 168 tracked contract files, the 21 action routes, v3 chart, transaction descriptions and checkpoint budgets. For a deliberate change, review the diff from the earliest affected layer, follow its dependent cases in both directions, then update the manifest and ledger digest together. The strict check reports the current open findings. Each resolution needs reviewed evidence and a corresponding change to the finding and its checks. A clean regeneration cannot close one.

Measure writes per checkpoint and total SQL per request, with reads, affected rows, controls, trigger invocations and bodies, VM steps, elapsed time, recipient and Session counts. Exercise replay, revocation, interrupted effects and lost acknowledgments at each boundary. The design ceiling applies to every append including trigger writes. Structural checks do not run the product or lift the matrix hold.
