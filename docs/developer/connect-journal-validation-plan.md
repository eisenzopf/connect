# Connect • Top-down validation plan

**December 14, 2026 · Proposed changes for review.** [Start with the 21 actions](connect-contract-master.html#actions) · [SDK transactions by method](#sdk-transactions) · [Interactive SDK routes](connect-contract-master.html#sdk) · [27 transaction groups](connect-contract-master.html#checkpoints) · [52 open findings](connect-contract-master.html#gaps) · [Checkpoint CSV](connect-journal-checkpoints.csv)

Keep the six [VoIP 3 model scopes](connect-voip3-uctp-design.html#verbs) and all 21 actions. The [shared operation protocol](connect-voip3-uctp-design.html#state-model) already separates intent, physical execution, observation and recovery. Storage changes need no new public verb. Clarify the persistence profile and the behavior of explicit close. The ephemeral test installation in [VC-D05](connect-voip3-uctp-design.html#VC-D05) has different restart guarantees from a durable installation with a Rust owner.

**Storage decision.** Rust owns live state, grants, capacity, indexes, receipts and in-flight work. SQLite persists one immutable fact batch and, only for addressed events, one batch of recipient rows. No additional writes to domain, operation, outcome, effect, quota or lookup tables. Recovery and history may read the journal. Protected bytes and secrets have their own custody and IO costs. A direct reply alone does not require a delivery row.

**Review order.** Work from the public promise to the contract, YAML v3, server and SDK. Each finding below appears at its earliest review point. Resolve that decision before accepting changes downstream. A reference is evidence of scope. Qualification requires the selected rule, actual handler, durable facts, reconstructed state and observed client behavior on the same case.

## 1. Model and public surface

| Findings | Decision before changing the frozen API |
| --- | --- |
| ALIGN-004 | Keep Conversation close distinct from Session end. Clarify [explicit close](connect-voip3-uctp-design.html#state-model) as a fenced shutdown of owned Sessions. Wait for joined release before announcing closure. Only idle expiry requires an already empty Session set. The current refusal with active children needs resolution. |
| ALIGN-013 | Retain the 25 [frozen SDK method IDs](../../contracts/sdk-gate-6-api.json#L69). Conversation close is the only model action without a mapped frozen method. Propose three typed additions for common coverage, below. No new command names or storage methods are needed. |
| ALIGN-035, ALIGN-041 | For each open envelope specify sender, recipient and supported profile. Keep signed target preparation, media callbacks, ICE and transport-specific behavior on their owning adapter or specialized handle. Prove the reachable caller on every claimed platform. |

| Proposed shared helper | Existing command and Rust precedent | Required proof |
| --- | --- | --- |
| `Conversation.close` | [conversation.close](../../crates/connect-client/src/canonical/calls.rs#L140) | A lost reply replays the original reason and receipt. `Client.close` only disconnects transport. |
| `Conversation.history` | [message.history](../../crates/connect-client/src/canonical/calls.rs#L252) | Return authorized messages and the next cursor. Distinguish historical pages from the live events subscription. |
| `Conversation.report_read` | [message.read](../../crates/connect-client/src/canonical/calls.rs#L353) | Require a stable mutation ID, current epoch and opt-in. Reject forged provider delivery and duplicate advancement. |

These are API proposals, outside the frozen 25. History and read reporting extend the existing Message actions. Review richer send variants separately. Retain reinvitation as a scoped variant of `session.invite`. Preserve the existing negotiation, role, leave, pause and resume handles. Keep operation status, cancellation and reconciliation as shared services across the model.

## 2. Contract

| Findings | Change or preserve |
| --- | --- |
| ALIGN-011, ALIGN-012, ALIGN-051 | Specify the [two-table boundary](connect-durable-schema.md) and exact replay evidence in [operations](../../contracts/connect-operations.md#L74) and [events](../../contracts/connect-events.md#L7). Replace table-specific requirements in [device replacement](../../contracts/device-replacement.md#L185) and [ICE custody](../../contracts/webrtc-ice-restart.md#L109) with equivalent immutable facts and protected references. Retain the exact request, baseline and answer under authorized recovery. Resolve the conflict before changing writers. |
| ALIGN-003, ALIGN-016, ALIGN-046 | Keep one installation cursor for order. Define retention floors, resync and original digest tombstones. Replace the [timer retry prescription](../../contracts/connect-operations.md#L144) with loss-safe event waits, reconnect recovery and actual deadlines. Prove liveness after a dropped hint. |
| ALIGN-002, ALIGN-008, ALIGN-010, ALIGN-015 | Specify the aggregate codec operation and child evidence, immediate revocation during a joined end, protected signal correlation, and transient repair versus an explicit ICE restart. A lost result cannot authorize resubmission. |
| ALIGN-014, ALIGN-042, ALIGN-044, ALIGN-049 | Separate initial invitations, reinvitations and correlated peer replies. Require the permitted [HTTP scope](../../contracts/openapi-canonical-http.json). Resolve the departure reason while preserving its cause. Specify authorized settled-decision refusal versus denial before disclosing existence. |
| ALIGN-039, ALIGN-040, ALIGN-045 | Revise the [shared SDK shape](../../contracts/sdk-gate-6-api.json) for required continuation fields, independent command-kind validation, language naming, optional capabilities, scoped decisions and raw access. Preserve the target ID and state at decision. Decide the three proposed helpers here. |

**Checkpoint rule.** Coalesce only evidence that is already available, jointly authorized and safe across a crash. An issued attempt and its observed outcome can never share a checkpoint. An earlier queue acknowledgment needs its own append if issuance depends on later evidence. Record each genuinely new uncertainty once. Never replay physical work because a reply was lost. Count a child only once when its admission is already in its parent batch. The [65 paths](connect-contract-master.html#checkpoints) distinguish commands, child operations, events, partial paths and an intentionally unbatched example. They are design cases, not measured end-to-end budgets.

| Proposed appends per decision or path | Transaction IDs from the map |
| --- | --- |
| None in all 4 groups | `read`, `history`, `notice`, `transport` |
| At most one in 10 groups | `invite`, `reply`, `member`, `message`, `receipt`, `file`, `chunk`, `identity`, `admin`, `recovery` |
| Multiple on at least one path in 13 groups | `change`, `end`, `offer`, `control`, `repair`, `select`, `replace`, `consult`, `handoff`, `room`, `decision`, `signal`, `external` |

For example, a signed offer ready for dispatch can persist its issue and addressed acceptance together, then persist the observed result and delivery. That costs 2 + 2 writes. Accepting it while still cancellable in a queue requires a later private issue record before dispatch, costing 2 + 1 + 2. Both use only journal inserts. In the [CSV](connect-journal-checkpoints.csv), sum `writes_here` within one `branch_id`. The repeated `branch_writes` value is the total. Compare alternatives separately and include each child once.

## 3. YAML

| Findings | Expected selection and counter-test |
| --- | --- |
| ALIGN-018, ALIGN-030 | An [initial empty invitation](../../contracts/openapi-canonical-http.json#L627) admits one present participant with accepted capability intent, no outbound invitation and no Active claim. The [open-solo rule](../../orchestration/connect.yaml#L8336) handles the distinct internal event `session.open:solo` and sets active. Its existence cannot prove the public invite behaves correctly. Require an accepted-only selector for the public path and trace actual dispatch. Verify readiness per participant and race cancellation with acceptance. |
| ALIGN-007, ALIGN-019 | Require the correlated applied witness before successful control or movement settlement. Trace all consultation, return, role transfer and preparation variants. Inject refusal, a stale generation, withdrawal and unknown outcomes. Check the retained leg and absence of a second cut. |

Keep [YAML v3](../../orchestration/connect.yaml) as the sole executable transition authority. The review manifest records expected outcomes, representative rule IDs and counterexamples. It cannot select transitions. Test the rule actually selected at each real entry point. A composite action, a read or physical packet flow can have no separate mutation row.

## 4. Server

| Findings | Implementation order and exit condition |
| --- | --- |
| ALIGN-038, ALIGN-048, ALIGN-052, ALIGN-029 | Establish one scoped original namespace, versioned subject dispatch, complete phase fold and authorized delivery reader first. Recover across eviction, restart, mixed subjects and incomplete batches. Refuse serving on unknown versions or lost evidence. |
| ALIGN-009, ALIGN-020, ALIGN-027, ALIGN-050 | Move grant epochs and capacity reservations to Rust. Authorize at admission, permit at most one fresh precommit check, fence revocations immediately and restore held capacity before admitting work. Prove no live policy or quota SELECTs. |
| ALIGN-001, ALIGN-005, ALIGN-006, ALIGN-028 | Migrate cancellation receipts, private ICE, immutable decision links, assistants and telephone custody. Reconcile an uncertain physical attempt from the original rather than redialing. Preserve current denial and joined cleanup. |
| ALIGN-017, ALIGN-021, ALIGN-022, ALIGN-023, ALIGN-043 | Migrate lifecycle, membership, original display names, frozen recipients and monotone receipts. Test blocked close without polling, epoch changes and private replay. |
| ALIGN-024, ALIGN-025, ALIGN-026, ALIGN-036 | Move byte staging outside SQLite, bind publish to digest and generation, and journal task, record and policy results. Trace remaining library writers and readers before deleting old tables, triggers and tests. |

## 5. SDK

### SDK transactions

The [frozen SDK contract, revision 5](../../contracts/sdk-gate-6-api.json#L69) defines 25 shared methods. Follow a method ID to its Rust, Node, browser and Python source references and server route. Follow a transaction group to its Rust owner and proposed journal checkpoints. The TypeScript column shows the contract target. A source reference alone cannot establish runtime support.

<!-- sdk-transactions:start -->

**25 methods map to 16 primary transaction groups.** 22 require a logical operation ID. The remaining calls are `conversation.snapshot`, `operation.status`, `events`.

| Frozen method ID | TypeScript target | UCTP command | Primary group | Awaited result |
| --- | --- | --- | --- | --- |
| [`conversation.create`](connect-contract-master.html#route=conversation.create) | `Client.conversations.create` | `conversation.create` | [`room`](connect-contract-master.html#review=room) | `Operation<Conversation>` |
| [`message.private`](connect-contract-master.html#route=message.private) | `Conversation.send` | `message.send` | [`message`](connect-contract-master.html#review=message) | `Operation<MessageAcceptance>` |
| [`conversation.snapshot`](connect-contract-master.html#route=conversation.snapshot) | `Conversation.refresh` | `conversation.get` | [`read`](connect-contract-master.html#review=read) | `ConversationSnapshot` |
| [`participant.add`](connect-contract-master.html#route=participant.add) | `Conversation.participants.add` | `conversation.participant.add` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` |
| [`participant.update`](connect-contract-master.html#route=participant.update) | `Participant.update` | `conversation.participant.update` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` |
| [`participant.remove`](connect-contract-master.html#route=participant.remove) | `Participant.remove` | `conversation.participant.remove` | [`member`](connect-contract-master.html#review=member) | `Operation<Participant>` |
| [`session.invite`](connect-contract-master.html#route=session.invite) | `Conversation.sessions.invite` | `session.invite` | [`invite`](connect-contract-master.html#review=invite) | `Operation<Session>` |
| [`session.accept`](connect-contract-master.html#route=session.accept) | `Session.accept` | `session.accept` | [`reply`](connect-contract-master.html#review=reply) | `Operation<Session>` |
| [`session.reject`](connect-contract-master.html#route=session.reject) | `Session.reject` | `session.reject` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` |
| [`session.cancel`](connect-contract-master.html#route=session.cancel) | `Session.cancelInvitation` | `session.cancel` | [`reply`](connect-contract-master.html#review=reply) | `Operation<SessionDecision>` |
| [`session.consult`](connect-contract-master.html#route=session.consult) | `Session.consult` | `session.consult` | [`consult`](connect-contract-master.html#review=consult) | `Operation<ConsultationResult>` |
| [`session.consult.return`](connect-contract-master.html#route=session.consult.return) | `ConsultationOperation.returnToRetained` | `session.consult.return` | [`consult`](connect-contract-master.html#review=consult) | `Operation<Session>` |
| [`session.handoff`](connect-contract-master.html#route=session.handoff) | `Session.handoff` | `session.handoff` | [`handoff`](connect-contract-master.html#review=handoff) | `Operation<HandoffResult>` |
| [`session.update`](connect-contract-master.html#route=session.update) | `Session.update` | `session.update` | [`change`](connect-contract-master.html#review=change) | `Operation<Session>` |
| [`session.end`](connect-contract-master.html#route=session.end) | `Session.end` | `session.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Session>` |
| [`connection.offer`](connect-contract-master.html#route=connection.offer) | `Session.connections.offer` | `connection.offer` | [`offer`](connect-contract-master.html#review=offer) | `Operation<Connection>` |
| [`connection.update`](connect-contract-master.html#route=connection.update) | `Connection.update` | `connection.update` | [`control`](connect-contract-master.html#review=control) | `Operation<ConnectionUpdateReceipt>` |
| [`connection.replace`](connect-contract-master.html#route=connection.replace) | `Connection.replaceDevice` | `connection.replace` | [`replace`](connect-contract-master.html#review=replace) | `Operation<MoveResult>` |
| [`connection.end`](connect-contract-master.html#route=connection.end) | `Connection.end` | `connection.end` | [`end`](connect-contract-master.html#review=end) | `Operation<Connection>` |
| [`stream.subscribe`](connect-contract-master.html#route=stream.subscribe) | `Connection.streams.subscribe` | `stream.subscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` |
| [`stream.unsubscribe`](connect-contract-master.html#route=stream.unsubscribe) | `Connection.streams.unsubscribe` | `stream.unsubscribe` | [`select`](connect-contract-master.html#review=select) | `Operation<StreamSelectionReceipt>` |
| [`operation.status`](connect-contract-master.html#route=operation.status) | `Operation.status` | `operation.get` | [`read`](connect-contract-master.html#review=read) | `OperationSnapshot` |
| [`operation.cancel`](connect-contract-master.html#route=operation.cancel) | `Operation.cancel` | `operation.cancel` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` |
| [`operation.reconcile`](connect-contract-master.html#route=operation.reconcile) | `Operation.reconcile` | `operation.reconcile` | [`decision`](connect-contract-master.html#review=decision) | `Operation<DecisionReceipt>` |
| [`events`](connect-contract-master.html#route=events) | `Conversation.events` | `conversation.subscribe` | [`history`](connect-contract-master.html#review=history) | `EventStream` |

<!-- sdk-transactions:end -->

**How to read the mapping**

- `Conversation.events` subscribes to events via `conversation.subscribe`. The proposed `Conversation.history` would page messages via `message.history`. Neither the subscription nor `Conversation.refresh` reports a read receipt.
- `Session.inviteParticipants` [reuses the invite command](../../contracts/sdk-gate-6-api.json#L469) for an existing Session. The proposed `Conversation.close` is distinct from `Client.close`, which closes a transport.
- `connection.update` maps primarily to `control`. Its chart also covers `select`, `repair` and `signal` where the negotiated profile permits them. [Browser ICE restart](../../contracts/sdk-gate-6-api.json#L478) is a specialized repair path. Verify the actual selector and adapter for each operation.
- Review [SDK declarations and specialized calls](connect-contract-master.html#bindings) for additional entry points, including `Conversation.receipts`, `AdministrativeClient.provision` and local accessors. The frozen list alone cannot prove coverage of these surfaces.

### Transaction groups without a dedicated frozen method

These 11 groups complete the 27-group review. Each link leads to its own sources, proposed journal behavior and open questions. Check the indicated entry point before proposing a new public method.

| Group | Entry point or owner to verify |
| --- | --- |
| [`repair`](connect-contract-master.html#review=repair) | Browser `restartIce` and the transport adapter for candidate exchange. |
| [`receipt`](connect-contract-master.html#review=receipt) | `Conversation.receipts` [reads delivery observations](../../crates/connect-client/src/sdk/receipts.rs#L47). Trace `message.delivered` and `message.read` separately. |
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
| ALIGN-031, ALIGN-032, ALIGN-033 | Rebind the deleted-module verifier, choose authoritative reference generators and restore current writer inventories. Preserve original assertions and historical scope. |
| ALIGN-034, ALIGN-037 | Bind each positive and counterexample case to a real test. Show actual v3 rule selection, SDK result or refusal, Rust state and journal trace in both directions. Compare before and after restart. Obtain two independent reviews for critical changes. Preserve original gate and failure IDs. |

### Validation commands

Run from the integration checkout. The first commands check mapping integrity and induced faults. The last two should remain red while qualification or schema discrepancies are open.

```sh
python3 -B scripts/check-orchestration-verification.py
python3 -B scripts/check-orchestration-contract-audit.py
python3 -B scripts/check-runtime-contract-audit.py
python3 -B scripts/check-contract-master.py --self-test
python3 -B scripts/check-contract-master.py --strict
python3 -B scripts/probe-contract-alignment.py
```

Use the Gate 6 verification Python for the schema probe. A reviewed change to the model, contracts, v3 or checkpoint schedule requires a deliberate update to the [expected links and source signatures](connect-action-expectations.json). Regeneration with `--write` cannot approve those changes. Keep the [orchestration ledger](connect-orchestration-state-machine-plan.json) authoritative for test bindings. Of 126 planned positive and counterexample cases, 121 currently lack a binding. A binding alone does not demonstrate a passing behavior.

The ledger records a digest of the review manifest. It pins the canonical VoIP 3 design, all 168 tracked contract files, the 21 action routes, v3 chart, transaction descriptions and checkpoint budgets. For a deliberate change, review the diff from the earliest affected layer, follow its dependent cases in both directions, then update the manifest and ledger digest together. The strict check reports the current open findings. Each resolution needs reviewed evidence and a corresponding change to the finding and its checks. A clean regeneration cannot close one.

Measure writes per checkpoint and total SQL per request, with reads, affected rows, controls, trigger invocations and bodies, VM steps, elapsed time, recipient and Session counts. Exercise replay, revocation, interrupted effects and lost acknowledgments at each boundary. The design ceiling applies to every append including trigger writes. Structural checks do not run the product or lift the matrix hold.
