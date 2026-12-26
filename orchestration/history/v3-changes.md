# Orchestration model V3 change record

V3 (`orchestration/connect.yaml`, SHA-256 `185d3e1ecdd5b3218fc3f3a38d7508cc6fa43a21496f52bd4dc89283d0df2d9b`) is built from the frozen V2 release (`orchestration/history/v2.yaml`, SHA-256 `d38e47dfc192402c0e6dd1967f225089ad3a07c33ba3737f2a274f588e34fa55`). It changes and removes nothing in V2: the 145 V2 transitions are the first 145 V3 transitions, unchanged and in order; every V2 event, guard, effect, fact and wire binding is byte-for-byte equal; every V2 region keeps its initial state, scope and state list as a prefix. `crates/connect-orchestration/tests/native_handoff_model_versions.rs` and `scripts/check-orchestration-model.py` check this.

Rule sources: the owner's December 13, 2026 rulings on the session runtime inventory. Approved into the chart: D1–D14 (D7 corrected: only operations that end Unknown are re-held at restart; Interrupted is the durable finish failed/interrupted). The owner also approved the C2 offer reservation, temporary (non-durable) moves and handoffs, the recorded (durable) consultation and the linked handoff, and ruled that `session.cancel-committed` falls under D14. Rejected, chart unchanged: D15 (the rejoin grace rows stay), D16 (presence stays tied to connections). D17 dropped (dead code). Inventory rows (M, G, C, H, L, V, B, K, R) are the runtime transitions the inventory listed as missing in the chart. Code references are to `crates/connect-session-runtime/src` at the inventoried revision.

The chart format has no note field on transitions (unknown fields are rejected), so the rule reference for each row is kept here.

## Approved rules that replace a V2 rule for the same input

The existing connect-service path (`orchestration_owner`, `canonical_handoff`) and the reviewed scenarios drive the V2 rows below through the generated model. Changing those rows would change that path, so the V2 row stays and the approved V3 rule uses its own input name. `orchestration/superseded-v2-rows.json` (SHA-256 `8d29c58fdb7ade85d199744993865f48cc9c37caa86c75a1b3fd9c3cfcc81758`, pinned by `crates/connect-orchestration/tests/v3_runtime_rules.rs`) lists these V2 rows by ID, each under an approved rule (D1–D14, C2, ALIGN-004 or ALIGN-018) with either the V3 rows that replace it or a `refused` reason. Runtime transition groups (`Model::runtime_group`, `Model::decide_runtime`) and the generated typed step functions exclude them. Every listed row stays in V3, because release 3 reads V1 and V2 originals: a listed row may be removed (with any event, guard or effect only removed rows used) only in a release whose catalog entry reads neither. Removing or changing any other V2 row is always rejected by the superset checks.

| D-id | V2 row kept for the existing path | V3 row stating the approved rule |
| --- | --- | --- |
| D1 | ORCH-OPERATION/cancel (pending → cancelled at once); ORCH-OPERATION/cancel-after-submit (pending → uncertain); ORCH-OPERATION/cancel-uncertain (reconcile) | ORCH-OPERATION/cancel-requested, cancel-requested-submitted, cancel-confirmed, abort-unknown; ORCH-REPLACE/move.cancel-reserving, move.cancel-preparing. A cancel of an uncertain operation or of a move whose cut started has no V3 row and is refused. |
| D2 | ORCH-OPERATION/effect-deadline (→ uncertain) | ORCH-OPERATION/deadline-expire, deadline-abort, expiry-confirmed, restart-expired |
| D9 | ORCH-REPLACE/definite-no-cut (→ incumbent) | ORCH-REPLACE/cut-unpublished (→ preparing) |
| D7 corrected (Unknown is terminal) | ORCH-OPERATION/unknown (pending → uncertain on an Unknown completion) | ORCH-OPERATION/unknown-terminal (pending → unknown, terminal record written) |
| D10 (no-drain case only) | none: ORCH-NOTIFY/after-cut stays a runtime row for drain-negotiated moves and is not superseded | ORCH-NOTIFY/after-cut-no-drain (→ successor) for moves that negotiate no drain |
| D11 | ORCH-REPLACE/cancel-reserving-move.target-withdrawn, cancel-reserving-move.prepare-deadline (inspect reservation) | ORCH-REPLACE/reservation-withdrawn, reservation-expired (settle at once, no inspect) |
| D12 | ORCH-REPLACE/withdraw-during-cut (→ uncertain, reconcile) | ORCH-REPLACE/withdraw-during-cut-deferred, cut-unpublished-withdrawn, ORCH-NOTIFY/after-cut-revoked |
| C2 (owner approved) | ORCH-CONNECTION-PREPARE/connection.offer (absent → preparing, adapter at once) | ORCH-CONNECTION-PREPARE/offer-reserve, offer-reserved |

`ORCH-OPERATION/operation.reconcile` is also listed in `superseded-v2-rows.json`, under D7 with a `refused` reason (boundary entry 13): in the runtime, reconciliation is a read, not a transition. ORCH-OPERATION/cancel-uncertain is listed under D1 with a `refused` reason. With it and the rows above excluded, no runtime row reaches `Operation.effect` `uncertain`.

D3, D4, D5, D6, D7, D8, D13 and D14 add rows on new inputs or from new states; no V2 row states a different rule for those inputs.

## Explicit settlement of accepted moves

The first V3 chart is frozen in [v3-initial.yaml](v3-initial.yaml) at SHA-256 `72bd0ef495451e6244c0efb14ec160dbd624d83c7d2d7fd581eaa7ecdc3be44e`. Its native handoff originals remain readable. Startup and new writes require the exact active digest. The correction appends three rows without changing any earlier input or effect. The matching three V2 rows remain available to the existing service path. The new inputs below apply only after preparation started. A refused durable reservation still reaches `ORCH-REPLACE/abort-reserve` and never settles an unaccepted original.

`executor.releaseOriginalReservation` releases custody. Only `journal.settleOriginal` requests a terminal receipt. The tests in `crates/connect-session-runtime/tests/model.rs` check each disposition and the refusal path independently.

The [preparation release](v3-preparation.yaml) at SHA-256 `d1acc79b476c51636960a5486930052dab0bb3d75d9f0e372a101a66db3b3aa1` remains readable for original handoffs. The reconciliation release appends the server's existing reconciliation rule from [Connect operations](../../contracts/connect-operations.md) and [atomic subscriptions](../../contracts/atomic-media-subscriptions.md). A scene wake permits the server to check committed intent. It grants no new selector and creates no new wire command. This addition changes no existing transition or authority requirement.

## December 14 public commands and settlement

The [reconciliation release](v3-reconciliation.yaml), SHA-256 `366a0ee7d68f44550aa78d0c4ef6156589a6c285ce44177d5002e5f75c48de7b`, remains readable for original handoffs. The new reader preserves its first 234 rows verbatim. Of 256 total rows, 237 can be selected by the compiled runtime. Eighteen V2 rows and one earlier V3 row are excluded. The manifest also keeps the five historical invite and close selectors out of the service interpreter. Tests in [journal_paths.rs](../../crates/connect-orchestration/tests/support/journal_paths.rs) exercise the normalized inputs, invalid witnesses, negative outcomes and forbidden redispatch.

| Finding | New selectors and obligations | Binding boundary |
| --- | --- | --- |
| ALIGN-018, ALIGN-030 | `ORCH-INVITE/first-addressed` and `ORCH-INVITE/additional-accepted` require `hasInvitees`. `ORCH-INVITE/solo` requires `soloIssuerOnly` and emits only `journal.acceptSoloIntent`. The staged `negotiating` state represents accepted intent without Active. A later start requires a matching public readiness observation for every accepted Participant and a committed witness. | [Typed input](../../crates/connect-orchestration/src/typed/invitation.rs) derives both target facts from one validated roster. The [membership owner](../../crates/connect-session-runtime/src/membership/lifecycle/invitations.rs) accepts the solo result. Reject generic `session.invite` and the activating `session.open:solo` at dispatch. |
| ALIGN-004 | `ORCH-CLOSE/empty` and `ORCH-CLOSE/idle-empty` use `ownedSetEmpty`. `ORCH-CLOSE/accept-owned` requires `ownedSetNonempty` and enters `admittingClose` with `journal.reserveClose`. `admission-refused` returns to open on definite refusal. `admitted-owned` enters `joining`, fences the scope and orders child shutdown. Only `children-joined` with `ownedSetJoined` and applied evidence may request `journal.close`. `settle` still requires the original final witness. | The owner must resolve the child set at admission and fence conflicting changes through settlement. A blocked join cannot emit closure. Historical generic close and idle events cannot dispatch. The [Store](../../crates/connect-store/src/sessions.rs) still refuses live children pending the durable close coordinator. |
| ALIGN-007 | `ORCH-STREAM-INTENT/unresolved` and `ORCH-RENEGOTIATE/unresolved` request reconciliation of a potentially submitted effect. The original stays open. `ORCH-SIGNAL/quality-applied` requires the original custody, applied witness and binding. `quality-refused` requires positive nonapplication. `quality-unresolved` requests reconciliation only. A terminal Unknown is a separate operation disposition. | The [control owner](../../crates/connect-session-runtime/src/connection/control.rs) checks the applied quality selector. The [service](../../crates/connect-service/src/canonical_native_streams/control.rs) still needs precommit enforcement and unsuccessful outcome bindings. |
| ALIGN-019 | `ORCH-RETURN/refused` requires correlated definite nonapplication. The retained consultation stays private. An unknown return still inspects the original attempt and a stale handoff cannot publish. | The chart test covers refusal, uncertainty, failed preparation, stale evidence and one successful linked cut. A normal adapter and SDK trace remains required. |

## Every V3 change

| # | Kind | Id | Before (V2) | After (V3) | D-id or inventory row | Code reference |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | state | `Operation.effect.cancelling` | (absent) | state `cancelling` appended | D1 | crates/connect-session-runtime/src/connection/mod.rs:414-422, :680-698 (Aborting(Cancelled)) |
| 2 | state | `Operation.effect.expiring` | (absent) | state `expiring` appended | D2 | crates/connect-session-runtime/src/connection/mod.rs:426-441 (Aborting(Expired)) |
| 3 | state | `Operation.effect.unknown` | (absent) | state `unknown` appended: the terminal Unknown finish. Only V3 rows enter it; no row leaves it (the D7 re-hold changes `Capacity.hold` only) | D1, D2, D7 corrected | crates/connect-session-runtime/src/recovery.rs:441-464 (OperationPhase::Unknown left as is, re-held) |
| 4 | state | `Connection.transport.declared` | (absent) | state `declared` appended | inventory C1 | crates/connect-session-runtime/src/connection/mod.rs:251 (Preparing, no offer) |
| 5 | state | `Connection.transport.reserving` | (absent) | state `reserving` appended | C2 (owner approved), inventory C3 | crates/connect-session-runtime/src/connection/mod.rs:309-367 (OfferPhase::Reserving) |
| 6 | state | `Session.consultation.reserving` | (absent) | state `reserving` appended | inventory H1/H3 | crates/connect-session-runtime/src/handoff.rs:627, :671 (ConsultPhase::Reserving) |
| 7 | state | `Session.consultation.committing` | (absent) | state `committing` appended | inventory H13 | crates/connect-session-runtime/src/handoff.rs:922-939 (ConsultPhase::Committing) |
| 8 | state | `Session.consultation.abandoned` | (absent) | state `abandoned` appended | inventory H4/H5 | crates/connect-session-runtime/src/handoff.rs:672, :694 (abandoned reservation awaiting the writer) |
| 9 | state | `Participant.appearance.removed` | (absent) | state `removed` appended | inventory L12 | crates/connect-session-runtime/src/membership/lifecycle.rs:804 (PresenceState::Removed) |
| 10 | region | `Capacity.hold` | (absent) | states ['absent', 'held', 'inFlight', 'unknown', 'live'], initial `absent`, scope OperationId/capacity holder | inventory K1-K7, D7, D8 | crates/connect-session-runtime/src/capacity.rs:58-133, :347-600 |
| 11 | region | `Binding.lease` | (absent) | states ['absent', 'bound'], initial `absent`, scope Subject/holder/binding epoch | inventory B1-B5 | crates/connect-session-runtime/src/binding.rs:126-286 |
| 12 | region | `Session.permit` | (absent) | states ['absent', 'permitted', 'withdrawn'], initial `absent`, scope SessionId/ParticipantId/permit epoch | inventory G1, G3 | crates/connect-session-runtime/src/session.rs:404-444, :1699 |
| 13 | fact | `possibleSubmission` | (absent) | bool | D1, D2, inventory R3/R4 | - |
| 14 | fact | `epoch` | (absent) | u64 | inventory H27, B2, G3, L12 | - |
| 15 | fact | `leaseDeadline` | (absent) | u64 | inventory B1/B2/B5 | - |
| 16 | fact | `leaseTimer` | (absent) | token | inventory B5 | - |
| 17 | fact | `credentialCurrent` | (absent) | bool | inventory B1/B2 | - |
| 18 | guard | `possibleSubmission` | (absent) | true(fact.possibleSubmission) | D1, D2, inventory R3/R4 | - |
| 19 | guard | `effectInTime` | (absent) | lt(event.now, fact.effectDeadline) | D6, inventory C2/R1 | - |
| 20 | guard | `newerEpoch` | (absent) | lt(fact.epoch, event.epoch) | inventory H27, B2, G3, L12 | - |
| 21 | guard | `leaseInTime` | (absent) | lt(event.now, fact.leaseDeadline) | inventory B1/B2 | - |
| 22 | guard | `leaseExpired` | (absent) | ge(event.now, fact.leaseDeadline) | inventory B5 | - |
| 23 | guard | `leaseTimerMatches` | (absent) | eq(event.timer, fact.leaseTimer) | inventory B5 | - |
| 24 | guard | `credentialCurrent` | (absent) | true(fact.credentialCurrent) | inventory B1/B2 | - |
| 25 | effect | `adapter.abortOriginal` | (absent) | Abort the bound adapter attempt of the original. The adapter reports NotApplied (refused or released) or Unknown; the original finishes only on that report. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | D1, D2 | crates/connect-session-runtime/src/connection/mod.rs:680-698 (abandon -> Abort) |
| 26 | effect | `journal.finishOriginalOperation` | (absent) | Write the original's terminal record once: cancelled, failed with code expired or interrupted, or unknown. Idempotent replay returns the original durable result. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | D1, D2, D6 | crates/connect-session-runtime/src/connection/mod.rs:368, :572-628 (Durable::Finished); recovery.rs:407-536 (OperationDecision) |
| 27 | effect | `journal.closeOriginalAttempt` | (absent) | Close a dead-epoch effect attempt as unknown (external reach) or failed with code runtime-interrupted (in-process reach). original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory R4 | crates/connect-session-runtime/src/recovery.rs:483-497 (EffectDecision) |
| 28 | effect | `journal.settleOriginal` | (absent) | Settle the original move or consultation receipt with a terminal outcome without a published cut (Cancelled, Expired, Revoked, Refused) or as RevokedAtCut. Terminal receipts never change again. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | D3, D11, D13 | crates/connect-session-runtime/src/session.rs:1668-1677 (Settle); handoff.rs:1026-1063 |
| 29 | effect | `journal.reserveOriginalOffer` | (absent) | Record the accepted offer original durably before any adapter work. The ordered writer reports committed or refused. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | C2 (owner approved), inventory C3 | crates/connect-session-runtime/src/connection/mod.rs:309-367 (Durable::Accepted) |
| 30 | effect | `journal.reserveConsultation` | (absent) | Record the consultation intent and its reservation durably before preparing the private leg. The ordered writer reports committed or never committed. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory H1/H3 | crates/connect-session-runtime/src/handoff.rs:627-672 (RecordIntent(Consult)) |
| 31 | effect | `journal.recordConsultEnded` | (absent) | Append ContextEnded for a consultation ended by a party's revocation. The consult receipt stays Applied. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | D4, D5 | crates/connect-session-runtime/src/handoff.rs:1446-1518 (end_context) |
| 32 | effect | `journal.recordRemoved` | (absent) | Record that a participant's Session appearance was removed by revocation. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory L12 | crates/connect-session-runtime/src/membership/lifecycle.rs:804-832 (Intent(ParticipantRemoved)) |
| 33 | effect | `notify.remoteAlone` | (absent) | Tell the application that the remote party is alone after the agent's revocation. Application notice, not durable; the application decides what happens next. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | D5, D3 | crates/connect-session-runtime/src/handoff.rs:295-302, :1504-1511 (RemoteAlone) |
| 34 | effect | `authority.fenceBindingHolders` | (absent) | Fence every holder of the revoked or expired credential binding before the revocation is visible. Each holder's region receives its own fence input. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory B4/B5 | crates/connect-session-runtime/src/binding.rs:205-286 (Fence per holder, MemberNotice) |
| 35 | effect | `executor.armLeaseTimer` | (absent) | Arm or rearm the binding lease deadline. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory B1/B2 | crates/connect-session-runtime/src/binding.rs:126-190 (rearm) |
| 36 | effect | `authority.withdrawSessionPermit` | (absent) | Withdraw a participant's Session send or receive permit by direction and fence the affected routes. original effect identity and Applied(witness), NotApplied(reason), or Unknown(custody), returned to scheduled control owner | inventory G3 | crates/connect-session-runtime/src/session.rs:1699-1786 (withdraw) |
| 37 | event | `operation.cancel-request` | (absent) | fields custody | see transitions | - |
| 38 | event | `operation.cancel-request:submitted` | (absent) | fields custody | see transitions | - |
| 39 | event | `effect-deadline:expire` | (absent) | fields custody, timer, now | see transitions | - |
| 40 | event | `effect-deadline:abort` | (absent) | fields custody, timer, now | see transitions | - |
| 41 | event | `operation.restart:interrupted` | (absent) | fields custody, now | see transitions | - |
| 42 | event | `operation.restart:expired` | (absent) | fields custody, now | see transitions | - |
| 43 | event | `operation.restart:unknown` | (absent) | fields custody | see transitions | - |
| 44 | event | `effect.restart:unknown` | (absent) | fields custody | see transitions | - |
| 45 | event | `effect-completion:unknown-terminal` | (absent) | fields custody | see transitions | - |
| 46 | event | `effect.restart:lost-with-process` | (absent) | fields custody | see transitions | - |
| 47 | event | `capacity.admit` | (absent) | fields none | see transitions | - |
| 48 | event | `capacity.admit-native` | (absent) | fields none | see transitions | - |
| 49 | event | `capacity.uncertain` | (absent) | fields custody | see transitions | - |
| 50 | event | `capacity.cancel-requested` | (absent) | fields custody | see transitions | - |
| 51 | event | `capacity.live` | (absent) | fields custody | see transitions | - |
| 52 | event | `capacity.advance` | (absent) | fields custody | see transitions | - |
| 53 | event | `capacity.release` | (absent) | fields custody | see transitions | - |
| 54 | event | `move.cancel` | (absent) | fields custody | see transitions | - |
| 55 | event | `move.reservation-withdrawn` | (absent) | fields custody, binding | see transitions | - |
| 56 | event | `move.reservation-expired` | (absent) | fields custody, timer, now | see transitions | - |
| 57 | event | `move.cut-withdrawal-deferred` | (absent) | fields custody, binding | see transitions | - |
| 58 | event | `move.cut-unpublished` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 59 | event | `move.cut-unpublished:withdrawn` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 60 | event | `physical-publication:no-drain` | (absent) | fields custody, appliedWitness, binding | see transitions | - |
| 61 | event | `physical-publication:revoked` | (absent) | fields custody, appliedWitness, binding | see transitions | - |
| 62 | event | `move.session-ended` | (absent) | fields custody | see transitions | - |
| 63 | event | `connection.replace:ephemeral` | (absent) | fields revision, now | temporary moves (owner approved) | - |
| 64 | event | `session.handoff:ephemeral` | (absent) | fields revision, now | temporary moves (owner approved) | - |
| 65 | event | `session.handoff:linked` | (absent) | fields revision, now | linked handoff (owner approved) | - |
| 66 | event | `session.handoff:linked-ephemeral` | (absent) | fields revision, now | temporary moves (owner approved) | - |
| 67 | event | `session.consult:durable` | (absent) | fields revision | recorded consultation (owner approved) | - |
| 68 | event | `consult.reserved` | (absent) | fields custody, appliedWitness | see transitions | - |
| 69 | event | `consult.reservation-absent` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 70 | event | `consult.prepare-deadline` | (absent) | fields custody, timer, now | see transitions | - |
| 71 | event | `consult.cancel` | (absent) | fields custody | see transitions | - |
| 72 | event | `consult.connection-ended` | (absent) | fields custody, binding | see transitions | - |
| 73 | event | `consult.party-fenced` | (absent) | fields custody, binding | see transitions | - |
| 74 | event | `consult.withdrawn` | (absent) | fields custody, epoch | see transitions | - |
| 75 | event | `consult.remote-fenced` | (absent) | fields custody, binding | see transitions | - |
| 76 | event | `consult.consultant-fenced` | (absent) | fields custody, binding | see transitions | - |
| 77 | event | `consult.agent-fenced` | (absent) | fields custody, binding | see transitions | - |
| 78 | event | `consult.handoff-published` | (absent) | fields custody, appliedWitness | see transitions | - |
| 79 | event | `consult.handoff-unpublished` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 80 | event | `consult.handoff-unpublished:consultant-fenced` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 81 | event | `consult.handoff-unpublished:agent-fenced` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 82 | event | `consult.handoff-revoked-at-cut` | (absent) | fields custody, appliedWitness, binding | see transitions | - |
| 83 | event | `consult.handoff-revoked-at-cut:remote-live` | (absent) | fields custody, appliedWitness, binding | see transitions | - |
| 84 | event | `session.open:solo` | (absent) | fields revision | see transitions | - |
| 85 | event | `session.all-rejected` | (absent) | fields custody | see transitions | - |
| 86 | event | `session.cancel-committed` | (absent) | fields custody, appliedWitness | D14 (owner ruling: session.cancel-committed falls under D14) | - |
| 87 | event | `session.participant-revoked` | (absent) | fields custody, epoch | see transitions | - |
| 88 | event | `membership.identity-revoked` | (absent) | fields custody, binding | see transitions | - |
| 89 | event | `binding.bind` | (absent) | fields now | see transitions | - |
| 90 | event | `binding.refresh` | (absent) | fields epoch, now | see transitions | - |
| 91 | event | `binding.release` | (absent) | fields binding | see transitions | - |
| 92 | event | `binding.revoke` | (absent) | fields binding | see transitions | - |
| 93 | event | `binding.lease-expiry` | (absent) | fields timer, now | see transitions | - |
| 94 | event | `session.permit` | (absent) | fields revision, epoch | see transitions | - |
| 95 | event | `session.permit-withdrawn` | (absent) | fields epoch | see transitions | - |
| 96 | event | `connection.prepare` | (absent) | fields binding, revision | see transitions | - |
| 97 | event | `connection.offer:reserve` | (absent) | fields revision, now | see transitions | - |
| 98 | event | `connection.offer-reserved` | (absent) | fields custody, appliedWitness | see transitions | - |
| 99 | event | `connection.offer-reserve-refused` | (absent) | fields custody, definitelyNotApplied | see transitions | - |
| 100 | transition | `ORCH-OPERATION/cancel-requested` | ORCH-OPERATION/cancel (pending -> cancelled at once) kept for the old path | on `operation.cancel-request` from {"Operation.effect": ["pending"]} [currentAuthority, correlated, noSubmission] -> {"Operation.effect": "cancelling"}; emit [] | D1 (C6) | crates/connect-session-runtime/src/connection/mod.rs:414-422, :680-687 |
| 101 | transition | `ORCH-OPERATION/cancel-requested-submitted` | ORCH-OPERATION/cancel-after-submit (pending -> uncertain) kept for the old path | on `operation.cancel-request:submitted` from {"Operation.effect": ["pending"]} [currentAuthority, correlated, possibleSubmission] -> {"Operation.effect": "cancelling"}; emit ['adapter.abortOriginal'] | D1 (C7) | crates/connect-session-runtime/src/connection/mod.rs:414-422, :689-698 |
| 102 | transition | `ORCH-OPERATION/deadline-expire` | ORCH-OPERATION/effect-deadline (-> uncertain) kept for the old path | on `effect-deadline:expire` from {"Operation.effect": ["pending"]} [correlated, effectTimerMatches, effectExpired, noSubmission] -> {"Operation.effect": "expiring"}; emit [] | D2 (C8) | crates/connect-session-runtime/src/connection/mod.rs:426-441 |
| 103 | transition | `ORCH-OPERATION/deadline-abort` | ORCH-OPERATION/effect-deadline (-> uncertain) kept for the old path | on `effect-deadline:abort` from {"Operation.effect": ["pending"]} [correlated, effectTimerMatches, effectExpired, possibleSubmission] -> {"Operation.effect": "expiring"}; emit ['adapter.abortOriginal'] | D2 (C8, attempt bound) | crates/connect-session-runtime/src/connection/mod.rs:426-441, :689-698 |
| 104 | transition | `ORCH-OPERATION/cancel-confirmed` | (none) | on `effect-completion:not-applied` from {"Operation.effect": ["cancelling"]} [correlated, notApplied] -> {"Operation.effect": "cancelled"}; emit ['journal.finishOriginalOperation'] | D1 (C14, C16) | crates/connect-session-runtime/src/connection/mod.rs:572-584, :613-626 |
| 105 | transition | `ORCH-OPERATION/expiry-confirmed` | (none) | on `effect-completion:not-applied` from {"Operation.effect": ["expiring"]} [correlated, notApplied] -> {"Operation.effect": "failed"}; emit ['journal.finishOriginalOperation'] | D2 (C14, C16; failed/expired) | crates/connect-session-runtime/src/connection/mod.rs:572-584, :613-626; types.rs:177-178 |
| 106 | transition | `ORCH-OPERATION/abort-unknown` | (none) | on `effect-completion:unknown` from {"Operation.effect": ["cancelling", "expiring"]} [correlated] -> {"Operation.effect": "unknown"}; emit ['journal.finishOriginalOperation'] | D1, D2 (C15) | crates/connect-session-runtime/src/connection/mod.rs:586-611 |
| 107 | transition | `ORCH-OPERATION/unknown-terminal` | ORCH-OPERATION/unknown (pending -> uncertain) kept for the old path | on `effect-completion:unknown-terminal` from {"Operation.effect": ["pending"]} [correlated] -> {"Operation.effect": "unknown"}; emit ['journal.finishOriginalOperation'] | D1, D2 (terminal Unknown: an Unknown completion finishes the original) | crates/connect-session-runtime/src/connection/mod.rs:572-628 (Durable::Finished) |
| 108 | transition | `ORCH-OPERATION/restart-interrupted` | (none) | on `operation.restart:interrupted` from {"Operation.effect": ["pending", "cancelling", "expiring"]} [correlated, noSubmission, effectInTime] -> {"Operation.effect": "failed"}; emit ['journal.finishOriginalOperation'] | D6 (R1; failed/interrupted, no re-hold per corrected D7; in-memory cancel forgotten per D8) | crates/connect-session-runtime/src/recovery.rs:407-470, :512-533 |
| 109 | transition | `ORCH-OPERATION/restart-expired` | (none) | on `operation.restart:expired` from {"Operation.effect": ["pending", "cancelling", "expiring"]} [correlated, noSubmission, effectExpired] -> {"Operation.effect": "failed"}; emit ['journal.finishOriginalOperation'] | D2, D6 (R2; failed/expired, holds nothing) | crates/connect-session-runtime/src/recovery.rs:526-527, :330 |
| 110 | transition | `ORCH-OPERATION/restart-unknown` | (none) | on `operation.restart:unknown` from {"Operation.effect": ["pending", "cancelling", "expiring"], "Capacity.hold": ["absent"]} [correlated, possibleSubmission] -> {"Operation.effect": "unknown", "Capacity.hold": "unknown"}; emit ['journal.finishOriginalOperation'] | D7 corrected (R3 + R5/K2: only Unknown is re-held, no budget check); D8 | crates/connect-session-runtime/src/recovery.rs:452-464, :512-523; capacity.rs:110-133, :451-469 |
| 111 | transition | `ORCH-OPERATION/restart-unknown-kept` | (none) | on `operation.restart:unknown` from {"Operation.effect": ["uncertain", "unknown"], "Capacity.hold": ["absent"]} [correlated] -> {"Operation.effect": "unknown", "Capacity.hold": "unknown"}; emit [] | D7 corrected (R5: an operation already Unknown stays Unknown and is re-held) | crates/connect-session-runtime/src/recovery.rs:441-464, :517-518 |
| 112 | transition | `ORCH-OPERATION/restart-effect-unknown` | (none) | on `effect.restart:unknown` from {"Operation.effect": ["pending"]} [correlated, possibleSubmission] -> no state change; emit ['journal.closeOriginalAttempt'] | inventory R4 (Submitting, external reach) | crates/connect-session-runtime/src/recovery.rs:483-484 |
| 113 | transition | `ORCH-OPERATION/restart-effect-lost` | (none) | on `effect.restart:lost-with-process` from {"Operation.effect": ["pending"]} [correlated, noSubmission] -> {"Operation.effect": "failed"}; emit ['journal.closeOriginalAttempt'] | inventory R4 (Submitting, in-process reach: failed runtime-interrupted) | crates/connect-session-runtime/src/recovery.rs:485, :226-228 |
| 114 | transition | `ORCH-OPERATION/capacity-admit` | (none) | on `capacity.admit` from {"Capacity.hold": ["absent"]} [finiteCapacity] -> {"Capacity.hold": "held"}; emit [] | inventory K1 (stream and other kinds) | crates/connect-session-runtime/src/capacity.rs:370-450, :474-491 |
| 115 | transition | `ORCH-OPERATION/capacity-admit-native` | (none) | on `capacity.admit-native` from {"Capacity.hold": ["absent"]} [finiteCapacity] -> {"Capacity.hold": "inFlight"}; emit [] | inventory K1 (native offer) | crates/connect-session-runtime/src/capacity.rs:135-145, :347-368 |
| 116 | transition | `ORCH-OPERATION/capacity-uncertain` | (none) | on `capacity.uncertain` from {"Capacity.hold": ["inFlight"]} [correlated] -> {"Capacity.hold": "unknown"}; emit [] | inventory K3 | crates/connect-session-runtime/src/capacity.rs:522-541 |
| 117 | transition | `ORCH-OPERATION/capacity-cancel-requested` | (none) | on `capacity.cancel-requested` from {"Capacity.hold": ["held", "inFlight", "unknown"]} [correlated] -> no state change; emit [] | inventory K4, D8 (in-memory flag only, never durable) | crates/connect-session-runtime/src/capacity.rs:543-561 |
| 118 | transition | `ORCH-OPERATION/capacity-live` | (none) | on `capacity.live` from {"Capacity.hold": ["inFlight", "unknown"]} [correlated] -> {"Capacity.hold": "live"}; emit [] | inventory K5 | crates/connect-session-runtime/src/capacity.rs:565-577 |
| 119 | transition | `ORCH-OPERATION/capacity-advance` | (none) | on `capacity.advance` from {"Capacity.hold": ["held"]} [correlated] -> no state change; emit [] | inventory K6 (stream stage, never backwards) | crates/connect-session-runtime/src/capacity.rs:579-593 |
| 120 | transition | `ORCH-OPERATION/capacity-release` | (none) | on `capacity.release` from {"Capacity.hold": ["held", "inFlight", "unknown", "live"]} [correlated] -> {"Capacity.hold": "absent"}; emit [] | inventory K7 | crates/connect-session-runtime/src/capacity.rs:595-600 |
| 121 | transition | `ORCH-REPLACE/move.cancel-reserving` | (none) | on `move.cancel` from {"Connection.selection": ["reserving"]} [currentAuthority, correlated] -> {"Connection.selection": "cancellingReservation"}; emit ['journal.settleOriginal'] | D1 (M21; cancel after the cut has started has no row and is refused, M22) | crates/connect-session-runtime/src/session.rs:1635-1639, :1668-1676 |
| 122 | transition | `ORCH-REPLACE/move.cancel-preparing` | (none) | on `move.cancel` from {"Connection.selection": ["preparing"], "Operation.notice": ["reserved"]} [currentAuthority, correlated] -> {"Connection.selection": "incumbent", "Operation.notice": "absent"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | D1 (M21) | crates/connect-session-runtime/src/session.rs:1635-1639, :1668-1677 |
| 123 | transition | `ORCH-REPLACE/reservation-withdrawn` | ORCH-REPLACE/cancel-reserving-move.target-withdrawn (inspect) kept for the old path | on `move.reservation-withdrawn` from {"Connection.selection": ["reserving"]} [correlated, currentBinding] -> {"Connection.selection": "cancellingReservation"}; emit ['journal.settleOriginal'] | D11 (M23; late reservation released by ORCH-REPLACE/late-reservation, refusal by abort-reserve) | crates/connect-session-runtime/src/session.rs:1737, :857, :1668-1676 |
| 124 | transition | `ORCH-REPLACE/reservation-expired` | ORCH-REPLACE/cancel-reserving-move.prepare-deadline (inspect) kept for the old path | on `move.reservation-expired` from {"Connection.selection": ["reserving"]} [correlated, prepareTimerMatches, prepareExpired] -> {"Connection.selection": "cancellingReservation"}; emit ['journal.settleOriginal'] | D11 (M19) | crates/connect-session-runtime/src/session.rs:1619-1623, :1668-1676 |
| 125 | transition | `ORCH-REPLACE/withdraw-during-cut-deferred` | ORCH-REPLACE/withdraw-during-cut (-> uncertain) kept for the old path | on `move.cut-withdrawal-deferred` from {"Connection.selection": ["publishPending", "uncertain"]} [correlated, currentBinding] -> no state change; emit ['authority.fenceCandidate'] | D12 (M25; outcome applied by cut-unpublished-withdrawn or after-cut-revoked) | crates/connect-session-runtime/src/session.rs:1694-1698, :1744-1786 |
| 126 | transition | `ORCH-REPLACE/cut-unpublished` | ORCH-REPLACE/definite-no-cut (-> incumbent) kept for the old path | on `move.cut-unpublished` from {"Connection.selection": ["publishPending", "uncertain"]} [correlated, notApplied] -> {"Connection.selection": "preparing"}; emit [] | D9 (M10; another cut may be tried before the preparation deadline) | crates/connect-session-runtime/src/session.rs:1312-1319; moves.rs:280-281 |
| 127 | transition | `ORCH-REPLACE/cut-unpublished-withdrawn` | (none) | on `move.cut-unpublished:withdrawn` from {"Connection.selection": ["publishPending", "uncertain"], "Operation.notice": ["reserved"]} [correlated, notApplied] -> {"Connection.selection": "incumbent", "Operation.notice": "absent"}; emit ['authority.fenceCandidate', 'adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | D12 (M11: deferred withdrawal settles Revoked) | crates/connect-session-runtime/src/session.rs:1320-1330 |
| 128 | transition | `ORCH-NOTIFY/after-cut-no-drain` | ORCH-NOTIFY/after-cut (-> draining) kept for drain-negotiated moves and the old path | on `physical-publication:no-drain` from {"Connection.selection": ["publishPending", "uncertain"], "Operation.notice": ["reserved"]} [correlated, appliedWitness, currentBinding] -> {"Connection.selection": "successor", "Operation.notice": "pending"}; emit ['notify.originalPublication', 'journal.settleOriginalCut'] | D10 (M13; the incumbent is retired or kept by the published cut plan, no draining) | crates/connect-session-runtime/src/session.rs:1412-1432; moves.rs:1-10 |
| 129 | transition | `ORCH-NOTIFY/after-cut-revoked` | (none) | on `physical-publication:revoked` from {"Connection.selection": ["publishPending", "uncertain"], "Operation.notice": ["reserved"]} [correlated, appliedWitness, currentBinding] -> {"Connection.selection": "successor", "Operation.notice": "absent"}; emit ['authority.fenceCandidate', 'journal.settleOriginal'] | D3 (M14: settles Revoked, successor gets no routes) | crates/connect-session-runtime/src/session.rs:1345-1349, :1456-1533 |
| 130 | transition | `ORCH-END/session-ended-move-reserving` | (none) | on `move.session-ended` from {"Connection.selection": ["reserving"]} [correlated] -> {"Connection.selection": "cancellingReservation"}; emit ['journal.settleOriginal'] | D13 (M27, Reserving) | crates/connect-session-runtime/src/session.rs:1862-1880 |
| 131 | transition | `ORCH-END/session-ended-move-preparing` | (none) | on `move.session-ended` from {"Connection.selection": ["preparing"], "Operation.notice": ["reserved"]} [correlated] -> {"Connection.selection": "incumbent", "Operation.notice": "absent"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | D13 (M27, Preparing) | crates/connect-session-runtime/src/session.rs:1862-1880 |
| 132 | transition | `ORCH-END/session-ended-move-draining` | (none) | on `move.session-ended` from {"Connection.selection": ["draining"]} [correlated] -> {"Connection.selection": "successor"}; emit ['adapter.retireOldReceiver'] | D13 (draining receiver retires Ended) | crates/connect-session-runtime/src/session.rs:1862-1880 |
| 133 | transition | `ORCH-REPLACE/begin-ephemeral` | (none) | on `connection.replace:ephemeral` from {"Connection.selection": ["incumbent"], "Operation.notice": ["absent"], "Session.engagement": ["active"]} [currentAuthority, currentRevision, allowedOverlap, finiteCapacity, prepareInTime, sameParticipant] -> {"Connection.selection": "preparing", "Operation.notice": "reserved"}; emit ['adapter.preparePrivateCandidate'] | temporary moves (owner approved), inventory M2 (durable=false skips reserving) | crates/connect-session-runtime/src/session.rs:1056-1059 |
| 134 | transition | `ORCH-HANDOFF/begin-ephemeral` | (none) | on `session.handoff:ephemeral` from {"Connection.selection": ["incumbent"], "Operation.notice": ["absent"], "Session.engagement": ["active"]} [currentAuthority, currentRevision, allowedOverlap, finiteCapacity, prepareInTime, transferScope] -> {"Connection.selection": "preparing", "Operation.notice": "reserved"}; emit ['adapter.preparePrivateCandidate'] | temporary moves (owner approved), inventory M2, H12 (durable=false) | crates/connect-session-runtime/src/session.rs:1056-1059; handoff.rs:905-915 |
| 135 | transition | `ORCH-CONSULT/session.consult-durable` | (none) | on `session.consult:durable` from {"Session.consultation": ["public"]} [currentAuthority, currentRevision, privateScope, finiteCapacity] -> {"Session.consultation": "reserving"}; emit ['journal.reserveConsultation'] | recorded consultation (owner approved), inventory H1 (durable=true) | crates/connect-session-runtime/src/handoff.rs:569-627 |
| 136 | transition | `ORCH-CONSULT/consult.reserved` | (none) | on `consult.reserved` from {"Session.consultation": ["reserving"]} [correlated, appliedWitness] -> {"Session.consultation": "preparing"}; emit ['adapter.preparePrivateLeg'] | inventory H3 | crates/connect-session-runtime/src/handoff.rs:671 |
| 137 | transition | `ORCH-CONSULT/late-reservation` | (none) | on `consult.reserved` from {"Session.consultation": ["abandoned"]} [correlated, appliedWitness] -> {"Session.consultation": "public"}; emit ['executor.releaseOriginalReservation'] | inventory H4 | crates/connect-session-runtime/src/handoff.rs:672 |
| 138 | transition | `ORCH-CONSULT/reservation-absent` | (none) | on `consult.reservation-absent` from {"Session.consultation": ["abandoned"]} [correlated, notApplied] -> {"Session.consultation": "public"}; emit [] | inventory H5 | crates/connect-session-runtime/src/handoff.rs:694 |
| 139 | transition | `ORCH-CONSULT/prepare-deadline-reserving` | (none) | on `consult.prepare-deadline` from {"Session.consultation": ["reserving"]} [correlated, prepareTimerMatches, prepareExpired] -> {"Session.consultation": "abandoned"}; emit ['journal.settleOriginal'] | inventory H10 (Reserving) | crates/connect-session-runtime/src/handoff.rs:829-848 |
| 140 | transition | `ORCH-CONSULT/prepare-deadline-preparing` | (none) | on `consult.prepare-deadline` from {"Session.consultation": ["preparing"]} [correlated, prepareTimerMatches, prepareExpired] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | inventory H10 (Preparing) | crates/connect-session-runtime/src/handoff.rs:829-848 |
| 141 | transition | `ORCH-CONSULT/cancel-reserving` | (none) | on `consult.cancel` from {"Session.consultation": ["reserving"]} [currentAuthority, correlated] -> {"Session.consultation": "abandoned"}; emit ['journal.settleOriginal'] | inventory H11 (Reserving) | crates/connect-session-runtime/src/handoff.rs:849-870 |
| 142 | transition | `ORCH-CONSULT/cancel-preparing` | (none) | on `consult.cancel` from {"Session.consultation": ["preparing"]} [currentAuthority, correlated] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | inventory H11 (Preparing) | crates/connect-session-runtime/src/handoff.rs:849-870 |
| 143 | transition | `ORCH-CONSULT/connection-ended-reserving` | (none) | on `consult.connection-ended` from {"Session.consultation": ["reserving"]} [correlated, currentBinding] -> {"Session.consultation": "abandoned"}; emit ['journal.settleOriginal'] | inventory H21 (Reserving) | crates/connect-session-runtime/src/handoff.rs:1374-1400 |
| 144 | transition | `ORCH-CONSULT/connection-ended-preparing` | (none) | on `consult.connection-ended` from {"Session.consultation": ["preparing"]} [correlated, currentBinding] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | inventory H21 (Preparing) | crates/connect-session-runtime/src/handoff.rs:1374-1400 |
| 145 | transition | `ORCH-CONSULT/party-fenced-reserving` | (none) | on `consult.party-fenced` from {"Session.consultation": ["reserving"]} [correlated, currentBinding] -> {"Session.consultation": "abandoned"}; emit ['journal.settleOriginal'] | inventory H22 (Reserving) | crates/connect-session-runtime/src/handoff.rs:1420-1427 |
| 146 | transition | `ORCH-CONSULT/party-fenced-preparing` | (none) | on `consult.party-fenced` from {"Session.consultation": ["preparing"]} [correlated, currentBinding] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | inventory H22 (Preparing) | crates/connect-session-runtime/src/handoff.rs:1420-1427 |
| 147 | transition | `ORCH-CONSULT/withdrawn-reserving` | (none) | on `consult.withdrawn` from {"Session.consultation": ["reserving"]} [correlated, newerEpoch] -> {"Session.consultation": "abandoned"}; emit ['journal.settleOriginal'] | inventory H27 (Reserving) | crates/connect-session-runtime/src/handoff.rs:1526-1560 |
| 148 | transition | `ORCH-CONSULT/withdrawn-preparing` | (none) | on `consult.withdrawn` from {"Session.consultation": ["preparing"]} [correlated, newerEpoch] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'executor.releaseOriginalReservation', 'journal.settleOriginal'] | inventory H27 (Preparing) | crates/connect-session-runtime/src/handoff.rs:1526-1560 |
| 149 | transition | `ORCH-CONSULT/remote-fenced` | (none) | on `consult.remote-fenced` from {"Session.consultation": ["private", "committing", "restoring"]} [correlated, currentBinding] -> no state change; emit ['authority.fenceConnection'] | inventory H23 (consultation stays open) | crates/connect-session-runtime/src/handoff.rs:1428 |
| 150 | transition | `ORCH-CONSULT/consultant-fenced` | (none) | on `consult.consultant-fenced` from {"Session.consultation": ["private"]} [correlated, currentBinding] -> {"Session.consultation": "public"}; emit ['core.restoreExactGraph', 'authority.fenceCandidate', 'adapter.discardCandidate', 'journal.recordConsultEnded'] | D4 (H24) | crates/connect-session-runtime/src/handoff.rs:1432-1503, :1460-1462, :285-294 |
| 151 | transition | `ORCH-CONSULT/agent-fenced` | (none) | on `consult.agent-fenced` from {"Session.consultation": ["private"]} [correlated, currentBinding] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'notify.remoteAlone', 'journal.recordConsultEnded'] | D5 (H25) | crates/connect-session-runtime/src/handoff.rs:1504-1511, :295-302 |
| 152 | transition | `ORCH-HANDOFF/begin-linked` | (none) | on `session.handoff:linked` from {"Session.consultation": ["private"], "Connection.selection": ["incumbent"], "Operation.notice": ["absent"], "Session.engagement": ["active"]} [currentAuthority, currentRevision, allowedOverlap, finiteCapacity, prepareInTime, transferScope, privateScope] -> {"Session.consultation": "committing", "Connection.selection": "reserving"}; emit ['journal.reserveMoveAndOutbox'] | linked handoff (owner approved), inventory H13 (durable) | crates/connect-session-runtime/src/handoff.rs:922-939 |
| 153 | transition | `ORCH-HANDOFF/begin-linked-ephemeral` | (none) | on `session.handoff:linked-ephemeral` from {"Session.consultation": ["private"], "Connection.selection": ["incumbent"], "Operation.notice": ["absent"], "Session.engagement": ["active"]} [currentAuthority, currentRevision, allowedOverlap, finiteCapacity, prepareInTime, transferScope, privateScope] -> {"Session.consultation": "committing", "Connection.selection": "preparing", "Operation.notice": "reserved"}; emit ['adapter.preparePrivateCandidate'] | linked handoff and temporary moves (owner approved), inventory H13 + M2 (durable=false) | crates/connect-session-runtime/src/handoff.rs:922-939; session.rs:1056 |
| 154 | transition | `ORCH-CONSULT/handoff-published` | (none) | on `consult.handoff-published` from {"Session.consultation": ["committing"]} [correlated, appliedWitness] -> {"Session.consultation": "public"}; emit ['core.replaceWholeProgram'] | inventory H14 (consultation context ends when the linked handoff publishes) | crates/connect-session-runtime/src/handoff.rs:1079, :1115-1158 |
| 155 | transition | `ORCH-CONSULT/handoff-unpublished` | (none) | on `consult.handoff-unpublished` from {"Session.consultation": ["committing"]} [correlated, notApplied] -> {"Session.consultation": "private"}; emit [] | inventory H15 | crates/connect-session-runtime/src/handoff.rs:1094 |
| 156 | transition | `ORCH-CONSULT/handoff-unpublished-consultant-fenced` | (none) | on `consult.handoff-unpublished:consultant-fenced` from {"Session.consultation": ["committing"]} [correlated, notApplied] -> {"Session.consultation": "public"}; emit ['core.restoreExactGraph', 'authority.fenceCandidate', 'adapter.discardCandidate', 'journal.recordConsultEnded'] | D4 (H26: consultant fenced during the commit) | crates/connect-session-runtime/src/handoff.rs:1437, :1094, :1446 |
| 157 | transition | `ORCH-CONSULT/handoff-unpublished-agent-fenced` | (none) | on `consult.handoff-unpublished:agent-fenced` from {"Session.consultation": ["committing"]} [correlated, notApplied] -> {"Session.consultation": "public"}; emit ['adapter.discardCandidate', 'notify.remoteAlone', 'journal.recordConsultEnded'] | D5 (H26: agent fenced during the commit) | crates/connect-session-runtime/src/handoff.rs:1437, :1094, :1506 |
| 158 | transition | `ORCH-CONSULT/handoff-revoked-at-cut` | (none) | on `consult.handoff-revoked-at-cut` from {"Session.consultation": ["committing"], "Connection.selection": ["publishPending", "uncertain"], "Operation.notice": ["reserved"]} [correlated, appliedWitness, currentBinding] -> {"Session.consultation": "public", "Connection.selection": "successor", "Operation.notice": "absent"}; emit ['authority.fenceCandidate', 'journal.settleOriginal'] | D3 (H16: settles RevokedAtCut instead of the executor's settle) | crates/connect-session-runtime/src/handoff.rs:1026-1063 |
| 159 | transition | `ORCH-CONSULT/handoff-revoked-at-cut-remote-live` | (none) | on `consult.handoff-revoked-at-cut:remote-live` from {"Session.consultation": ["committing"], "Connection.selection": ["publishPending", "uncertain"], "Operation.notice": ["reserved"]} [correlated, appliedWitness, currentBinding] -> {"Session.consultation": "public", "Connection.selection": "successor", "Operation.notice": "absent"}; emit ['authority.fenceCandidate', 'journal.settleOriginal', 'notify.remoteAlone'] | D3 (H16: settles RevokedAtCut instead of the executor's settle; RemoteAlone when the remote is live) | crates/connect-session-runtime/src/handoff.rs:1026-1063 |
| 160 | transition | `ORCH-SESSION-START/open-solo` | (none) | on `session.open:solo` from {"Session.engagement": ["absent"]} [currentAuthority, currentRevision, finiteCapacity] -> {"Session.engagement": "active"}; emit ['journal.startSessionIfAbsent', 'authority.installRoleDelta'] | inventory L3 | crates/connect-session-runtime/src/membership/lifecycle.rs:142-170 |
| 161 | transition | `ORCH-INVITE-DECISION/last-reject-ends` | (none) | on `session.all-rejected` from {"Session.engagement": ["inviting"]} [correlated, remainingSessionEmpty] -> {"Session.engagement": "ending"}; emit ['authority.fenceSession', 'executor.joinSession'] | D14 (L6: the last invitee's reject ends the Session Rejected) | crates/connect-session-runtime/src/membership/lifecycle.rs:594-627 |
| 162 | transition | `ORCH-INVITE-DECISION/cancel-ends` | (none) | on `session.cancel-committed` from {"Session.engagement": ["inviting"]} [correlated, appliedWitness] -> {"Session.engagement": "ending"}; emit ['authority.fenceSession', 'executor.joinSession'] | D14 (owner ruling: session.cancel-committed falls under D14; L7: a manager cancel ends the Session Cancelled) | crates/connect-session-runtime/src/membership/lifecycle.rs:644-670 |
| 163 | transition | `ORCH-PRESENCE/revoked` | (none) | on `session.participant-revoked` from {"Participant.appearance": ["invited", "accepted", "connected"]} [correlated, newerEpoch] -> {"Participant.appearance": "removed"}; emit ['authority.withdrawAppearance', 'journal.recordRemoved'] | inventory L12 (the last-out end stays with the grace rows; D15 rejected) | crates/connect-session-runtime/src/membership/lifecycle.rs:804-840 |
| 164 | transition | `ORCH-MEMBER/identity-revoked` | (none) | on `membership.identity-revoked` from {"Participant.membership": ["active"]} [correlated, currentBinding] -> {"Participant.membership": "removed"}; emit ['journal.changeMembership', 'notify.membershipFact'] | inventory V9 (priority lane; Intent only when the owner is not fenced) | crates/connect-session-runtime/src/membership/conversation.rs:831-880 |
| 165 | transition | `ORCH-MEMBER/binding-bind` | (none) | on `binding.bind` from {"Binding.lease": ["absent"]} [leaseInTime, credentialCurrent] -> {"Binding.lease": "bound"}; emit ['executor.armLeaseTimer'] | inventory B1 | crates/connect-session-runtime/src/binding.rs:126-153 |
| 166 | transition | `ORCH-MEMBER/binding-refresh` | (none) | on `binding.refresh` from {"Binding.lease": ["bound"]} [newerEpoch, leaseInTime, credentialCurrent] -> no state change; emit ['executor.armLeaseTimer'] | inventory B2 | crates/connect-session-runtime/src/binding.rs:155-189 |
| 167 | transition | `ORCH-MEMBER/binding-release` | (none) | on `binding.release` from {"Binding.lease": ["bound"]} [currentBinding] -> {"Binding.lease": "absent"}; emit [] | inventory B3 | crates/connect-session-runtime/src/binding.rs:191-203 |
| 168 | transition | `ORCH-MEMBER/binding-revoke` | (none) | on `binding.revoke` from {"Binding.lease": ["bound"]} [currentBinding] -> {"Binding.lease": "absent"}; emit ['authority.fenceBindingHolders', 'notify.membershipFact'] | inventory B4 (fan-out to holders, M28/H22-H26/C11/V9) | crates/connect-session-runtime/src/binding.rs:205-249 |
| 169 | transition | `ORCH-MEMBER/binding-expire` | (none) | on `binding.lease-expiry` from {"Binding.lease": ["bound"]} [leaseTimerMatches, leaseExpired] -> {"Binding.lease": "absent"}; emit ['authority.fenceBindingHolders'] | inventory B5 | crates/connect-session-runtime/src/binding.rs:251-285 |
| 170 | transition | `ORCH-SESSION-UPDATE/permit` | (none) | on `session.permit` from {"Session.permit": ["absent", "permitted"]} [currentRevision] -> {"Session.permit": "permitted"}; emit ['authority.installRoleDelta'] | inventory G1 (a permit within its epoch) | crates/connect-session-runtime/src/session.rs:404-444 |
| 171 | transition | `ORCH-SESSION-UPDATE/permit-renewed` | (none) | on `session.permit` from {"Session.permit": ["withdrawn"]} [currentRevision, newerEpoch] -> {"Session.permit": "permitted"}; emit ['authority.installRoleDelta'] | inventory G1 (only a strictly newer epoch clears a withdrawal; the same epoch is refused) | crates/connect-session-runtime/src/session.rs:413-420 |
| 172 | transition | `ORCH-SESSION-UPDATE/permit-withdrawn` | (none) | on `session.permit-withdrawn` from {"Session.permit": ["permitted"]} [newerEpoch] -> {"Session.permit": "withdrawn"}; emit ['authority.withdrawSessionPermit'] | inventory G3 | crates/connect-session-runtime/src/session.rs:1699-1736 |
| 173 | transition | `ORCH-CONNECTION-PREPARE/connection.prepare` | (none) | on `connection.prepare` from {"Connection.transport": ["absent"]} [currentAuthority, currentBinding, currentRevision] -> {"Connection.transport": "declared"}; emit [] | inventory C1 | crates/connect-session-runtime/src/connection/mod.rs:251-305 |
| 174 | transition | `ORCH-CONNECTION-PREPARE/offer-reserve` | ORCH-CONNECTION-PREPARE/connection.offer (absent -> preparing) kept for the old path | on `connection.offer:reserve` from {"Connection.transport": ["declared"], "Operation.effect": ["pending"]} [currentAuthority, currentRevision, finiteCapacity, compatible, effectInTime] -> {"Connection.transport": "reserving"}; emit ['journal.reserveOriginalOffer'] | C2 (owner approved: adapter work waits for the committed reservation) | crates/connect-session-runtime/src/connection/mod.rs:309-360 |
| 175 | transition | `ORCH-CONNECTION-PREPARE/offer-reserved` | (none) | on `connection.offer-reserved` from {"Connection.transport": ["reserving"], "Operation.effect": ["pending"]} [correlated, appliedWitness] -> {"Connection.transport": "preparing"}; emit ['adapter.prepareTransportAndCodecs'] | C2 (owner approved), inventory C3 | crates/connect-session-runtime/src/connection/mod.rs:363-367, :657-678 |
| 176 | transition | `ORCH-OPERATION/offer-reserved-cancelling` | (none) | on `connection.offer-reserved` from {"Connection.transport": ["reserving"], "Operation.effect": ["cancelling"]} [correlated, appliedWitness] -> {"Connection.transport": "ended", "Operation.effect": "cancelled"}; emit ['journal.finishOriginalOperation'] | inventory C4, D1 | crates/connect-session-runtime/src/connection/mod.rs:368-384 |
| 177 | transition | `ORCH-OPERATION/offer-reserved-expiring` | (none) | on `connection.offer-reserved` from {"Connection.transport": ["reserving"], "Operation.effect": ["expiring"]} [correlated, appliedWitness] -> {"Connection.transport": "ended", "Operation.effect": "failed"}; emit ['journal.finishOriginalOperation'] | inventory C4, D2 | crates/connect-session-runtime/src/connection/mod.rs:368-384 |
| 178 | transition | `ORCH-END/offer-reserved-ending` | (none) | on `connection.offer-reserved` from {"Connection.transport": ["ending"]} [correlated, appliedWitness] -> {"Connection.transport": "ended"}; emit ['journal.finishOriginalOperation'] | inventory C4 (Aborting(Ended) with no attempt) | crates/connect-session-runtime/src/connection/mod.rs:368-384, :474 |
| 179 | transition | `ORCH-CONNECTION-PREPARE/offer-reserve-refused` | (none) | on `connection.offer-reserve-refused` from {"Connection.transport": ["reserving"], "Operation.effect": ["pending"]} [correlated, notApplied] -> {"Connection.transport": "declared", "Operation.effect": "failed"}; emit [] | inventory C5 (back to Preparing without an offer; nothing durable) | crates/connect-session-runtime/src/connection/mod.rs:386-397 |
| 180 | transition | `ORCH-OPERATION/offer-reserve-refused-cancelling` | (none) | on `connection.offer-reserve-refused` from {"Connection.transport": ["reserving"], "Operation.effect": ["cancelling"]} [correlated, notApplied] -> {"Connection.transport": "ended", "Operation.effect": "cancelled"}; emit [] | inventory C5, D1 | crates/connect-session-runtime/src/connection/mod.rs:386-412 |
| 181 | transition | `ORCH-OPERATION/offer-reserve-refused-expiring` | (none) | on `connection.offer-reserve-refused` from {"Connection.transport": ["reserving"], "Operation.effect": ["expiring"]} [correlated, notApplied] -> {"Connection.transport": "ended", "Operation.effect": "failed"}; emit [] | inventory C5, D2 | crates/connect-session-runtime/src/connection/mod.rs:386-412 |
| 182 | transition | `ORCH-END/offer-reserve-refused-ending` | (none) | on `connection.offer-reserve-refused` from {"Connection.transport": ["ending"]} [correlated, notApplied] -> {"Connection.transport": "ended"}; emit [] | inventory C5 (Aborting, Retired) | crates/connect-session-runtime/src/connection/mod.rs:386-412 |
| 183 | transition | `ORCH-END/connection.end-declared` | (none) | on `connection.end` from {"Connection.transport": ["declared"]} [currentAuthority, currentRevision] -> {"Connection.transport": "ended"}; emit [] | inventory C9 | crates/connect-session-runtime/src/connection/mod.rs:446-460 |
| 184 | transition | `ORCH-END/connection.end-reserving` | (none) | on `connection.end` from {"Connection.transport": ["reserving"]} [currentAuthority, currentRevision] -> {"Connection.transport": "ending"}; emit [] | inventory C10 (no attempt bound: finishes on the writer's report) | crates/connect-session-runtime/src/connection/mod.rs:474, :680-687 |
| 185 | event | `move.preparation-refused` | (absent) | adapter refusal, with all fields of `ORCH-REPLACE/release-reservation` | D11 | crates/connect-session-runtime/src/session/retirement.rs |
| 186 | transition | `ORCH-REPLACE/preparation-refused` | `ORCH-REPLACE/release-reservation` | Same guards, assignments and effects, followed by one `journal.settleOriginal` | D11 | crates/connect-session-runtime/src/session/retirement.rs |
| 187 | event | `move.preparation-withdrawn` | (absent) | permission withdrawal, with all fields of `ORCH-REPLACE/withdraw-pre-cut` | D3 | crates/connect-session-runtime/src/session/retirement.rs |
| 188 | transition | `ORCH-REPLACE/preparation-withdrawn` | `ORCH-REPLACE/withdraw-pre-cut` | Same guards, assignments and effects, followed by one `journal.settleOriginal` | D3 | crates/connect-session-runtime/src/session/retirement.rs |
| 189 | event | `move.preparation-expired` | (absent) | preparation expiry, with all fields of `ORCH-REPLACE/cancel-expired-preparation` | D2 | crates/connect-session-runtime/src/session/retirement.rs |
| 190 | transition | `ORCH-REPLACE/preparation-expired` | `ORCH-REPLACE/cancel-expired-preparation` | Same guards, assignments and effects, followed by one `journal.settleOriginal` | D2 | crates/connect-session-runtime/src/session/retirement.rs |
| 191 | event | `stream.reconcile` | (absent) | Server-only adjustment of an explicit receive selection when a source changes | G6-007, COS-T03 | crates/connect-session-runtime/src/connection/control.rs |
| 192 | fact | `subscription` | (absent) | Record ID of the committed explicit selection | contracts/connect-operations.md | crates/connect-session-runtime/src/connection/control.rs |
| 193 | guard | `originalSubscription` | (absent) | The plan must name the exact current selector | contracts/atomic-media-subscriptions.md | crates/connect-session-runtime/src/connection/control.rs |
| 194 | transition | `ORCH-STREAM-INTENT/stream.reconcile` | (absent) | Only a current compatible plan for this binding, revision and selector can request whole-program replacement | COS-T03 | crates/connect-session-runtime/src/connection/control.rs |
| 195 | state | `Conversation.lifecycle.admittingClose`, `joining` | absent | Wait for durable admission, then child retirement | ALIGN-004 | tests/support/journal_paths.rs |
| 196 | guard and fact | `soloIssuerOnly`, `hasInvitees` | absent | Resolved shape of the original issue | ALIGN-018 | typed/invitation.rs |
| 197 | guard and fact | `ownedSetEmpty`, `ownedSetNonempty`, `ownedSetJoined` | absent | Resolved owned set or witnessed release of every admitted obligation | ALIGN-004 | tests/support/journal_paths.rs |
| 198 | effect | `journal.acceptSoloIntent`, `journal.reserveClose` | absent | Persist the accepted creator intent or the close obligation | ALIGN-018, ALIGN-004 | [Chart](../connect.yaml) |
| 199 | event and transition | `session.invite:addressed`, `session.invite:solo` | generic first and additional, activating open-solo | Three explicit issue rows described above | ALIGN-018 | membership/lifecycle/invitations.rs |
| 200 | event and transition | `conversation.close:empty`, `idle-expiry:empty`, `conversation.close:owned`, `close.admitted`, `close.admission-refused`, `close.children-joined` | generic close and idle | Six close rows described above | ALIGN-004 | tests/support/journal_paths.rs |
| 201 | event and transition | `return.refused` | absent | Preserve private leg and settle the refused original | ALIGN-019 | tests/support/journal_paths.rs |
| 202 | event and transition | `stream.program-unresolved`, `parameter-batch.unresolved` | absent | Inspect the exact attempt without repeating it | ALIGN-007 | tests/support/journal_paths.rs |
| 203 | event and transition | `quality.applied`, `quality.refused`, `quality.unresolved` | absent | Validate policy application, definite refusal or uncertainty | ALIGN-007 | connection/control.rs |

Also changed: `orchestration/superseded-v2-rows.json` added (the V2 rows replaced or refused under D1, D2, D7, D9, D11, D12 and C2); `model_version` 2 → 3; `orchestration/native-handoff-recovery.json` adds release 3 with readable predecessors 1 and 2 (justified by the superset property; a V3 reader must keep reading in-flight V2 handoffs on the existing path).

## Not changed: rejected and dropped items

| Item | Ruling | Chart |
| --- | --- | --- |
| D15 last participant out ends at once | Rejected | ORCH-END/grace, resume-grace, grace-expiry unchanged. ORCH-PRESENCE/revoked removes the appearance only; ending still follows the grace rows. The runtime is fixed separately. |
| D16 presence not tied to connections | Rejected | ORCH-PRESENCE/joined and last-connection unchanged. |
| D17 Prepared attempt closed NotDispatched | Dropped (dead code) | No row. ORCH-OPERATION/restart-effect-unknown and restart-effect-lost cover Submitting attempts only. |
| D7 before correction (re-hold Interrupted) | Withdrawn | Only ORCH-OPERATION/restart-unknown and restart-unknown-kept assign `Capacity.hold`; restart-interrupted and restart-expired hold nothing. |

## Runtime transitions not added (for the owner)

These inventory rows are not chart transitions. None was added.

| Inventory row | Code reference | Why not added |
| --- | --- | --- |
| M3 receipt replay / conflict | session.rs:972; handoff.rs:569 | Replay and deduplication by original and digest are outside the chart (`wire_bindings.replay`); the result is a replay or a refusal, not a state change. |
| M7, H6 per-track readiness | session.rs:1141-1160; handoff.rs:699 | Accumulates the evidence the guard `usableTracks` checks; no region changes state. |
| M28 credential binding fence | session.rs:608-629 | A fan-out: the binding fence reaches each holder as that region's own input (reservation-withdrawn, withdraw-pre-cut, withdraw-during-cut-deferred, move.old-revoked, consult.party-fenced, connection end). Stated by ORCH-MEMBER/binding-revoke and binding-expire (`authority.fenceBindingHolders`). |
| G2 Store projection of a permit | session.rs:468 (feature `store-projection`) | Boundary exception BE:31; stays outside the chart. |
| H8 apply blocked by a cut in flight | handoff.rs:789 | The consultation stays Preparing and waits; no transition. |
| H17 retry after a cut | handoff.rs:1340 | Internal re-drive of H7/H14/H19/H24; those rows are the transitions. |
| K2 as a separate row | capacity.rs:451-469 | Folded into ORCH-OPERATION/restart-unknown and restart-unknown-kept so that only the Unknown close-out re-holds (corrected D7). |
| L1 owner reservation | membership/lifecycle.rs:119 | Constructs the initial state (`Session.engagement` absent). |
| V12 Session grant/release counts | membership/conversation.rs:904, :945 | Dependency counter; no state. |
| V13 activation load; restore_member / restore_invitation | membership/load.rs:75-137 (BE:16) | Builds the reducer's starting state from durable records; not a transition. |
| Runtime::open AlreadyOpen; recovery input errors (current epoch untouched, live attempt under a dead operation, duplicate IDs, never-sent attempt of a finished or live operation) | directory.rs; recovery.rs:407-431 | Refusals or input validation before any transition. "Unknown never downgraded" is stated by ORCH-OPERATION/restart-unknown-kept. |
| Load lifetime, priority lane, fire_due | load.rs; lane.rs; directory.rs | Scheduling, not transitions. |

## Points for review

1. No new transition family was created. The audit and contract-bindings catalogs point at the reviewed V1 reference chart, so a new family would change reviewed artifacts. Binding rows use ORCH-MEMBER, Session permit rows use ORCH-SESSION-UPDATE, capacity and restart rows use ORCH-OPERATION. A dedicated ORCH-BINDING family is an option if you want it.
2. V3 rows that close an original emit `journal.finishOriginalOperation` (the runtime's `Durable::Finished` and recovery `OperationDecision`). The V2 completion rows emit no journal effect; they are unchanged.
3. ORCH-OPERATION/restart-unknown requires `Capacity.hold` in the footprint. An operation without a reservation has no `Capacity.hold` instance and is not re-held, as in `recovery.rs:452-464`.
4. The runtime still has no move reservation-refused input (inventory section 2, row 26). ORCH-REPLACE/abort-reserve is unchanged; this is a runtime gap.
5. A linked handoff that publishes after the agent (not the consultant) was fenced is not distinguished by the runtime inventory; no row was added for it.

## December 20 · Session membership before media start

The accepted appearance allowed by `ORCH-PRESENCE/leave` can still be negotiating.
Rows 250 and 251 add `ORCH-SESSION-UPDATE/leave-negotiating` and
`ORCH-SESSION-UPDATE/role-negotiating`. Both require the same authority, revision,
compatibility, update reservation, and correlated applied witness as the active
branches. They leave engagement unchanged. The first 249 rows retain their
previous content and order. Original native handoffs from `2c6a7fe0085e67527c3a4b91680ff2a8ee7af748ed3040f2d09da97200abb252`
remain readable under the recorded release policy.

Rows 252 and 253 select policy preparation in negotiation for an upgrade
or codec change. The same manager and compatibility checks apply. A pending
invitation or a Session in grace cannot publish a policy. This leaves the
[previous release](v3-before-membership.yaml) readable for native handoff.

Row 254 resumes an already started Session on one verified public flow
during grace. The existing all-accepted guard remains unchanged for initial
activation and full-set recovery. Rows 255 and 256 cover loss of the last observed public flow while
negotiating. Returning during that grace restores negotiation. Only the
all-accepted readiness transition may record the initial start.

## December 21 · Native contact pairing

Rows 257–265 add `ORCH-OPERATION/contact-*` for the private application
commands in [TX-026](../../docs/developer/validation/storage.html#TX-026).
The [pairing contract](../../contracts/contact-pairing-v1.md) governs the
ten-minute window, 32 pending challenges per owner, five unsuccessful
presentations and owner revocation. The [operations contract](../../contracts/connect-operations.md)
requires the chart to decide each transition and the journal to preserve
the original result.

The Store authenticates both identities, normalizes each presentation and
supplies the original deadline and journal decision time. The generated
`Contact.pairing` state holds the count of failed presentations. Any pending
state can verify a correct challenge before expiry. A fifth miss exhausts the
pairing. At the deadline, expiry wins even for a matching challenge.
The [live and recovery reducer](../../crates/connect-store/src/contacts.rs)
uses the same chart step and the existing private proof encoding. Each
accepted transition emits one `journal.recordContactPairing` effect.
[Restart and rollback checks](../../crates/connect-store/tests/contact_pairing.rs)
cover retries, exhaustion and the final permitted success.

The [previous release](v3-before-contact-pairing.yaml) keeps its first 256
transition rows intact. Original handoff records for its SHA-256
`185d3e1ecdd5b3218fc3f3a38d7508cc6fa43a21496f52bd4dc89283d0df2d9b`
remain readable under the release catalog.

## December 23 · Confirmation after a cancel or a deadline

Row 266, `ORCH-OPERATION/abort-applied`, serves an operation whose effect may
already have happened when its cancel or its deadline arrives. `cancelling`
and `expiring` had a way out for "not applied" and for "unknown", but none for
"applied", so an exact confirmation had nowhere to go. The new row takes the
same correlated witness as `ORCH-OPERATION/applied` and finishes the original
operation. `unknown` keeps its rule: no row leaves it, so it may be written
only once the confirmation can no longer arrive.

The [release before it](v3-before-abort-applied.yaml) keeps its first 265
transition rows intact. Original handoff records for its SHA-256
`c21ad759349e333150b62ef6f563e391c438c0f3ebfd38db7fe6ffade74ef4de`
remain readable under the release catalog.

## December 23 · A person is gone from a private consultation

Rows 267–287 replace the separate rows for a lost and a revoked party. One
question, "is the agent or the consultant gone, now?", is asked when a loss or
revocation is confirmed, when a device move fails or its result becomes
unknown, and on every way back into `private`. The
[contract](../../contracts/private-consultation.md#when-someone-is-gone)
defines the words.

- `party-gone`, `applied-party-gone`, `handoff-unpublished-party-gone` and
  `refused-party-gone` lead to the new state `closing`, which shuts off the
  consultant's private device.
- `candidate-isolated` leads to the new state `lifting` and asks Core to restore
  the original audio, and only after Connect itself has confirmed that this
  device can neither hear nor speak. The own state keeps the order of the two
  steps in the chart. Neither state accepts a command.
  `hold-ended` and `hold-ended-remote-alone` take Core's answer to `public`.
  `isolation-failed` and `hold-end-failed` end the Session, whose end does not
  depend on the consultation. A remote revoked in either state is fenced. A provider's cleanup
  or a BYE appears in no row and holds nobody.
- No row reaches `public` while Core still has work to do. `handoff-published`
  is the exception: its switch is already applied, and its
  `core.replaceWholeProgram` records that and is no second switch.
- `restored-*` and `move-settled-remote-alone` tell the application when the
  caller is alone, and never join a consultant who is gone.
- `anyone-gone-*` settle a consultation before its switch.
  `reservation-refused` ends one that the Store refused.

The guards read the present state. None of these rows has `currentBinding`,
because an old report of a true loss must not be refused.

`history_only` lists the ten replaced V3 rows, and the two V2 rows
`consult.applied` and `ORCH-RETURN/restored`. The Store records with their
replacements. The server runs `party-gone` to `hold-end-failed` for each
consultation that the live Session holds.

[The rows were searched](../../crates/connect-orchestration/tests/party_gone.rs)
for a caller who stays on hold or is alone without notice, a device that is not
shut off, and a missing answer.

The [previous release](v3-before-party-gone.yaml) keeps its 266 transition
rows intact. Original handoff records for its SHA-256
`d0bdcf53c922a2f6cf959991692362cf14df553b4600acbfe8afe2aa48b9468f`
remain readable under the release catalog.

## December 24 · A handoff needs a consultant who was heard

The owner decided on December 24 that a private consultation is `completed` when
its media switch is confirmed. Until then it was completed only when Connect had
decoded the consultant's audio, and that alone kept a call from being handed to
somebody nobody had heard. The rule is now in the chart.

- Rows 288 and 289, `ORCH-HANDOFF/begin-linked-heard` and
  `ORCH-HANDOFF/begin-linked-ephemeral-heard`, replace `begin-linked` and
  `begin-linked-ephemeral`. The only difference is the last guard,
  `privateAudioHeard`. It is a fact of the consultation, which the Store has
  recorded all along: silence, a mute or a device move later does not take it
  back. A return has no such guard, so the customer can always come back.
- Row 290, `ORCH-HANDOFF/switch-lost`, ends the Session when a submitted media
  switch stopped half way, so nobody can say who is connected. It covers a
  handoff with and without a consultation. The Session is fenced at once, its
  media is joined, and its end is recorded with the reason `handoff-interrupted`.
  A switch that the Store refuses to save for good is this event too. A saved
  switch that still awaits the current role projection is not, nor is a refused
  switch or one that never began: there the call goes on. The operation stays
  `unknown`.

The [previous release](v3-before-handoff-heard.yaml) keeps its 287 transition
rows intact. Original handoff records for its SHA-256
`d33012af706e85e485ceb4fa2ff4aab46592aac636b62ad5cfd251c411b4d722`
remain readable under the release catalog.

## December 24 · The deadline of an offer made in time

No row changes. `graceInTime` in `ORCH-END/resume-public-flow` and
`ORCH-END/resume-negotiating` compares the real time with the deadline that
applies to that device. This is the reconnect deadline, or the expiry of the
device's own offer if that offer was admitted before the reconnect deadline.
`ORCH-END/grace-expiry` waits for the same offer through `remainingSessionEmpty`.
The text of the guard `graceInTime` in the chart still names only the reconnect
deadline and is out of date. The next release that changes a row corrects it.

## December 25 · Calls lost in a restart

These rows were written on December 23 as rows 267 to 274 and got their
numbers when they were joined with the two releases above.

Rows 291–296 serve ALIGN-029. The
[settlement design](../../docs/developer/telephone-unknown-settlement.md)
explains them. A lost call is one whose dial was sent by an earlier runtime
and never retired. What this installation holds for it and what happened to
it are separate facts, so no row here assigns `Operation.effect`.

- `capacity-release-known` and `capacity-live-started` replace
  `capacity-release` and `capacity-live` under new event names. The earlier
  rows also accepted an `unknown` hold with no check of who ends it. They stay
  in the history and are listed in `history_only`.
- `custody-release` ends an `unknown` hold on an attributed decision. It needs
  current authority, a lost call, the end of its ringing time and attributed
  evidence. `Capacity.hold` becomes the new last value `released`, which no
  row leaves.
- `restart-connected` holds a lost call that had been answered.
  `restart-connected-released` and `restart-unknown-released` keep a release
  at every later restart.

`custody-release` is stepped by the call settlement crate
([release.rs](../../crates/connect-call-settlement/src/release.rs)) for the
service's custody release. Both `restart-connected` rows have no caller in the
product yet. The [lost call test](../../crates/connect-orchestration/tests/lost_calls.rs)
checks every guard and shows that an `unknown` hold has no other way out.

The [previous release](v3-before-lost-calls.yaml) keeps its 290
transition rows intact. Original handoff records for its SHA-256
`d4d7cca86ea764901309e1503d58587b1907e0d04c0f0c2651b19a07b51dc9c4`
remain readable under the release catalog.

## December 25 · Calls another copy accepted

Row 297 serves ALIGN-029 for a restored backup. The
[addendum](../../docs/developer/telephone-release-addendum.md) explains it. The
original of a restored copy may still be on the call or dial it later, so the
end of a ringing time proves nothing. `custody-release-copy` therefore has its
own event and never reads a clock. It needs current authority, a call that a
named other copy accepted (or one that names no copy, if the person accepts
that explicitly), the statement that the original server is stopped or
no longer has the call, the statement that the call itself is over
(`callOver`), and attributed evidence. A recorded takeover can stand in for the
statement about the server and never for the one about the call, because a
carrier can keep the call up without the server. It assigns no
`Operation.effect`.

The [lost call test](../../crates/connect-orchestration/tests/lost_calls.rs)
checks every guard, and that neither release accepts the other's facts.

Row 298, `custody-release-unanswered`, is the only release that no person
decides. Jonathan allowed it on December 23 for unanswered calls only. It needs a
lost call, the end of its ringing time, no recorded answer under the rule that an
answer is stored before its ACK (`unanswered`), and a dial made by this very copy
(`dialledHere`). It has its own event, so no person's statement stands in for a
missing fact. `currentAuthority` and `attributedEvidence` are missing on purpose.
The [design](../../docs/developer/telephone-unanswered-release.md) keeps it
switched off for each phone line until a check on that line passed.
