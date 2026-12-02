# COS-02 · Rust orchestration reducer

**December 2, 2026 · 16/16 Rust scenarios passed.** The reducer matched the expected outcome, all 17 region states and ordered effect descriptors at each of 102 steps. The full G6-058 matrix remains paused.

| Work | Owner | Status |
| --- | --- | --- |
| Typed reducer and pure state transitions | Reducer agent | All 16 scenarios passed locally |
| Chart compiler, closed catalog and generated review views | Compiler agent | In progress |
| Scenario runner and independent reference comparison | Scenario agent | In progress |
| Local tests, review and evidence | Coordinator | First component pass recorded. Adversarial verification in progress. |

## Working documents

- [Implementation plan and task assignments](connect-orchestration-state-machine-plan.html#COS-02)
- [Structured task and evidence ledger](connect-orchestration-state-machine-plan.json)
- [Verification dashboard](connect-orchestration-verification.html#progress)
- [Architecture, protocol boundaries and diagrams](connect-voip3-uctp-design.html)
- [Implementation details](connect-orchestration-implementation-details.html)
- [Statechart semantics](orchestration-readiness/model-guide.md) and [16 reviewed scenarios](orchestration-readiness/model-traces.json)

COS-02 exercises control decisions for one resolved resource footprint. Live media continuity and G6-058 cell counts require separate qualification.

## Scenario results

| Scenario | Exercise | Steps | Result |
| --- | --- | ---: | --- |
| M01 | One switch while terminal journal settlement is held; receipt precedes presentation | 16 | Passed |
| M02 | Revocation before actual publish aborts private candidate | 7 | Passed |
| M03 | Resolve an uncertain cut using the original witness; withdrawal blocks notification | 14 | Passed |
| M04 | Outbox saturation and definite preparation refusal keep original route | 4 | Passed |
| M05 | Artifact deletion races a valid but stale digest result | 4 | Passed |
| M06 | Typed message and separately authorized receipt | 8 | Passed |
| M07 | End a Connection without ending its Session | 3 | Passed |
| M08 | Unknown provider/native effect never resubmits on cancel | 4 | Passed |
| M09 | Codec renegotiation preserves existing program on definite refusal | 2 | Passed |
| M10 | Initial start requires a usable public connection for every accepted participant | 4 | Passed |
| M11 | Rollback of an exact membership change preserves the previous authorized generation | 5 | Passed |
| M12 | Provider response loss reconciles original dispatch without repeating delivery | 6 | Passed |
| M13 | A delayed journal grant released after withdrawal can never activate the new route | 4 | Passed |
| M14 | Reject a notification timer delivered as the predecessor drain deadline | 9 | Passed |
| M15 | Saturated ordinary capacity preserves exact membership revocation | 2 | Passed |
| M16 | Invitation and history-share scope survive independently of Session media and receipt facts | 10 | Passed |

[Product source at this run](https://github.com/eisenzopf/connect/tree/2ad9acd8bd49d641a04dd7650ef48338cb88ecc1/crates/connect-orchestration) · [Full step expectations](orchestration-readiness/model-traces.json).
