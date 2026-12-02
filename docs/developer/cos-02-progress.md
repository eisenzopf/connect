# COS-02 · Rust orchestration reducer

**December 2, 2026 · 16/16 Rust scenarios passed.** The reducer matched the expected outcome, all 17 region states and ordered effect descriptors at each of 102 steps. The full G6-058 matrix remains paused.

| Work | Owner | Status |
| --- | --- | --- |
| Typed reducer and pure state transitions | Reducer agent | All 16 scenarios passed locally. Authority changes and malformed inputs exercised. |
| Chart compiler, closed catalog and generated review views | Compiler agent | Seven compiler tests passed. Generated review views match the compiled model. |
| Scenario runner and independent reference comparison | Scenario agent | All 102 decisions matched. Six additional scheduling tests passed. |
| Local tests, review and evidence | Coordinator | 35 Rust tests passed on the restored source. Six static inventory counterexamples also passed. |

[Follow COS-03 progress](cos-03-progress.md).

## Working documents

- [Implementation plan and task assignments](connect-orchestration-state-machine-plan.html#COS-02)
- [Structured task and evidence ledger](connect-orchestration-state-machine-plan.json)
- [Verification dashboard](connect-orchestration-verification.html#progress)
- [Architecture, protocol boundaries and diagrams](connect-voip3-uctp-design.html)
- [Implementation details](connect-orchestration-implementation-details.html)
- [Statechart semantics](orchestration-readiness/model-guide.md) and [16 reviewed scenarios](orchestration-readiness/model-traces.json)

COS-02 exercises control decisions for one resolved resource footprint. Live media continuity and G6-058 cell counts require separate qualification.

## Handoff counter-test

M01 challenged the rule that a candidate must have evidence for every required track. The positive run passed. In an isolated local edit, the readiness comparison accepted any intersection of the required and observed track sets. M01 then failed at step 5 on `decoder-ready`, where it expected the `usableTracks` refusal. Restoring the original source returned all 35 Rust tests to green.

The bounded suite exercised 252 interleavings of two resolved handoffs, with duplicate observations in each schedule. It also checked an unrelated Session's progress while the first awaited a publication witness, stale generations, competing IDs, cancellation, and both orders of notice expiry and drain expiry.

## Implementation and evidence

- [Rust reducer and component tests](https://github.com/eisenzopf/connect/tree/04e532faff5ad5332e457c2367eacc9c87f9f744/crates/connect-orchestration) · [compiled transition table](https://github.com/eisenzopf/connect/tree/04e532faff5ad5332e457c2367eacc9c87f9f744/orchestration/review/transitions.md) · [generated graph source](https://github.com/eisenzopf/connect/tree/04e532faff5ad5332e457c2367eacc9c87f9f744/orchestration/review/regions.mmd)
- Reviewed chart `6ccfac48bd929a8c810cadf98443a71e79aa1aceb20b552c6935b816a5e0e2ff`. Product commit `04e532faff5ad5332e457c2367eacc9c87f9f744`. Local replay command `cargo test --locked --offline -p connect-orchestration`.
- The 35 Rust tests comprise 16 reviewed scenarios, two further scenario regressions, four input/authority tests, seven compiler tests and six bounded-schedule tests.
- The static entry check matched 67 UCTP envelopes, 28 HTTP/MCP mounts, 37 OpenAPI declarations, 59 named operations and 16 task actions. It classified 85 application samples. Six counterexamples challenged missing entries, wrong owners or incorrect dispatch.
- COS-03 covers scoped orchestration and asynchronous effects. COS-05 exercises the first normal server/SDK handoff. The five proposed handoff envelope families still await installation. G6-058 retains its existing results.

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

[Product source at this run](https://github.com/eisenzopf/connect/tree/04e532faff5ad5332e457c2367eacc9c87f9f744/crates/connect-orchestration) · [Full step expectations](orchestration-readiness/model-traces.json).
