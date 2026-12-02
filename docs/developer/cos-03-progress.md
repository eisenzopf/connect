# COS-03 · Scoped control ownership and asynchronous effects

**December 2, 2026 · Local owner isolation proved. Native and Store verification in progress.** The audited server shared one native role-projection mutex across Sessions. The implementation scopes that coordination to the Core Session, gives each Conversation bounded control turns, and moves work that can wait onto bounded executors.

| Work | Assigned to | Verification |
| --- | --- | --- |
| Conversation ownership and conflict detection | Scoped-owner agent | Check disjoint footprints and conflicting requests |
| Asynchronous effects and original-operation custody | Effects agent | Hold an effect, inject late or duplicate outcomes, inspect reserved capacity |
| Independent stalled-handoff test | Proof agent | Complete a second handoff while the first remains held |
| Native Session integration and review | Coordinator | Exercise actual service boundaries, review cleanup and record observed results |

[Implementation plan](connect-orchestration-state-machine-plan.html#COS-03) · [Verification tracker](connect-orchestration-verification.html#progress) · [Previous reducer results](cos-02-progress.md). The full G6-058 matrix remains paused.

## Held handoff proof

A reached its real asynchronous worker entry and remained in `publishPending`. Its normal completion waiter was polled until pending. While both were held, B completed publication, notification, journal settlement, presentation and retirement in a disjoint Session of the same Conversation. Releasing A then completed the exact original ticket. A separate case exercised different Conversations.

In an isolated copy, holding the Conversation lock across the completion wait made B time out at the intended assertion. Restoring the source returned all 22 component tests in that run to green. The service-owner tests used a controlled publication backend. The local native audio fixture and Store checks have separate results.
