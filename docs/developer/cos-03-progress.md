# COS-03 · Scoped control ownership and asynchronous effects

**December 2, 2026 · Local owner isolation and immutable upload verification passed. Native integration in progress.** The audited server shared one native role-projection mutex across Sessions. The implementation scopes that coordination to the Core Session, gives each Conversation bounded control turns, and moves work that can wait onto bounded executors.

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


## Store and native isolation checks

Seven artifact tests passed on the Mac. One held a verified upload before publication and completed an unrelated SQL write. The same tenant's second upload hit its capacity bound. Other tests revoked the credential, deleted the candidate, replayed a rejected original operation, and checked a digest spanning several chunks. The tests exercised both in-memory and durable storage.

The native Session registry passed a separate counter-test. Holding Session A allowed Session B to acquire its own role coordinator. Giving both Sessions the same registry key made B fail. Restoring the Session key cleared that failure. The reducer regression suite also passed all 35 tests.

The final owner module passed 26 local tests. Reintroducing a wait under the Conversation turn or giving each installation its own process quota reproduced the respective failure. Service installations now share quota accounting while retaining their own journals, worker lifetimes and shutdown signals.

The wider Store checks passed 18 artifact tests and 17 native handoff custody tests. They cover reauthorization before returning file bytes, the first actual database mutation, the original effect ID after an uncertain outcome, and restart. The signed native handoff and decoded-audio fixture is still pending.
