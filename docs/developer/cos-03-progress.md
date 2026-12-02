# COS-03 · Scoped control ownership and asynchronous effects

**December 2, 2026 · Owner isolation, file transfer and original-receipt recovery passed locally. Signed native verification is in progress.** The audited server shared one native role-projection mutex across Sessions. The implementation scopes that coordination to the Core Session, gives each Conversation bounded control turns, and moves work that can wait onto bounded executors.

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


## What runs in production

The native signed handoff reserves capacity using the authenticated tenant, Conversation, and original handoff record. Independent Services share process and tenant limits and keep their own journals and shutdown signals. The native planner and its SQL route lookups run on bounded blocking work. The final Session turn takes already-verified routes, rechecks the original revision and grant, and publishes. Retirement of the old private group runs after the turn releases its guards.

A physical worker and an outstanding receipt have different lifetimes. Both stay bounded. A slow journal write keeps the original reservation charged. An uncertain handoff can retry its journal update from the exact original attempt. The full migration of signed statechart event producers and SDK behavior belongs to the later work packets.

## Latest focused results

| Local check | Observation |
| --- | --- |
| Original completion held | All 29 service-owner and effect tests passed in the final isolated module. Holding the Conversation lock across the wait made the other handoff time out. Restoring the source returned 29 passes. |
| Receipt and physical worker lifetimes | All 13 executor tests passed. Releasing capacity at physical return allowed an extra admission. Dropping the uncertain attempt broke journal-only replay. Each mutation failed its intended test. |
| File and native-custody cohort | All 37 Store cases passed. They include a child process killed with an open upload, recovery after reopening the installation, cancellation before the first database mutation, and retry with the original route Writer. |
| Original uncertain attempt | The integrated Store test acknowledged the same uncertainty twice and counted one effect attempt. |
| Linked Connect Service | All 33 tests passed, including two real Service installations, both held-handoff scenarios and the native planning/role-boundary check. |
| Signed native audio | Both Session handoffs completed and decoded. Conversation/Observe stopped before the first effect on two runs. Conversation/Leave had no result in those runs. |

The artifact worker streams hashes through 32 KiB windows and performs file work outside the Store command writer. Authorized append and publication still serialize at SQLite. The local tests establish behavior under the injected stalls. Carrier throughput and the Gate 6 matrix have separate qualification.


## Live Conversation handoff investigation

The signed native fixture runs Session/Observe, Session/Leave, Conversation/Observe and Conversation/Leave in that order. The first two completed with decoded audio. In the third case, the worker returned `authority-busy` and stopped. The journal still showed `Accepted`, revision 0, with zero effects. The fourth case never started. The independent owner tests above pass for both scopes.

In an isolated diagnostic copy, delaying only the first status read by one second let the exact Conversation/Observe handoff complete and decode. Media continued throughout. The original test keeps immediate polling. We are correcting status-read admission and the handling of transient refusal before the first effect, and will verify the unchanged polling fixture.

Four local server/file regressions passed using the existing production libraries. Two historical Gate 4 cases and one Gate 6 attachment case required current HTTP Conversation and Message setup. A separate signed UCTP/2 case exercised named Task upload, original-operation replay and byte reads.
