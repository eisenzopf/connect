# COS-03 · Scoped control ownership and asynchronous effects

**December 2, 2026 · COS-03 is in progress.** The Mac Studio reproduced contention in two additional Store reads while a signed client held the original handoff status open. The corrected reads returned the original and its context in 1.65 ms and 1.42 ms. All 53 linked Store checks passed. The linked Service suite passed 36 checks, including two disjoint handoffs sharing a Conversation. In the four-case native fixture on `c488fa41`, both Session cases passed, Conversation/Observe stalled, and Conversation/Leave did not start. A trace localized the stall to Store SQL reacquisition during planning. Local verification of that fix remains open.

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

The fixture runs four signed handoffs in order. On the pre-fix libraries, Session/Observe and Session/Leave completed and the peers decoded the expected audio. Conversation/Observe stalled on two runs. The journal showed `Accepted`, revision 0 and zero effects after the worker returned `authority-busy`. Conversation/Leave had no result on those runs.

A focused reproduction held the source code, live audio and original fixture scenario constant. Immediate polling reproduced the stall in 21.77 seconds. Delaying just the first status request by one second let the Conversation/Observe handoff complete with decoded audio in 24.89 seconds. The committed fixture retains immediate polling.

| Cause | Fix in the native server path | Local evidence |
| --- | --- | --- |
| A fresh handoff's status read acquired identity and Conversation write authority and opened an immediate SQLite transaction. The caller polled every 20 ms while the cold planner needed those resources. | Both signed and legacy Get now use read authority and a deferred snapshot for a fresh, unclaimed Accepted handoff with zero effects. If expiry crosses during observation, recovery must acquire a fresh writer. | Two Store tests held the real status grant, admitted the planner, verified an independent SQL writer could proceed, and forced expiry between admission and the read. Both passed. |
| The worker exited on transient preflight contention and could leave the original Accepted with no result or effect. | The supervisor retries read-only work within one 30-second scheduling deadline. A failed Prepare can re-enter only after an authenticated read confirms the same record is still Accepted, uncancelled and has zero effects. A scheduling timeout records `preflight-timeout` only on an exact, currently authorized, unclaimed original with no effect. Existing publication and settlement custody handles a possibly submitted effect. | Four Store preflight tests passed, including the client-visible timeout and protection of prepared, begun and uncertain originals. Three supervisor tests passed. Restoring the old one-shot Prepare behavior failed two checks. Restoring the fix passed all three again. |
| Native origin and context lookups both acquired broad write authority to read the original handoff. A signed status reader could still stall these two stages after the status and supervisor fixes. | Both lookups now acquire shared read authority scoped to the original. Each verifies its current credential, operation, unmodified command and expiry. Prepare, publication, cancellation and settlement retain their mutating grants. | Holding the same signed status read made each lookup return `authority-busy` after 2.00 seconds on the old code. The corrected origin read returned the same record ID in 1.65 ms and the context matched in 1.42 ms. Wrong or revoked credentials, a changed command, a different original, cancellation and expiry were refused. All three focused tests passed. |

The previous 33-check Store run includes the two status and four preflight checks and also exercised signed peer-operation scopes and native return recovery. Tests that read the public operation record checked its original ID, effect count and expiry. The scheduling cutoff does not change the stored operation expiry.

### SQL contention during planning

After the status-reader and supervisor fixes on `c488fa41`, both Session-scoped cases completed and decoded the expected audio. Conversation/Observe still stopped with its original record Accepted and zero effects. Conversation/Leave did not start. The controller submits the handoff over canonical HTTP. The fixture then reads the same operation directly through Store every 20 ms while the native peers continue sending audio. The signed Get tests above exercise a separate supported entry.

In the traced Conversation/Observe case, 506 of 531 initial scene-read refusals over 15.01 seconds fell inside the status reader's primary SQL scope lookup. The planner read the scene to determine required authority, released SQL to acquire the scope grant, then tried to reacquire SQL to validate the scene. The status reader had taken the available connection. A failed reacquisition discarded the expensive first read and restarted the sequence. The longest recorded SQL hold in the interval lasted 12.10 ms. The one successful second capture encountered the same contention on the subsequent scene refresh.

The repair under test gives both control-plane reads a bounded opportunity to regain SQL under the original deadline. It must preserve the original grant, revision and expiry, keep admitted media independent of SQL, and finish with the fixture's immediate polling. COS-T09 resource and pressure qualification remains open. The complete local trace has SHA-256 `80c149da7a14c9857f3e77a85058fc97c28fac90e8441456c8ff35304314fd29`. [Mac Studio trace](../../../cos-02-reducer/.local/cos-03/scene-read-sql-custody.log)

## Current verification on the Mac Studio

| Entry | Result | Scope |
| --- | --- | --- |
| Store control regressions | 53 of 53 passed on `3f5c06eb` in 89.49 seconds | Includes the 3 new native metadata tests, current and stale signed Get, original preflight, custody and peer-operation controls. In this run the original and context reads completed in 1.67 ms and 1.43 ms under the held reader. |
| Linked Connect Service | 36 of 36 passed on `c488fa41` | Includes two Service installations, two held-handoff scenarios, a stalled Store read with the Session role still available, and three supervisor tests. The subsequent read-grant change is confined to Store. |
| Server file APIs | Four of four passed on the previous linked libraries | Two Gate 4 resume, authorization and deletion cases, one Gate 6 single-use attachment link and one signed UCTP/2 named Task upload with same-ID replay and byte read. |
| Native handoffs | 2 completed, 1 failed, 1 unstarted on `c488fa41`. Verification of the SQL repair is pending. | Exercise Session and Conversation scope with Observe and Leave on immediate status polling. Verify decoded post-cut audio, original receipt, one effect and cleanup. |

Product commit `c488fa41bd80f2fbdf683bd6c87b1b14fa6bb0f7` contains the status-reader and preflight-supervision fixes. Commit `3f5c06ebe516d15f1bed4006926931bad403dd89` adds the native origin and context fix. The tracker lists an output digest for each Store and supervisor challenge result. These are focused COS-03 checks. G6-058 remains paused.
