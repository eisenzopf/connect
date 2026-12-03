# COS-03 · Scoped control ownership and asynchronous effects

**December 2, 2026 · COS-03 is in progress.** A stalled publication allowed a second, disjoint handoff to complete in the same Conversation. The control-reader change cleared the initial and refreshed scene SQL refusals. The next native run completed both Session cases, then Conversation/Observe reached `Unknown` after Store had begun the original attempt. The final writer and deadline fixes are under verification.

[Review the proposed Rust runtime for 100,000 Sessions](connect-session-runtime-proposal.md) · [Open the local HTML version](connect-session-runtime-proposal.html). The proposal includes measured query work, latency targets, and the persistence boundary.

| Work | Assigned to | Verification |
| --- | --- | --- |
| Conversation ownership and conflict detection | Scoped-owner agent | Check disjoint footprints and conflicting requests |
| Asynchronous effects and original-operation custody | Effects agent | Hold an effect, inject late or duplicate outcomes, inspect reserved capacity |
| Independent stalled-handoff test | Proof agent | Complete a second handoff while the first remains held |
| Native Session integration and review | Coordinator | Exercise actual service boundaries, review cleanup and record observed results |

[Implementation plan](connect-orchestration-state-machine-plan.html#COS-03) · [Verification tracker](connect-orchestration-verification.html#progress) · [Previous reducer results](cos-02-progress.md). The full G6-058 matrix remains paused.

## Current verification on the Mac Studio

| Entry | Result | What ran |
| --- | --- | --- |
| Native audio handoffs | On `4203f30e`, 2 completed, 1 reached Unknown, and 1 did not start. The preceding `3f5c06eb` completed all 4 in 129.77 s with repeated scene contention. | One local server fixture runs Session/Observe, Session/Leave, Conversation/Observe and Conversation/Leave. Each verifies the original single effect, receiver roles and decoded audio in both directions and after planning-grant expiry. |
| Store controls | 59 of 59 passed on the control-reader revision `4203f30e` in 98.26 s. | Scope isolation, native custody, fresh and expired status, preflight refusal and recovery. The held-primary cases exercised original identification, context, principal, both scene reads and the prepared lease. They also exhausted the observer pool, cancelled the wait and revoked the original credential. |
| Connect Service | 36 of 36 passed on `4203f30e` in 1.34 s. | Two installed Services, same- and different-Conversation handoffs, Session role availability, capacity, cancellation, preflight retry and original receipt custody. |
| File APIs | 4 of 4 passed on `4203f30e`. | Two Gate 4 authorization, resume and deletion cases, a Gate 6 single-use attachment link, and a signed UCTP/2 named Task with upload, replay and byte read. |

## How a handoff uses the database

The reducer identifies effects and their original operation IDs. Today, the native Service schedules the handoff stages explicitly. COS-05 owns binding the signed command flow to the statechart. A handoff takes more than one SQL transaction because the server cannot know the physical outcome while it records the intent.

| Boundary | Work and concurrency |
| --- | --- |
| Admit and read | Store records the accepted intent. A bounded query-only reader captures the related inputs for each stage in one committed snapshot. It releases that snapshot before acquiring a grant, then reads again under the grant to catch cancellation, changed revisions or revoked credentials. The held-primary test verifies that command SQL can stay occupied throughout planning. |
| Prepare | Core prepares the selected media routes outside the Conversation decision turn, using the ports and codec formats from the established connections. An independent handoff can publish and settle during this wait. Store records the selected original effect in a short transaction under the required writer. |
| Activate and settle | Begin records the exact attempt before the physical cut. Current grants and the Session role protect the short compare-and-publish step. Store then records the observed physical outcome under the same IDs. An uncertain journal update can repeat without repeating the physical publication. |

The control readers, isolated-worker and receipt-custody checks exercise these boundaries independently. The native fixture observes their combined behavior with real audio. [Local results](#current-verification-on-the-mac-studio) · [Stalled-handoff check](#held-handoff-proof)

### Measured Store statement counts

Eight local Store handoffs on `4203f30e` used eight fresh databases. Each scope and outgoing role combination ran twice with three endpoints. The fixture traced the production Store calls on the command connection and the query-only readers. Each repeated execution of a prepared statement counted once. Physical media, status polling, command admission and fixture setup were outside the counters.

| Store interval | Read statements, min / median / mean / max | Write statements, min / median / mean / max | Transactions per handoff |
| --- | --- | --- | --- |
| Original lookup through completion | 5,163 / 5,255.5 / 5,255.5 / 5,348 | 31 / 36.5 / 36.5 / 42 | 18 BEGIN, 18 COMMIT |
| Prepare through completion | 3,880 / 3,968 / 3,968 / 4,056 | 31 / 36.5 / 36.5 / 42 | 8 BEGIN, 8 COMMIT |

Prepare and Begin accounted for an average of 1,025.5 and 1,097 top-level reads respectively. The initial and refreshed scene reads averaged 457.5 each. The prepared capture and the pre-Begin capture averaged 623.5 each. SQLite additionally reported averages of 399.5 nested read statements and 40 nested writes. Counts include read-only common table expressions. Each fixture's counts matched its independent repetition. The full application may do other work around these calls. Measuring time from handoff request to decoded media requires the live path. [Mac Studio counts and method](../../../cos-02-reducer/.local/cos-03/sql-statement-census/summary.json) · [Statement counters by stage](../../../cos-02-reducer/.local/cos-03/sql-statement-census/verified.log)

## Held handoff proof

Handoff A reached its worker and stopped at `publishPending`. Its normal completion waiter remained pending. In that interval, handoff B completed publication, notification, journal settlement, presentation and retirement for a disjoint Session of the same Conversation. Releasing A completed its original ticket. The other-Conversation test exercises the same guarantee. The test uses a controlled publication backend at the Service boundary.

An isolated mutation kept the Conversation lock through A’s wait. B timed out at the intended progress assertion. Restoring the production code cleared the failure. A separate mutation gave two Sessions the same role coordinator. Holding one then blocked the other. The production registry keys each coordinator by Session.

## Store and native isolation checks

The native handoff reserves capacity for the authenticated tenant, Conversation and original handoff record. Independent Services in a process share capacity. Each owns its own journal, workers and shutdown signal. Returning from a physical worker leaves its capacity charged until the original receipt settles. Retrying an uncertain journal write keeps the same effect attempt.

A held artifact upload allowed an unrelated SQL write while enforcing the tenant upload limit. The file cases cover credential revocation, deletion, same-ID replay, multi-chunk digest verification and reopening the installation after a child process died during upload. The worker reads hashes in 32 KiB windows. Append and publication acquire the SQLite writer only for their actual mutations.

## Latest focused results

Releasing capacity when a physical worker returned admitted one extra handoff during slow journal settlement. Dropping the uncertain attempt broke journal-only replay. Restoring the production behavior cleared both injected failures. Giving each installation its own process quota also reproduced over-admission. The machine-readable tracker retains each focused run, perturbation, source identity and output hash. [Attempt ledger](connect-orchestration-verification.html#progress)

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

A deterministic counter-test held the primary SQL mutex and required the original, context and principal to return before release. Replacing only the query-only checkouts with the primary connection reproduced the timeout at that assertion. Restoring the production reads passed. Separate counters reproduced failures for both the initial and refreshed scenes and for the prepared lease before Begin. In the corrected run all three scene reads returned the same authorized selection while primary SQL remained held.

The control-reader repair in `4203f30e` uses query-only SQL observers for initial and refreshed scene reads, original identification, context, credential and the prepared scene before Begin. A fresh committed snapshot validates the original under the current grant. The original deadline bounds observer admission. It must preserve the original grant, revision and expiry, keep admitted media independent of SQL, and finish with the fixture's immediate polling. COS-T09 resource and pressure qualification remains open. On the intermediate `3f5c06eb`, immediate polling completed all four native handoffs, but Conversation/Observe still needed 287 scene-read retries (280 initial and 7 refreshed), and Conversation/Leave needed 65. The subsequent `4203f30e` fixture recorded zero busy refusals at either scene read through the first three cases. The earlier failing trace on `c488fa41` has SHA-256 `80c149da7a14c9857f3e77a85058fc97c28fac90e8441456c8ff35304314fd29`. [Mac Studio trace](../../../cos-02-reducer/.local/cos-03/scene-read-sql-custody.log)

### Final writer after Store Begin

On `4203f30e`, Conversation/Observe advanced through planning and Store Begin. The journal recorded one effect, attempt 1 and submission generation 1. Reacquiring the writer for that exact attempt remained busy. The Store cutoff expired before the next Core compare-and-publish. The runtime still owned the unpublished cut, reported no Core failure, confirmed cleanup and recorded `Unknown` against the same IDs. The fixture stopped there. A diagnostic repeat on the same binary, with SQL timing enabled, passed all four cases in 121.35 s. The difference between the two observations makes the final writer sensitive to timing.

The last recorded wait still had 1,052 ms on its monotonic deadline. The handoff code rounded both the wall clock and the remaining duration to whole seconds before adding them. A counter-test reproduced a one-second loss in the stored deadline. Adding the remaining time first and rounding the projected deadline once passed the same test, retained the original lease ceiling and preserved an already elapsed cutoff. The Store writer and route sealing checks are being verified separately. [Mac Studio handoff log](../../../cos-02-reducer/.local/cos-03/control-reader-native.log)

## Qualification scope

These are local COS-03 component and integration checks. Signed event migration, complete SDK producer coverage, COS-T09 resource-pressure qualification, carrier throughput and the full Gate 6 matrix retain their own work packets and acceptance criteria.
