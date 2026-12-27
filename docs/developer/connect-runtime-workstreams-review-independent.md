# Workstreams RT-8 and RT-10: review by the independent validator

By the independent validator, 27 December 2026, on main e19eb26ec. Taken from its record of that day (validator-reports/workstreams/RT-0-to-RT-13-independent.md in the project files); only the two workstreams it signs are here. Its condition for RT-8 was met the same day: the adversarial validator planted five faults against RTEST-1077. Three were caught, each alone; the other two were never reached because an earlier check refuses first, and no combination let a withdrawn invitation be accepted (see [the adversarial review](connect-runtime-workstreams-review-adversarial.md)).

## How this was checked

- Run by script: every linked test of every workstream (connect-runtime-workstreams.json, 85 distinct) and every supplemental case (connect-runtime-supplemental.json, 111) was looked up in the confirming run on 7cec7255b (signoff-runs/7cec7255b/confirming/, summary and raw logs). All pass there. Product code on main is the same as 7cec7255b.
- Read: each workstream's status text and "next" note on session-runtime-migration-status.html, and the last independent review per workstream (connect-runtime-review-alignment.md, 21 December), which names what each one still needed.
- Not done by me: no new test run, no media or load measurement. The confirming run is the builder's on the Mac.

A linked test passing is not the same as the workstream being done. "Done" needs the behaviour the note asks for, shown by a test or a record, and two reviews.

### RT-8 Status and selective views
- Proven: all 13 linked and 18 supplemental pass. The note's one open point, "the installed invitation after withdrawal", is RTEST-1077 (public_sdk_stale_invitation_hint_grants_no_acceptance_after_cancel_or_membership_removal), which passes and covers both stale cases the 21 December review named (cancel and membership removal). Zero-SQL reads are shown by the mixed_order and observation_routes cases.
- Owed: nothing named in its note.
- Sign: yes. My one condition, that RTEST-1077 fails when the withdrawal check is removed, was met by the adversarial validator's planted faults; I only read the test. Not a condition: the test notices one of the faults by the error code only.

### RT-10 Session end
- Proven: all ten pass on one head: RTEST-470, 471, 772 (missing joins, crossed attempts, restart), 831 (signed end recovers one receipt and one event through HTTP and restart), 832, 835, 836 (withdrawn and readmitted members), 839, 1240, 1246 (lost replies with a failing downstream). That is every test the 21 December review asked for.
- Owed: its note asks only to bind the results to the reviewed source revision and to obtain both acceptance records. The confirming run binds them to 7cec7255b with log digests, and item 008 (Session end) is signed by both validators on main.
- Sign: yes. One thing stays listed elsewhere and does not belong to this note: "an end waits behind a refused save" (P2, after the items). Also owed beside it, not blocking: a test for the grace period running out while a device still has a public claim (found by the adversarial validator).
