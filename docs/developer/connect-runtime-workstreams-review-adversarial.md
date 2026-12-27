# Workstreams RT-8 and RT-10: review by the adversarial validator

Reviewed on 27 December 2026 on main e19eb26ec51d39bfe852e453cabd1a22d0a1d780. This review covers only the two workstreams that I accept. The other twelve stay open; their notes on the [status page](session-runtime-migration-status.html) name what each still owes.

**How.** I looked up every linked test (85) and supplemental case (111) of all 14 workstreams in the confirming run on 7cec7255b, which has the same product code as main. All pass. I then compared each workstream's open note with evidence I can name, and planted faults to see whether the tests notice them. The faults were built locally and never pushed.

## RT-8 Status and views

- All 13 linked tests and 18 supplemental cases pass in the confirming run.
- The note's open point, the installed invitation after withdrawal, is RTEST-1077 (`public_sdk_stale_invitation_hint_grants_no_acceptance_after_cancel_or_membership_removal`). The independent validator accepted RT-8 on the condition that a planted fault makes this test fail. I ran it on main: it passes without a fault.
- Caught, each alone: a signed answer no longer needs an invitation that is still pending; removing the member does not reach the live Session; the roster keeps the removed member.
- Not caught alone: the Store lets a member through who is no longer invited, and the roster accepts a withdrawn invitation. Neither place was reached, because the check for a pending invitation refuses first. With both faults and that check removed, the late answer is still refused by another check, as a conflict. No planted combination let a withdrawn invitation be accepted.
- Not a condition: the test notices the missing check for a pending invitation by the error code only.

**Accepted.**

## RT-10 Session end

- All ten linked tests pass in the confirming run, bound to 7cec7255b by log digests. Item 008 is signed by both validators.
- I planted 17 faults in the runtime part at b46ff388b, an earlier commit of the same series. The runtime's tests caught 14, three of them by tests linked to item 008. Two change nothing, because another rule already covers them. One needs a test of its own: grace runs out while a device still has a public claim.
- Not a condition: that test. A live `session.ended` event may be lost, which the contract allows (best effort).

**Accepted.**
