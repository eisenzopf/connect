# Decision of 28 December 2026: stop porting old tests, keep the repairs, add a fuzzer

This page records a decision of the project owner, Jonathan, about how Gate 6 is finished. It is a
record of the decision and of its consequences. It is not a statement of test results.

## The owner's words

All times are UTC, 29 December 2026 (the evening of 28 December in the owner's time zone).

> I’m less worried about porting tests and more worried about having a robust server and library
> with a good fuzzer. If you’ve found good errors to fix we can drop the back porting of tests and
> refocus on getting to finish gate 6 and 7 and preparing a release for testing with carriers.
> Thoughts?

(00:22:11)

> Go. But document the decision. Is gate 7 the last gate?

(00:23:22, in answer to the proposal summarised under "What is kept" and "What is dropped")

> Yes we want to finish all gates and release for testing with a fuzzer.

(00:24:18)

## What is kept

- Every product repair that the work on old tests has found. Each repair lands with one test that
  fails without it.
- The Gate 6 configurations and everything the confirming run executes.
- The follow-ups page, [gate-6-follow-ups.md](gate-6-follow-ups.md), with its rules unchanged.

## What is dropped

- Porting, one by one, the proofs of Gates 3 to 5 that entered through interfaces the migration
  retired.
- Porting or repairing the unit tests of the storage library that have been red since the
  migration.

A test of these two groups is still ported when it is the one proof of a product repair.

Nothing is deleted by this decision. The test files stay in the repository. Deleting source needs
the owner's word each time.

## What is added

- A fuzzer for the server and the libraries, as its own piece of work. Killing the server at
  arbitrary moments and restarting it is part of that work.

## The caution

A test that is no longer ported proves nothing today. A capability of an earlier gate whose only
proof is on the list below may be broken without anybody knowing, until the fuzzer or a trial with
a carrier meets it. The list says "not run since the migration" and must never be read as
"passing".

## Where the list is

[gate-6-tests-not-ported.md](gate-6-tests-not-ported.md) names the tests and test programs that
are not run since the migration. A thread that stops a port adds its tests there.

## Linux evidence decision, December 29, 2026

In the Connect release conversation the owner approved exclusions only for retired
or platform-inapplicable checks, with each reason documented. Every current contract
and regression remains mandatory. Keep the original test identities and report a
remaining Linux obligation separately, even when a historical driver cannot run.
[Review the Linux decisions](gate-6-tests-not-ported.md#linux-arm64-platform-decisions).
A failure, ignored test or unported interface by itself does not qualify for exclusion.
