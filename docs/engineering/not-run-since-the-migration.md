# Not run since the migration

On 29 December 2026 the owner decided that old proofs are no longer ported one by one: the effort
goes into a robust server and library, a fuzzer, and finishing the gates. The confirming run of
gate 6 therefore names only programs that run green on the frozen head or that prove a repair.
Everything taken out of it is listed here by name.

How to read an entry: **not known whether the product still does this.** An entry is not a claim
that the behaviour is gone, and it is not a claim that it works. Nothing on this page counts as
passed anywhere: the check of the named evidence prints these as "NOT RUN", and a row of the
top-down document whose only proof is listed here reads "not run since the migration" on the row
itself.

A name leaves this page in one of two ways: its test runs green again on a head (then its line in
`scripts/fixtures/named-evidence-exceptions.tsv` goes and the run counts it), or the behaviour is
proven another way that the entry then names.

The lines in the exceptions file that point here need the owner's decision and both validators'
signatures. The check fails when a line of kind `not-run-since-migration` or `no-fault-fails-it`
names something this page does not hold.

## Whole programs not run

Program in backticks, then what it was proof of, and the gate that first accepted it.

(none listed yet; filled from the result files of the run on the frozen head)

## Single tests not run

Program and test in backticks, then the sentence the test stood for.

(none listed yet)

## Tests that run but are not evidence

A test here passes, and no planted fault could make it fail. It proves nothing and is printed as
"PASS, NOT EVIDENCE".

(none listed yet)

## Proofs about rights and secrets that should come back first

Named by the independent validator as unsafe to leave unproven before a release to carriers. Each
needs one test on today's server or the name of a green one.

- an export holds only the selected agent's authority and no operator or provider secret
- revoking the current credential ends sound and picture and a replay cannot recreate them
- a durable session end stops both streams and refuses a stale attachment
- edited display metadata cannot retarget a teardown or lose owned routes
- a server restart reconciles live video without resurrecting media or losing context
