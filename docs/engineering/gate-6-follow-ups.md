# Gate 6 follow-ups and recommendations

Items that the Gate 6 reviews set aside for a later time, each with what it is, when it is due and
who owns it where an owner is named. The page is a list to work from, not a statement of results.

Rules of this page:

- No item narrows the approved scope of Gate 6 or of an earlier gate. An item is a new test, a
  defence, a measurement, a sentence in a contract or guide, or a recommendation for the owner.
- The owner moved the remaining pre-merge work to main on 29 December 2026 UTC. It stays
  open until verified. After the freeze only tests, text and measurements can still land.
- An item leaves the page when its change is merged; the commit that closes it removes its line.
- The page may change after the Gate 6 head is frozen, so that entries can still be added. It is
  named in the list of files that may differ from the frozen tree.
- Items about calls that come in from the telephone network are described at more length in
  `docs/developer/future-incoming-calls.md`. This page keeps one line for each so that nothing
  is listed in only one place.
- A line marked *private* has its detail in the private review reports, because the detail touches
  security. It is listed here so that it is not forgotten.

Sources: the two independent reviews of the Gate 6 repairs (27 and 28 December 2026) and the
contract and test maintenance work of the same days.

See the [v0.1.1 Linux candidate tracker](../releases/v0.1.1.md) for current verification.

## Integration on main

The [integration merge](https://github.com/eisenzopf/connect/commit/236339d3d8cae903fa4abdcfa9f6b50e27a32735) includes
Gate 6 through `3259e8457` and the runtime tests from [PR #40](https://github.com/eisenzopf/connect/pull/40).
The merge does not close Gate 6. The [refocus decision](gate-6-refocus-decision.md) and
[list of tests not ported](gate-6-tests-not-ported.md) still apply. Preserve historical results
under the revisions and platforms that produced them.

At the merge, dependency preparation verified the pinned sources and all 842 patches.
The orchestration ledger check passed for 63 requirements. The batch review check linked
two reviews for each of the 28 migration items. These checks cover files and review records.

- [ ] Reconcile the [master index](../developer/connect-top-down-validation.html) with the
  merged sources. The first failure of `check-top-down-validation.py` is the transaction
  reference to `StorePeerAuthority::identity` in `crates/connect-service/src/peer_authority.rs`
  (recorded line 858, now 924). Run the full check again after reviewing the mapping.
- [ ] Recheck CHANGE-03 and RTEST-005. The first failure of `check-runtime-edit-plan.py`
  is the Python SDK history test in `sdk/tests/test_python_sdk.py` (recorded line 250, now 254).
- [ ] Requalify the affected evidence in [the supplemental register](../developer/connect-runtime-supplemental.json).
  `check-runtime-workstreams.py` stops at video retirement. A comparison of all recorded
  source digests found changes in six groups covering video retirement, consultation authority,
  contact pairing and snapshot, committed roles and retained signers, handoff recovery and
  rollback, and signed speaker and device handoff. Retain the original results until new
  evidence is reviewed.
- [ ] Complete the repairs and reviews below, then run the [Linux confirming commands](../../scripts/fixtures/confirming-run-commands.txt)
  on one frozen revision and record the final named-evidence result. Neither the confirming run
  nor the separate [G6-058 Linux matrix](../developer/gate-6-matrix-execution.md)
  (16 configurations, 216 checks) ran as part of this merge.

<a id="before-main"></a>
## Open work carried onto main

Device moves and browser calls
- A cancel that is lost while a switch is planned again: a failing test first, then the repair.
- A move with video: a server test for a refused old camera name; a unit test at the proof step for
  each person; one sentence in the pairing source.
- A device whose role changed after it was moved: its camera.
- A takeover after the server ended the talk: `ended_at` uses the record's time (P3).
- Device replacement: a contract sentence and an SDK guide rule that a move with a mapped picture
  names the person the mover watches, and that the server refuses otherwise at submission with its
  own reason. What a mover names who watches several people needs a recommendation.
- Two browser tests: a ready step answered busy followed by a real revocation; the database held for
  two seconds across a move with sound and picture.
- The device-move test with a held database, tightened so that the new device speaks during the
  hold, with its two planted faults.
- A test that turns red when only the switch question is removed; the fault "alone" at the switch.
- Coverage by current tests for eleven outdated browser move tests.
- A stream selection with ephemeral storage while another writer holds the database for longer
  than the journal worker's busy timeout of five seconds: a test. Shorter holds are tested; the wait
  there is SQLite's busy handler, which sleeps in 20 ms steps.
- The [stream worker review](../developer/stream-selection-routing.md) found no fresh
  selection producer for `ledger_stream_worker` on a mounted server. Check the listed
  cleanup candidates against retained receipt replay and the shared ICE and Data paths.
- On that same Store path, a control that Core refuses records its result only if the conversation
  is free at that moment (`CapturedStreamOutcome::settle`). Running media can keep it busy, and the
  control then stays unfinished. Data messages wait for a limited time instead. Connections with a
  Session offer do not use this path. Remove the path, or let it wait the same way.
- The move refusal code named in the contract as the code sends it.
- A test of the settled stream revision when a private candidate is revoked; "selection withdrawn"
  at the last step, one test.
- The limit "the Rust client takes one picture" in the guide.

Consultation, takeover and joining again
- The takeover repair: its two server tests once on the frozen head; the example's takeover journey
  (G6-076) run with a takeover.
- A consultation after somebody joined again; a consultation after a device move; the comparison of
  the "unknown" outcome.
- The rule about the person who stays, in contract and guide, with the refusal at submission.

Phones
- A second phone call after a hang-up, and after a hang-up while answering: a test.
- "Offered exactly once" after a retried answered invite: an assertion.
- A private consultation call to a phone: a statement and a test of the refusal, or a stated limit.
- A server restart while a private consultation waits beside a phone to which a call was moved: a test.
- The media gap of a move to a phone: one measurement with a bound.
- A moved phone: a test of its route account expiring during the call; a check of the BYE in the
  removal test and a stated limit for a later joiner's sound to a moved phone.
  The [tone guide](../developer/telephone-replacement.md#tones-after-the-move) covers delivery
  in both directions and the effect of a failed signal subscription.
- Whoever joins a call after somebody moved to a phone does not hear that phone, and the phone does
  not hear them: the sound of a move is fixed between its two people at the switch. This is so for a
  person and for a hosted assistant. A person who asks for the sound is refused with
  `incompatible-capabilities`; an assistant reports the same word in its status and in the server's
  log. An assistant who was the other end of the move keeps hearing the phone. When the person who
  was the other end leaves, the phone is hung up, also with others invited. Recommendation: first
  a rule for who may hear a phone they were not there for, then one way for everybody who joins later.
- A phone's route account cannot be renewed while the server runs: a contract sentence, and how
  long the account lives.
- A called phone and a moved phone answer differently when their route account loses one right while
  the call lives: the called phone stays connected and loses that right, the moved phone is hung up.
  No public call can narrow a live account today. Settle one rule before one can.
- The record g6-058-mp04-established-sip-publication.json describes runs in which the test
  known_sip_cut_revoked_during_projection_outage_retires_without_programme proved that the move ends
  `unknown`. Today the switch comes before the save, and the test of that name proves that the phone
  is hung up while saving fails and that the move then reads `completed`. The record stays as it is.
- Two contract sentences that widen the device-move rule beside a called phone: they need the
  owner's approval before the contract changes.
- A role lowered and raised again after a move between two phones; the wording of the refusal; a
  person joining again after their phone hung up.
- After a moved phone hangs up, the person's leaving is saved and the call can end. The repair is
  part of Gate 6; owed here is its measurement once it exists (see Measurements).
- Everybody has hung up and one person comes back alone within the time to come back: the call still
  ends, unless their device only sends. This is the written rule in
  the [native lifecycle profile](../../contracts/native-lifecycle-profile.md); changing it needs the
  owner's decision. `telephone_moved_hang_up.rs` records it for native devices. Browsers were not run.

Contracts and guides
- The refusal name for an unsupported feature in the contract against the code
  (`unsupported_feature` / "unsupported-operation") (P2); a limit check under the test feature that
  sits inside a product path (P3).
- The read limits (2 s, 250 ms, 3 plans) written into the contract and the SDK guide; a server-level
  test for "sources changed".
- The roster `state` of a Session participant: the contract section "Who belongs to a Session" and
  the SDK guide section "Who is in the call right now", with a test behind every value, a test that
  a person whose only Connection is still `preparing` does not count as in the call, and one planted
  fault that turns the test red.
- The signed status read of a handoff covered like the other reads.
- The comment "so this ends" in the repair of a returned group corrected.
- A clearer result code for a move that ends because the people in the call changed (today
  "credential-revoked" or "refused").
- Two sentences for `contracts/connect-operations.md`, to main with the owner's yes: "A command
  refused before admission leaves no record under its operation id: sent again under the same id
  when the reason no longer holds, it is admitted as a first attempt, and every later repeat
  replays that one result. A caller must not rely on a refusal being repeated." and "A membership
  command is admitted when its decision is accepted; a decision that refuses it (conflict, closed
  Conversation, invalid request, no room) is a refusal before admission."
- A data send that the Store's admission refuses for its media profile (`unsupported-media-profile`,
  `crates/connect-store/src/peer_authority/native_data.rs`) reaches the client as 403
  `auth/forbidden`, because admission has four answers only (`contracts/connect-uctp.md`, "Installed
  Store policy admission"; `store_error` in `crates/connect-service/src/peer_authority.rs`). The
  contract does not say that an unsupported profile at admission is a permission denial, and its
  handler list answers a missing feature with 501. Either one sentence in the contract that says so,
  or the refusal shown as 501 `unsupported/unsupported_feature`; with a test of the answer.

Measurements
- Database statements of a first call out to a phone with its hang-up, by the method used for a move
  to a phone (measured there: no statement in the main database, 17 in the durable journal).
- The hang-up of a moved phone, measured once up to the saved fact that the person left, with the
  main database's statements printed (six empty transactions were seen and are to be explained).
- The whole measurement once more on the frozen head.
- Seven transactions save more than their plan. They stay open as named deviations in the transaction
  closure plan, each with its reason. Bring them down to the plan: a setting without a device (TX-006)
  and a quality interval (TX-019) in three appends instead of one; a network restart in five instead
  of three, and its result is addressed to nobody (TX-007); an earlier choice that the server applies
  by itself in three instead of two (TX-008); a private consultation and its return (TX-010); a
  handoff (TX-011); an assistant that joins or leaves (TX-025).
- A handoff and an assistant that joins read the Store again in every turn of a stage (up to 18
  turns of three statements, and 3 turns of six). Read each fact once per transaction and pass it on.
- A handoff writes three delivery rows for its steps "reserve", "begin" and "applied", which only
  tell the issuer that it is still being prepared. Remove them.

Saved notices beside a change of members
- The chart's ORCH-MEMBER/identity-revoked carries `notify.membershipFact`. Outside a call the
  product saves the revocation and no such fact. Name the fact or take it out of the chart.
- After a committed change of members the call's list is read again for 30 seconds, and after that
  only at the next committed change. If no change follows, the notice waits for the next start.
- A device move that is confirmed between a committed change of members and the reload of the
  list checks the list's generation and not that it is current (`topology.rs`, `stage_movement`),
  so its saved row can still name the person who is out among its recipients.
- The server keeps every saved call in memory, and the member list of every conversation that ever had
  one, and reads all of them at each start. An ended call needs the list: it says who may still read
  the call, and a removed person loses that right through it. Load ended calls only when somebody asks
  for them. Measured with a development build: 10,600 conversations with one call each, 63 seconds.
- A call that was answered and whose two devices vanish before any sound was heard gets no deadline, as
  long as both people are still in it. Somebody has to leave or end it. A deadline needs a rule in the
  contract first.
- A call that nobody had answered when its caller was removed stays open if an earlier version saved
  that removal. A manager can cancel it.
- A new call that was refused before it was saved keeps its name and an empty place in memory until the
  server stops, so that the same call can be made again. It uses up none of the allowed calls, but the
  number of such names has no limit of its own. Forget them after a while, or with their conversation.

Checks and records
- The four contract checkers that are red on the integration branch are brought to green in the one
  recording after the confirming run, each run to green and not to "same message as before".
- The comparison of the test programs that the confirming run does not name, pre-merge main (`85ee936a2`)
  against the frozen revision, is kept as a file of test names per program.
- The fixture lists of the replacement-switch check follow the current test programs (the check
  itself is not changed).
- Tests that were repaired or added for Gate 6 run once on the frozen head: the media watcher's
  three tests; the renewal tests with the rotation test; the consultation answer program; the first
  run test; the crash recovery test; the two server tests; the numbered revocation series; the signed
  private readiness tests and the reserved-and-withdrawn conformance cases; the browser cancel test;
  the two agent-leaves tests; the full movement test; the test that a signed owner ends only the
  adopted WebRTC successor; the service library tests, the canonical WebTransport and runtime
  programs and conformance.
- Checks of the diff that precedes the confirming run: the digests of `session.consult` and
  `connection.offer`; `answer_consultation` named in the contracts; the text of consultation steps
  9 and 12; the digest of the private consultation contract; the four feature-gated tests; a class
  for every test file that no run names; the import errors of two examples explained; the wording
  on effects of an operation; the roster rows and anchors.
- A log of a real ARM installation; the Firefox runs on ARM; the category of the recorded failure
  patterns RA-F02 and RA-F10, and RA-F11.

Calls that come in
- A private talk and a takeover with a caller who called in: tested; a red one is a fault to repair.
- A call lasting over an hour, with its session checks.
- The real carrier call repeated on the frozen head.

Store unit tests ported off the old device-move set-up (28 December)
- Binding a snapshot to its original source checks expiry three times
  (`peer_authority/connection_media.rs`, `bound_to_original_source_with`). The test
  `unary_snapshot_refuses_expired_original_without_renewing_live_publication` turns red only when
  all three are removed. One test with an original that expires before the fresh snapshot does.
- A lifetime snapshot refuses a foreign origin by lineage, device, credential and key
  (`lifetime_snapshot.rs`, `observe_original_generation`). A signing key belongs to one device and
  that cannot change (`peer_signing_keys`: `key_id` is the primary key, the owner is immutable), so
  with an unchanged credential the device clause is redundant by construction. After a credential
  was renewed the key is not compared: one test with a renewed credential from another device,
  which only lineage and device refuse.
- Retiring an established connection (`settle_native_offer_cleanup_with_wait`) waits while the same
  person holds a snapshot proof for another conversation. Name the line that wakes the wait when
  that proof is released, and either say why a proof for another conversation holds this
  retirement or narrow the scope it takes.
- "A fresh media read is refused after the conversation is closed" was asserted by a Store test
  through a Store close, which the Store no longer performs. Today's proof is
  `production_native_conversation_close_ends_its_live_session_and_sound_and_blocks_new_work`
  (gate6_canonical_runtime): after the close no sound arrives in either direction, and a member on
  a fresh connection cannot join the closed call.

## Before the release

- A device move while somebody else switches a stream off or on: the move goes on with the changed
  call instead of ending as a conflict (today it ends and is asked for again).
- SDK: a busy answer to the renewal of a live subscription is retried inside the lease; an event
  reader does not end for good on a refusal.
- The durable writer runs the innocent jobs of a returned group again itself, so that no caller needs
  a repeat (today: a bounded repeat where the control is accepted). The same for `connection.offer`.
- Verify both directions of phone tones on the frozen candidate. At `2aa20eb2d` the
  [mounted Linux tests](../releases/v0.1.1.md#december-29-follow-up-checks) passed, including
  the first tone after a move and the refusal when the phone lacks send permission.
- Verify `finalize_record_outcomes` refusal codes on the frozen candidate. At `2aa20eb2d`
  the [busy writer test](../../crates/connect-service/src/canonical_records/tests.rs#L1614)
  verified the authority refusal, a wake on release and storage of the same pending intent.
- A storage fault at the moment a first call out begins to dial: one Store or service test.
- The signed read taken inside its admission attempt (today a short wait beside the lease).
- SDK: busy reads are repeated, with a sentence in the guide.
- A lost cancel during a second switch plan.
- A move to a phone in a call of three people is refused before dialling (today after the answer).
- A phone that stamps its sound unevenly loses frames.
- An old device speaking after a sign-in renewal.
- A warning in the server's status before a phone's route account expires.
- `connect setup demo` and the documented `connect voice-route` refuse on a current installation.
- The wording of the release notice; the list of public error codes.
- Hosted assistant: text written in the conversation during a call reaches the running provider
  call. Today a call gets the text that exists when it is created; the lower-level update exists and
  has no caller in the server. This is a later capability, outside what G6-044 asks. Two tests say
  what it must do and fail until it exists. They are the test program
  `connect-server` `behaviour_assistant_written_text`, which the confirming run does not run:
  `written_text::the_same_call_goes_on_when_someone_leaves` and
  `written_text::two_people_who_join_together_get_one_new_call`. The change that builds the
  capability moves them back into `behaviour_assistant`.
- Handing on a person whose call was moved to a phone: somebody moved their running call to their
  own phone, and the other person then hands them to a third person. Today this handoff is refused
  (`docs/developer/native-handoff.md`, "These are refused"); a handoff beside a phone that the
  server called works. No contract sentence promises it yet, so the change that builds it also
  writes that sentence. Jonathan decided on 2026-12-28 that it is built beside the gate 6 run and
  lands before the release for carriers. One test says what it must do and fails until it exists.
  It is the test program `connect-server` `behaviour_telephone_moved_phone_handoff`, which the
  confirming run does not run:
  `moved_phone_handoff::a_person_whose_call_moved_to_a_phone_is_handed_to_someone_else`. The
  change that builds the capability moves it back into `behaviour_telephone`.
- Hosted assistant: the reason it stopped, readable by an application for the causes that lie
  before any provider is asked (`assistant-not-assigned`, `reachability-refused`, the host's own
  credential). Today the word is in the server's log and the host's status; a failure at the
  provider is in the delivery receipt. The form to build: one reason field in the append that
  retires the assistant's connection, so that no extra write is made, shown on the connection item
  of the snapshot. It touches the ledger row (`connect-store`
  `authority_writer_boundary/phase_ledger/scoped/retirement.rs`), the snapshot's connection item,
  the contract text, the schemas and the SDK parity rows, and its contract text needs the owner's
  yes. The word must not tell a member which right somebody lacks.
- Hosted assistant, two recommendations about the delivery receipt a member reads when the
  provider fails. Where no request left the server at all (the provider could not be reached) a
  definite `failed` would let an application try again safely; today the receipt says `uncertain`
  with the problem `unknown`, as it does when a request may have arrived. And whether a member's
  application should get the provider's closed word (today only the operator has it, in the log and
  the host's status), and in which field. Both change the receipt's contract.
- Hosted assistant: somebody whose sound arrives later is added to the running provider call in
  place (today the call is renewed, so two people who connect one after the other cost two provider
  calls).

- Every journal commit moves the progress counter that wakes an unsaved result. Review before the
  release whether each commit is a fair sign that writes work again.
- A `connection.offer` whose readiness cannot be saved still holds the commands of its physical peer
  until a later save. The steps after it need the signed offer. Decide on an early answer for it.
- A sign-in cannot be renewed on a connection while a result of it is unsaved; it is answered
  `authority-busy`, and that refusal earns the result one more attempt. Decide whether the renewal
  may pass, as `connection.end` does.
- While a mute, hold or codec result is unsaved, a handoff or private consultation that starts from
  this connection can be refused, because the Store still knows its older stream revision. The next
  try works once the result is saved.

## After the gate

- First key-tone item of the next version (decided for the owner by the coordinator on 2027-01-02): under load the
  second try of a key-tone reservation whose save failed is refused as `forbidden` from inside the receipt start,
  though every condition of the rights check holds. Cause not found. It refuses too much and lets nobody in.
  The refusing place is shared, so other commands retried after a failed save under load may meet it too.
  Test: connect-store library, `connection_control::tests::native_stream_authority::dtmf_gateways::native_gateway_dtmf_reservation_storage_failure_retries_metadata_without_another_attempt`,
  red now and then under load at `dtmf_gateways.rs:400`; its line in `scripts/fixtures/named-evidence-exceptions.tsv`
  (accepted-red-at) goes with the repair.
- A set-up test that keeps the server's log and finds which place answers "unknown" for a first stream
  subscription under load. Seen once in about 290 loaded runs. Cause not found.
- Measure the time to the first sound at the start of a call on a machine that is not busy. Ten starts in the
  test guest decoded the first sound 0.7 to 1.8 s after the tone began, before any handoff. Whether the product
  or the machine causes it is not known.
- Owed for the checker: the program's output log that the final check reads for an accepted-red-at line
  (`logs/<crate>--<program>.log`) is not bound by a digest, unlike libtest's own file. Bind it in the result file's
  first line.
- When a damaged record in the saved history stops a start, the server log names that record. Today
  the start ends with a general error and does not say which call or which record it was.
- A branch in the cut step that reading cannot reach: a defence with a unit test that forces it; it
  ends the line and logs at error level.
- The storage fault at dial begin also as a server-level test (P3).
- The list of test files that no run names becomes a checker.
- The replacement-switch tool and its group for a test program that no longer exists: repair or
  retire it, with the mapping of that program's fourteen tests to their successors attached. Removing
  a check needs the owner's word.
- Load: a read's hold on the authority grew from 9 to 42 ms with three scenes on four cores. A
  number to watch in the load test.
- rvoip-sip: a double hang-up in the unstable phone transfer test.
- rvoip-sip-dialog: a phone that rings and answers in the same instant makes the INVITE transaction
  forget that it was answered: handling the 180 clears the Accepted request of the 200
  (`AtomicTransactionState::set` in `transaction/state.rs`; RFC 6026 section 7.2). A 487 that wrongly
  follows the 200 is then acknowledged, and the dial ends as refused. By reading, repeated answers
  still wait for the record. Test first: both responses in the queue before the runner takes either.
- Two Store tests of a refusal plan that fail without being linked to a contract row; the reviews
  differ on whether they show a product fault.
- Three Store tests that fail only under load, by a ruling a fault of the tests; three outdated
  Store tests; five tests of the assistant group; the list of 936 known Store failures replaced; the
  30 s lease limit of the audio tests; the 40 and 9 planted faults that two items did not catch,
  sorted into "redundant" or "test owed".
- The record worker woken by the end of a publication.
- A latecomer is not shown a browser device that connected earlier (a change of rule, the owner's).
- A wider rule about the person who stays; a narrower rule for a membership change during a move
  (both need the owner's yes).
- Phone audio without a source clock; rvoip tests of payload numbers and four test ports; the rvoip
  rebind slot; bounds in time for the missing-packet patch and for the delivery of a terminal event
  (P3).
- Device moves that the repair for listeners does not cover: beside somebody who may only listen and
  did not choose to hear the person who moves, and to or from a phone beside somebody who may only
  listen. With a phone the answer is 501 `unsupported_feature` before any phone rings, and a phone
  that already holds the call keeps it.
- A programme with a third person on a phone: a test. Somebody who joins while a call sits on a
  moved-to phone is not heard.
- A move saved as "unknown" keeps people silent; a refused save of a move waits for the next write
  and not for the database's release.
- A private talk from a moved device (owner wanted).
- The wait of a sign-in renewal's install: a tighter limit (P3).
- A phone that hangs up at the same moment as Connect, and then no longer answers Connect's own BYE,
  ends "unknown" after 3 seconds, although its BYE arrived. RFC 3261 section 15.1.2 has it answer.
- Native calls with data only never become ready.
- Messages queued for a removed route.
- The Node client closes on an answer it cannot read.
- `authority-busy` for the cancel of one's own consultation (P3); the dead preflight refusal route
  removed; the earlier move path removed with its probes and its list of known failures.
- The decoders in TypeScript and Python accept malformed context deliveries.
- Installer: a test of the systemd check; the guard at the top level only; `restore` clearing the
  orchestration model; `turns:` and `stuns:` refused at start.
- The gap of the checker's `--diff`; attestation schemas; commands for old configurations need an
  owner.
- Later commits of six merged pull requests that no Gate 6 item needs have not been read by the
  second review.
- The load test run again for ceilings (the owner said yes on 27 December).
- A review of the crate structure (the owner asked for it after the migration).
- Comments such as `/*completed replacements only*/` and `/*rows of operation ?1*/` remain in
  about ten Store queries. Nothing reads them since the memory in front of SQLite was removed
  (`authority_facts.rs`). Remove the comments.

## Recommendations and information for the owner

None of these changes approved scope; each is a choice or a known limit to confirm.

- Any change of who is in a call ends a device move that is still being prepared. "The move goes on
  unless a needed right is lost" would be a change of rule.
- A sign-in renewal of a moved pair can stay silent for as long as a writer is held (0.4 s to 2.1 s
  measured). Known limit.
- In a video move within a ring of four, the person who stays need not hear the mover.
- Naming: the saved fact `session_participant_left` with reason `disconnected` does not make a
  person's roster state `left`. The state says whether somebody belongs to the Session, not whether
  a device of theirs is connected.
- Calls coming in where two policies overlap: by the approved document the call is held, an
  administrator can resolve it within the ringing time, and otherwise it ends unanswered.
- A caller whom no caller policy names, on a trunk route, shares that route's conversation, as in
  Gate 3; the assistant there can be given earlier callers' talk as context. Recommendation: such a
  call gets a conversation of its own, or the guide says that everybody in the route's conversation
  sees all calls. Kept as a recommendation; not built.
- A key that joins a call to an earlier conversation exists for known callers. Recommendation for
  others: never the caller's number alone, which can be forged; a code given to the caller, a
  signed-in person, or a member who confirms.
- A number moved from one conversation to another stays ambiguous for good, because closed policies
  are kept: every call to it is held for an administrator. Recommendation: a way for an
  administrator to retire a closed policy for live calls.
- An inbound route without listed carrier networks. Recommendation: require the list. *private* for
  the detail.
- Ringing people directly for a call that comes in (today a person reaches the caller by a joined
  Session, a handoff or a takeover).
- Voicemail, early media, menus, queues and transfer to another number are in no approved document;
  each is a later feature.
- The hosted assistant's settings pin one WebSocket origin. If the provider uses several:
  a list of pinned origins, never a pattern.
- Paid actions: Gate 6 task G6-093 asks for written limits and none are named yet. Working limits
  until the owner names others: only the owner's own numbers; at most 10 calls a day; 5 minutes a
  call; no automatic repeat; a new assistant only; the hour-long call asked separately; provider
  settings beyond the one moved test number, and buying a number, need the owner's yes.
- A `stream.subscribe` can in theory still be recorded as issued and then refused `busy`: Core's own
  list of Sessions (`participant_sessions` in rvoip-core) does not name its holder. It is written only
  when a Session starts or ends. The six other locks on that path name theirs.
- A second review machine with more cores would shorten the hour-long service builds.
- How a hosted assistant is bound to a conversation: in Gates 3 to 5 an operator bound it with a
  route written while the server was stopped; no public operation does it. Recommendation: a public
  operation for it. Whether binding while the server runs is wanted is open.

## Private items

Detail is in the private review reports.

- *private*: the phone address rule.
- *private*: who hears a phone, also after a move.
- *private*: joining a private consultation.
- *private*: the missing-packet patch.
- *private*: what a device that is not yet adopted is told.
- *private*: a takeover after the server ended a talk.
- *private*: the evidence of the read repair.
