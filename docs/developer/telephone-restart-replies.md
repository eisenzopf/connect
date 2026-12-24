# Acting on a far end's reply after a restart

**Status: design, second revision. Two reviewers accept the approach, with the
changes made here. No product code exists for it.** Everything
about today's code was read, not tested. Line numbers are for `15356940e` in this
repository, and for the patched `.deps/rvoip` it builds. RFC section numbers are
RFC 3261.

## Problem

When the server process dies while it is dialling, the phone can keep ringing,
or be answered by nobody. At start-up the call is closed as `unknown` and
counted in a log line
([replace_wiring.rs](../../crates/connect-service/src/session_runtime/replace_wiring.rs), line 127).
Nothing is sent.

`Expires` on the INVITE limits ringing already
([contract](../../contracts/connect-operations.md#ringing-time-of-outgoing-calls)). This design adds
one thing: if the far end itself sends a late reply for such a call, the server
answers that reply by ending the call.

It covers three dial paths: device replacement, the first call from an
invitation, and the consultation leg.

## Decisions

- Nothing new is stored. The five dialog fields are not recorded.
- Each dial offers a SIP session interval, 1,800 seconds by default. That changes
  nothing here: a late reply gets no refresh, because the call was never set up.
- No polling, no timer of our own and no second INVITE.
- A call that was answered **and acknowledged** before the crash stays a stated
  gap. Its far end has no reason to send another reply.
- **The operation stays `unknown`** in this version, even after a 487 or a 200 to
  our BYE. No forged reply can settle anything. The cost is under
  [Open item](#open-item-an-abandoned-dial-keeps-its-hold-for-good).
- **The next hop must be one we already expect.** A trunk that puts neither its
  own address nor the configured name in Record-Route or Contact gets no ACK
  and no BYE.
- **UDP only.** After a crash a TCP or TLS connection is gone, and rvoip ties a
  stream reply to its original connection
  (`sip-dialog/src/transaction/manager/handlers.rs`, lines 65–72). Those calls
  rely on `Expires`, so **the ring limit must ship before this change or with
  it**.
- **The Session SIP leg is not covered.** See [Known limits](#known-limits).

## What a late reply gives us

A callee copies our From, Call-ID, CSeq and Via into its reply and adds its own
To tag (8.2.6.2).

| Late reply to an INVITE | Action | Why it is enough |
| --- | --- | --- |
| 101–199 | One CANCEL | A provisional reply has arrived, so CANCEL is allowed (9.1). It has no To tag, because the INVITE had none |
| 2xx | ACK, then one BYE | A 2xx for an unknown dialog creates it (13.2.2.4). It holds both tags, the Contact and the route set (12.1.2) |
| 300–699, including 487 | ACK only | Stops the callee repeating it (17.2.1). The call is over |
| 100 | Nothing | A 100 does not show that the callee was reached |
| Any reply to another method, except to our own CANCEL or BYE | Nothing | Not a dial |

If a 2xx crosses our CANCEL, the 2xx row applies.

**The ACK has no body.** Our INVITE always carries the offer, so a 2xx carries
the answer. rvoip generates the local SDP before it sends the INVITE
(`rvoip-sip/state_tables/default.yaml`, lines 76–82). The ring-limit tests check
the offer on the wire for each path.

### What we take from the reply, and what we write ourselves

Only **four values** are copied, each bounded and checked first:

| Copied | Bound | Refused if |
| --- | --- | --- |
| Call-ID | 128 bytes | It fails the proof, or differs from the recorded one |
| CSeq number | 32 bits | It is 0, or 2^31 − 2 or more. A CSeq must stay below 2^31 (8.1.1.5), and the BYE uses the next number |
| Via branch | 128 bytes | It does not start with `z9hG4bK`, or holds anything but token characters |
| To tag | 128 bytes | It holds anything but token characters, or is missing from a 2xx |

A whole reply over 8 KiB, or with more than one Via (8.1.3.3), is dropped.

Everything else comes from our own dial record and configuration, never from the
reply's text:

- **From:** the URI is our configured identity. The tag is computed again (next
  section), not copied.
- **To:** the URI is the destination frozen in the operation. Only the tag is
  copied, and only for an ACK or BYE.
- **Via:** our own sent-by and transport. CANCEL and the ACK for a 300–699 carry
  the copied branch, as 9.1 and 17.1.1.3 require. BYE and the ACK for a 2xx get
  a new branch.
- **CSeq number:** the copied number for CANCEL and ACK. The BYE uses the copied
  number plus one, so it is always higher than the reply's.
- **Request-URI and any Route of the CANCEL and of the ACK for a 300–699:** both
  must equal the INVITE's (9.1, 17.1.1.3). They come from the verified Endpoint
  and the configured proxy, as for the INVITE. If the configuration has changed
  since, a CANCEL may get a 481 and `Expires` remains the limit.

**One open point.** ACK and BYE inside a dialog go to the Contact address, along
the Record-Route list (12.1.2). We read the host and port of each entry only to
compare them (see [Next hop](#next-hop)). But a trunk usually finds the call by
the **user part** of the Contact, so the BYE needs that too. The proposal: parse
it, allow at most 128 bytes, and write it out again escaped. No URI parameter or
header is kept. It would be a fifth value taken from the reply. Without it,
trunks that depend on it would refuse the BYE.

## How the server knows a reply belongs to its own call

**A Call-ID and a source address are not enough.** The Call-ID travels in clear
text and may appear in logs. A UDP source address can be forged.

### The check: a From tag only this installation can make

Today the From tag is 32 random bits that a restarted server cannot recognise
(`sip-dialog/src/dialog/dialog_impl.rs`, line 252). Replace it, for these three
paths, with a value derived from the installation secret:

```text
selector = first 8 bytes  of HMAC(secret, "connect:sip:dial-selector:v1" ‖ installation ‖ kind ‖ operation)
proof    = first 16 bytes of HMAC(secret, "connect:sip:dial-proof:v1"    ‖ installation ‖ kind ‖ operation ‖ Call-ID)
From tag = hex(selector) ‖ hex(proof)
```

Every field is length-prefixed. `kind` is one of the three dial paths and
`operation` is the durable operation ID. The secret is the 32-byte key in
the protected `.durable-installation` file. `IdCodec`
([ids.rs](../../crates/connect-durable/src/ids.rs)) already derives separate
witnesses from it by purpose, and it never enters SQLite.

Section 19.3 asks for globally unique tags with at least 32 bits of
cryptographic randomness. This tag is keyed instead of random: nobody without
the secret can predict it. One operation makes one dial, so tags do not repeat.
Section 19.3 also describes a tag that helps a backup server recover a dialog,
but it means the tag of the **answering** side. It is no precedent for ours.

**The tag shows that the caller is Connect.** Its 48 hexadecimal characters are
an unusual form, so anyone who sees an INVITE can recognise the software. It
does not reveal the operation, the installation or the secret.

### Which dials are in the list

At start-up the server computes the selector of each dial that an earlier
process left with an unknown outcome, and keeps `selector → dial` in memory.

- **Dials that an older restart already closed as `unknown` are included.** The
  first-call and consultation recovery skips those (`recover_one`), so the list
  needs its own read. Without it, a second crash would lose them.
- The read selects on two things only: the outcome is unknown, and the dial's
  [end time](#the-time-window) has not passed. That bounds it, because older
  dials cannot be answered any more. It does **not** ask whether the
  reservation is still held.
- **Releasing only the reservation leaves the entry in the list.** A separate
  design, `telephone-unknown-settlement.md` (still in review), releases a call's
  reservation while its outcome stays unknown. A late reply must still be
  answered then. As that design stands (read at `83fd95f45`), a release is
  possible from 212 s after the dial started, and the latest end time is 217 s
  after it. So the two can overlap for at most 5 s. The rule here does not depend
  on that: it holds whenever the release happens.
- **An entry leaves the list** when the outcome is settled, or when its end time
  has passed. The end time is compared when a reply arrives, with no timer. The
  list also ends with the process.

### The order of the checks

A reply is accepted only if **all** of these hold:

1. It answers an INVITE, is within the bounds above, has exactly one Via, and
   that Via's sent-by is our own address (18.1.2).
2. No live transaction matches it. Live calls never reach this code.
3. Its From tag has the exact length, and its selector names a dial in the list.
4. **It arrives within that dial's time window.**
5. The proof, computed over the Call-ID **in the reply**, matches in constant
   time.
6. The Call-ID also equals the recorded one.
7. The source address is expected (see below).
8. The packet limits are not used up.

If any check fails, **nothing is sent**: no CANCEL, BYE, ACK or error. Only a
counter without identifiers changes. An unknown selector costs one map lookup,
with no HMAC and no database read.

### The time window

Without a window, a copied tag would work again after every restart, for as long
as the operation stays `unknown`. A reply therefore counts only until

```text
min(operation deadline, dial start + ring limit) + 64*T1 + 5 s
```

The first part is what `Expires` told the callee. The ring limit is
`LONGEST_RING` in `connect-store/src/ringing.rs`, 180 s today. After it, a callee can still
repeat its final reply for 64*T1, which is 32 s by default (13.3.1.4, 17.2.1).
The last 5 s cover transit and the time between the record and the first packet.
A reply that arrives before the recorded start is refused too, in case the clock
was set back.

The comparison is made when a reply arrives. There is no timer.

**Every covered path already records its start time:**

| Path | Where | Precision |
| --- | --- | --- |
| Device replacement | `EffectRecord.created_at` of the `SipReplace` effect. `recover_unfinished` already reads this record | Milliseconds |
| First call from an invitation | The time of the `Signal` decision in the journal ([sip.rs](../../crates/connect-store/src/transitions/private_execution/sip.rs), lines 125 and 711) | Seconds |
| Consultation leg | The same `Signal` decision | Seconds |

For the last two, the journal has the time but the start-up fold keeps only the
time of the **latest** decision. The fold needs one more field in memory.
Nothing new is stored. The deadline is recorded on all three.

### What an attacker can still do

| Attacker knows | Can cause | Limit |
|---|---|---|
| Nothing, or guesses | Nothing | 128-bit proof |
| The Call-ID only, for example from a log | **Nothing** | It cannot make the proof |
| Another call's full INVITE | Nothing for this call | The proof covers this operation and Call-ID |
| **This call's full INVITE** (someone on the network path, the trunk, or the callee) | Can copy the From tag and forge a reply that passes checks 1–6, and forge the UDP source for check 7 | See below |

**The From tag does not stop someone who saw the INVITE.** It is in clear text
in the same packet as the Call-ID. That is a limit of unencrypted SIP, not of
this check. What such an attacker gains is small:

- **Which calls:** only dials an earlier process abandoned, and only within the
  time window. A live call, a call of this process and a finished call are not in
  the list.
- **What happens to that call:** it is cancelled or hung up, which is what the
  server wants for every call in the list. No call that anyone is using ends.
- **What they could do anyway:** with the same INVITE they can send a CANCEL to
  the callee directly. Section 26.1.4 describes this kind of forgery for BYE.
- **Packets to a third party:** none, because of the next-hop rule.
- **False records:** none, because no outcome is recorded.
- **Using up the limits:** forged replies could exhaust them, so that the real
  2xx is ignored. The callee should then end the call by itself after 64*T1
  without an ACK (13.3.1.4, a SHOULD). This is the state we are in today.

Real protection against an on-path attacker is TLS to the trunk. It protects
each hop, not the whole path (26.2.1).

## Expected addresses

The expected set is every address that the dial's **configured** next hop
resolves to now: the outbound proxy if there is one, otherwise the Endpoint's
host. The port and transport must match too. The lookup is made once per dial,
on the first reply that passes checks 1–6, so a forged packet cannot cause a DNS
query.

### Source

**A reply from outside that set gets no answer**, even with a valid From tag.

- It is the same rule as for a live call. rvoip already drops a reply unless its
  source equals the address it dialled (`handlers.rs`, line 53). A trunk that
  answers from a different address does not work with Connect before a restart
  either, so this loses nothing that works today.
- The result is safe. A ringing call ends through `Expires`. An answered call
  should end when the callee gets no ACK.
- A proxy with several addresses works, because the whole resolved set is
  expected. If DNS changed while we were down, the reply is ignored.

### Next hop

**The CANCEL and the ACK for a 300–699 go to the address the reply came from**,
after check 7 has accepted it. A CANCEL must go where its INVITE went (9.1), and
with several resolved addresses only the reply shows which one that was.

For a 2xx, the Contact and every Record-Route entry (at most 8) must name a host
we expect. **A name taken from a reply is never resolved.** Each host must be

- an address literal, with its port, in the expected set, or
- a name equal to the configured one, ignoring case, with the configured port.
  The set that is already resolved is then used.

If any entry is something else, nothing is sent: no ACK and no BYE.

## Packet limits

These count **every packet, repeats included**, at the one place where a packet
is written. A packet that would pass a limit is not sent.

CANCEL and BYE are ordinary non-INVITE transactions. With no answer, each is
sent 11 times over 32 s (17.1.2.2). The 2xx schedule gives a callee at most 11
sends too, and each gets one ACK.

| Limit | Value | Why |
| --- | --- | --- |
| CANCEL per call | 1 transaction, 11 packets | |
| To tags per call | 2 | A fork, or a real reply after one forged one |
| BYE per To tag | 1 transaction, 11 packets | |
| ACK per To tag | 11 packets | One for each repeat. One tag cannot use up the ACKs of another |
| **Whole call** | 55 packets | 11 + 2 × (11 + 11). The first version of this design allowed about 71 |
| **Whole server** | 2,048 packets for each start of the process, and 100 in any one second | Room for 37 calls at their worst, or about 1,000 that answer normally with two packets each |

The whole-server total needs no reset. The list only holds dials of earlier
processes, and every window closes within 217 s of the dial's start.

## Why no second INVITE can follow

1. The new code can build three requests only: ACK, CANCEL and BYE. It is a
   separate rvoip entry point that takes checked values and returns one of these.
   It creates no dialog, Session, media or INVITE transaction.
2. A 401, 407, 422 or 3xx is what makes rvoip send another INVITE. Here every
   300–699 reply gets an ACK only. A challenge to our BYE is not answered with
   credentials either.
3. The in-memory entry holds the operation, Call-ID, window and expected next
   hop. It holds no permit to write an INVITE. That permit
   (`ClientRequestWriteAuthority`) exists only in the process that began the
   dial.
4. The durable attempt already refuses a second begin:
   `begin_initial_telephone_signaling` returns nothing once submitted, and a move
   attempt has a unique key.
5. The new chart rows start and stay in `unknown` and emit no preparation or
   submission effect. A model check will assert that no path leads from
   `unknown` through these rows to a dial.

## Do these operations run from the YAML today?

**Partly.** I read each restart path:

| Path | What decides at restart | From `connect.yaml`? |
| --- | --- | --- |
| Device replacement | `recovery::recover` calls the generated `step` ([recovery/chart.rs](../../crates/connect-session-runtime/src/recovery/chart.rs)) | **Yes** |
| First call from an invitation | `recover_one` in [lifecycle.rs](../../crates/connect-store/src/transitions/initial_telephone/lifecycle.rs), line 385 | **No**, hand-written |
| Consultation leg | The same `recover_one` | **No**, hand-written |

The [runtime proposal](connect-session-runtime-proposal.md) still says that
`connect-session-runtime` does not use the generated model. That is out of date.

This design does not move the hand-written close-out. The covered paths only
supply entries to one list of abandoned dials. The **new** decision, what to do
with a late reply, is made in one place by the generated `step` for all of them.

### New signals and effects

| Signal | From | Guards | Emits |
| --- | --- | --- | --- |
| `effect.residual:ringing` | `Operation.effect = unknown` | `correlated`, `possibleSubmission`, `authenticReply` | `telephone.cancelOriginalDial` |
| `effect.residual:answered` | same | same | `telephone.acknowledgeOriginalDial`, `telephone.endOriginalDial` |
| `effect.residual:refused` | same | same | `telephone.acknowledgeOriginalDial` |

- `authenticReply` is a new guard. It is true only if checks 1–7 passed.
- No row assigns a state. `Operation.effect` stays `unknown`, and `Capacity.hold`
  stays as it is. The guards do not read `Capacity.hold`, so a released
  reservation does not stop these rows.
- `chart.rs` states that no restart row dispatches an adapter. That stays true:
  these rows run on a reply, never at start-up.
- The packet limits are bounds in the adapter that carries out the effects, not
  chart state.
- The model changes, so the previous version goes into `orchestration/history/`
  with an entry in `v3-changes.md`, as for earlier additions.

## The rvoip patch

One new patch file in `patches/rvoip/`, with its digest in
`dependencies/source-lock.json`:

1. **Preset From tag.** An optional `local_tag` in `InviteRequestOptions` and
   `SipOriginateContext`. `plan_initial_invite` passes it to `Dialog::new_early`,
   which already accepts one. The INVITE builder already keeps an existing tag.
   A 401/407 retry must keep the same tag; a wire test has to show it. Without a
   preset tag, behaviour is unchanged.
2. **Hand over unmatched replies.** `StrayResponse` carries the reply and its
   source, and is dropped today. Add the transport and flow, and give the host
   one bounded, optional receiver. The SIP receive loop never waits for it: if it
   is full, the reply is dropped and counted.
3. **Three stateless builders and sends.** Each takes the checked values and our
   own dial record, not the reply. CANCEL and BYE use ordinary non-INVITE
   transactions, so their repeats are the stack's own. Every packet asks the
   host first, so that the limits count packets.

The host does all matching. rvoip learns nothing about Connect operations.

## Connect changes

- One new module in `connect-service` owns the list, the checks and the call to
  the generated `step`. The list is built once at start-up, before the SIP
  listener opens, from `Recovered.teardown` and one bounded Store read.
- Each covered dial path passes its derived From tag. Dials made before
  this change have random tags, so their replies match nothing and get no answer.
- An entry leaves the list as described under
  [Which dials are in the list](#which-dials-are-in-the-list).

## Open item: an abandoned dial keeps its hold for good

**Today nothing can settle a telephone dial that an earlier process left
`unknown`.** An earlier version of this document said that attributed
reconciliation would do it. That is wrong:

- The `Reconcile` arm in
  [actions.rs](../../crates/connect-store/src/transitions/actions.rs) and the
  permission check in
  [cleanup.rs](../../crates/connect-store/src/transitions/cleanup.rs), line 291,
  refuse these operations.
- `settle_initial_telephone_cleanup`
  ([media.rs](../../crates/connect-store/src/transitions/initial_telephone/media.rs), line 1297)
  works only in the process that dialled.

So each abandoned dial holds its capacity for good, before and after this change.
Closing that gap is not part of this design. The separate design
`telephone-unknown-settlement.md`, still in review, covers it.

## Known limits

- Answered and acknowledged before the crash: not handled.
- **Session SIP legs are not covered.** They run only in the older server
  (`RunningServer`). `connect serve` does not start it, but `connect vapi-task`
  (`cli/vapi_task.rs`, line 89) and the setup demo (`cli/first_run/demo.rs`,
  lines 18 and 25) do. A leg that these leave ringing relies on `Expires` alone.
- The server must be back within 64*T1 of the answer (32 s with the default T1)
  to see a repeated 2xx.
- A callee must repeat a 101–199 at least once a minute (13.3.1.1). Many may
  not. Then only `Expires` ends the ringing.
- The ACK for a 2xx must carry the INVITE's credentials (13.2.2.4). The
  challenge is lost, so a strict trunk may ignore our ACK.
- The server must restart on the same signalling address. It does if the
  configured `bind` and `advertised` are unchanged.
- If the configured identity changed while we were down, the From URI differs
  from the INVITE's.

## Tests, written first

All on loopback, with the server in its own process. The test stops exactly the
process it started, by process ID, with SIGKILL.

| Case | Expected |
| --- | --- |
| Peer repeats 200 after the restart | One BYE, an ACK for each 200, no INVITE |
| The BYE's CSeq number on the wire | Higher than the reply's, by one |
| Peer sends 180 after the restart | One CANCEL with the INVITE's branch, Request-URI and Route; the peer's 487 gets an ACK with the same three |
| Configured name with two addresses, reply from the second | CANCEL and non-2xx ACK go to the second |
| 200 crosses the CANCEL | ACK and BYE |
| 401, 407, 302 after the restart | ACK only, no INVITE |
| Right Call-ID, wrong From tag | Nothing sent |
| Right From tag with another Call-ID | Nothing sent |
| Valid tag of a different abandoned dial, this Call-ID | Nothing sent |
| **A live call's Via branch beside an abandoned call's tag and Call-ID** | The live call continues. No CANCEL, ACK or BYE for either call |
| **An abandoned call's branch beside a live call's tag** | The same |
| Everything right, wrong source port or address | Nothing sent |
| Contact or Record-Route at a third address | Nothing sent, to anyone |
| Contact with an unknown name, with a local DNS server watching | Nothing sent and **no DNS query** |
| Contact with the configured name | ACK and BYE to the resolved address |
| CSeq 0, 2^31 − 2, 2^31 and above 32 bits | Nothing sent |
| Each value one byte over its bound, or with a line break inside | Nothing sent |
| Different display names and URIs in the reply's From and To | Our own values are on the wire |
| Reply just inside and just outside the window | Answered; nothing sent |
| Second crash and restart inside the window, for a dial that is already `unknown` | Same behaviour, still no INVITE |
| Accepted reply repeated after a restart outside the window | Nothing sent |
| **Reservation released, outcome still unknown, then the late reply arrives** | ACK and BYE, or CANCEL, as before the release. The reservation stays released |
| The same, with a restart between the release and the reply | The start-up read still finds the call |
| Outcome settled, then the late reply arrives | Nothing sent |
| Silent peer after a 200 | Never more than 55 packets for the call, repeats included |
| One To tag uses up its ACKs, then another answers | The second still gets ACK and BYE |
| Many abandoned calls at once | Never more than the server's limits |
| **Nobody reads the bounded receiver while unmatched replies flood in** | A live call is still set up and ended normally |
| Forged reply that names a **live** call | The call continues, nothing sent |
| Operation read after each case | Still `unknown` |

The reservation cases release it early, through a test-only path, because the
other design allows a release only near the end of the window.

Each negative case runs beside its positive twin in the same test, so a peer
that is simply not heard cannot pass. Each check 1–8 is also removed once in a
scratch copy to show that its test fails.

## Sources

The second reviewer checked the cited sections against the text of RFC 3261. Two
corrections came from that: 19.3 is about the answering side's tag, and 13.3.1.4
is a SHOULD. Sections 8.1.1.5, 8.1.1.7, 17.1.1.3, 17.1.2.2 and 26.2.1 were added
in this revision. The author looked them up in the RFC Editor's copy through a
tool that summarises the text, so **their exact wording is not yet verified**.

The 11 packets per silent transaction, the 55 per call and the 217 s are our own
arithmetic.
