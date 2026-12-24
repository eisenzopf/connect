# Acting on a far end's reply after a restart

**Status: design for review. No product code exists for it.** Everything about
today's code below was read, not tested. Line numbers are for `15356940e` in
this repository, and for the patched `.deps/rvoip` it builds. RFC section
numbers are RFC 3261 unless stated.

## Problem

When the server process dies while it is dialling, the phone can keep ringing,
or be answered by nobody. At start-up the call is closed as `unknown` and
counted in a log line
([replace_wiring.rs](../../crates/connect-service/src/session_runtime/replace_wiring.rs), line 127).
Nothing is sent.

`Expires` on the INVITE (a separate change) limits ringing. This design adds
one thing: if the far end itself sends a late reply for such a call, the server
answers that reply by ending the call.

Decisions already taken:

- Nothing new is stored. The five dialog fields are not recorded.
- Each dial offers a SIP session interval, 1,800 seconds by default. That changes
  nothing here: a late reply gets no refresh, because the call was never set up.
- No polling, no retry timer and no second INVITE.
- A call that was answered **and acknowledged** before the crash stays a stated
  gap. Its far end has no reason to send another reply.

## What a late reply gives us

A callee must copy our From (with tag), Call-ID, CSeq and Via into its reply
unchanged, and add its own To tag (8.2.6.2).

| Late reply to an INVITE | Action | Why it is enough |
| --- | --- | --- |
| 101–199 | One CANCEL | The reply holds our Via and branch, From tag, Call-ID and CSeq number (9.1). A provisional reply has arrived, so CANCEL is allowed. The To tag added by the callee is removed, because the INVITE had none |
| 2xx | ACK, then one BYE | A 2xx for an unknown dialog is allowed to create it (13.2.2.4). It holds both tags, the Contact and the route set (12.1.2) |
| 300–699, including 487 | ACK only | Stops the callee repeating it. The call is over |
| 100 | Nothing | A 100 does not show that the callee was reached |
| Any reply to another method, except to our own CANCEL or BYE | Nothing | Not a dial |

The CANCEL also needs the original Request-URI and any Route. These come from
the verified Endpoint and the configured proxy, as for the INVITE. If either has
changed since, the CANCEL may differ from the INVITE. The callee matches on
branch, sent-by and method (17.2.3), so the worst result is a 481 and
`Expires` remains the limit.

If a 2xx crosses our CANCEL, the 2xx row applies.

## How the server knows a reply belongs to its own call

**A Call-ID and a source address are not enough.** The Call-ID travels in clear
text and may appear in logs. A UDP source address can be forged.

### The check: a From tag only this installation can make

Today the From tag is 32 random bits that a restarted server cannot recognise
(`sip-dialog/src/dialog/dialog_impl.rs`, line 252). Replace it, for Connect
dials, with a value derived from the installation secret:

```text
selector = first 8 bytes  of HMAC(secret, "connect:sip:dial-selector:v1" ‖ installation ‖ kind ‖ operation)
proof    = first 16 bytes of HMAC(secret, "connect:sip:dial-proof:v1"    ‖ installation ‖ kind ‖ operation ‖ Call-ID)
From tag = hex(selector) ‖ hex(proof)
```

Every field is length-prefixed. `kind` is one of the four dial paths and
`operation` is the durable operation or leg ID. The secret is the 32-byte key in
the protected `.durable-installation` file. `IdCodec`
([ids.rs](../../crates/connect-durable/src/ids.rs)) already derives separate
witnesses from it by purpose, and it never enters SQLite.

RFC 3261 section 19.3 asks for globally unique tags with at least 32 bits of
randomness. It also describes encoding information in a tag so that a backup
server can recognise a call. One operation makes one dial, so tags
do not repeat. An observer cannot tell the value from a random one.

At start-up the server computes the selector of each unsettled dial left by an
earlier process, and keeps `selector → dial` in memory. A reply is accepted only
if **all** of these hold, checked in this order:

1. It answers an INVITE, has exactly one Via (8.1.3.3), and that Via's sent-by
   is our own address (18.1.2).
2. No live transaction matches it. Live calls never reach this code.
3. Its From tag has the exact length, and its selector names an unsettled dial
   from an earlier process.
4. The proof, computed over the Call-ID **in the reply**, matches in constant
   time.
5. The Call-ID also equals the recorded one, where one is recorded.
6. The source address is expected (next section).
7. The per-call limits below are not used up.

If any check fails, **nothing is sent**: no CANCEL, BYE, ACK or error. Only a
counter without identifiers changes. An unknown selector costs one map lookup
and no HMAC, no database read.

A Session SIP leg records no Call-ID. The proof still binds its Call-ID to the
leg, so check 5 can be skipped there without storing anything.

This check only **authenticates** the reply. It does not rebuild the original
branch, tag or CSeq. Those come from the reply itself.

### What an attacker can still do

| Attacker knows | Can cause | Limit |
|---|---|---|
| Nothing, or guesses | Nothing | 128-bit proof |
| The Call-ID only, for example from a log | **Nothing** | It cannot make the proof |
| Another call's full INVITE | Nothing for this call | The proof covers this operation and Call-ID |
| **This call's full INVITE** (someone on the network path, the trunk, or the callee) | Can copy the From tag and forge a reply that passes checks 1–5, and forge the UDP source for check 6 | See below |

**The From tag does not stop someone who saw the INVITE.** It is in clear text
in the same packet as the Call-ID. That is a limit of unencrypted SIP, not of
this check. What such an attacker gains is small:

- **Which calls:** only dials an earlier process abandoned. A live call, a call
  of this process and a finished call are not in the map. They cannot be
  reached through this code at all.
- **What happens to that call:** it is cancelled or hung up, which is what the
  server wants for every call in the map. No call that anyone is using ends.
- **What they could do anyway:** with the same INVITE they can send a CANCEL to
  the callee directly. Section 26.1.4 describes this kind of forgery for BYE.
- **Packets to a third party:** a forged 2xx names its own Contact and route.
  ACK and BYE therefore go out only if the next hop is itself an expected
  address. Otherwise nothing is sent. Limits per call: 1 CANCEL, 1 BYE for each
  To tag, at most 4 To tags, and at most 16 ACKs.
- **False records:** a forged reply could make us believe a call ended. So this
  design **records no outcome**. The operation stays `unknown`, its capacity
  stays held, and attributed reconciliation remains the only way to settle it.
- **Using up the limits:** forged replies could exhaust the ACK or To-tag limit,
  so that the real 2xx is ignored. The callee then stops by itself after
  64*T1 without an ACK (13.3.1.4). This is the state we are in today.

Real protection against an on-path attacker is TLS to the trunk (26.2).

## Expected source, and a trunk that answers from another address

The expected set is every address that the dial's next hop resolves to now: the
configured outbound proxy if there is one, otherwise the Endpoint's host. The
port and transport must match too. The lookup is made once per dial, on the
first reply that passes checks 1–5, so a forged packet cannot cause a DNS query.

**A reply from outside that set gets no answer**, even with a valid From tag.

- It is the same rule as for a live call. rvoip already drops a reply unless its
  source equals the address it dialled
  (`sip-dialog/src/transaction/manager/handlers.rs`, line 53). A trunk that
  answers from a different address does not work with Connect before a restart
  either, so this loses nothing that works today.
- The result is safe. A ringing call ends through `Expires`. An answered call
  ends when the callee gets no ACK.
- A proxy with several addresses works, because the whole resolved set is
  expected. If DNS changed while we were down, the reply is ignored.
- Accepting other addresses would need an explicit administrator list. That is
  not proposed.

**The first version covers UDP only.** After a crash a TCP or TLS connection is
gone. The far end would open a new one to us from an arbitrary port (18.2.2).
rvoip ties a stream reply to its original connection (same file, lines 65–72),
and that identity is lost. Those calls rely on `Expires`.

## Why no second INVITE can follow

1. The new code can build three requests only: ACK, CANCEL and BYE. It is a
   separate rvoip entry point that takes a reply and returns one of these. It
   creates no dialog, Session, media or INVITE transaction.
2. A 401, 407, 422 or 3xx is what makes rvoip send another INVITE. Here every
   300–699 reply gets an ACK only. A challenge to our BYE is not answered with
   credentials either.
3. The in-memory entry holds the operation, Call-ID and expected next hop. It
   holds no permit to write an INVITE. That permit
   (`ClientRequestWriteAuthority`) exists only in the process that began the
   dial.
4. The durable attempt already refuses a second begin:
   `begin_initial_telephone_signaling` returns nothing once submitted, a move
   attempt has a unique key, and a claimed SIP leg is never claimed again.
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
| Session SIP leg | `Change::Interrupted` in [sip_legs/journal.rs](../../crates/connect-store/src/sip_legs/journal.rs), line 273 | **No**, hand-written |

The [runtime proposal](connect-session-runtime-proposal.md) still says that
`connect-session-runtime` does not use the generated model. That is out of date.

This design does not move the three hand-written close-outs. All four paths only
supply entries to one list of abandoned dials. The **new** decision, what to do
with a late reply, is made in one place by the generated `step` for all four.

### New signals and effects

| Signal | From | Guards | Emits |
| --- | --- | --- | --- |
| `effect.residual:ringing` | `Operation.effect = unknown` | `correlated`, `possibleSubmission`, `authenticReply` | `telephone.cancelOriginalDial` |
| `effect.residual:answered` | same | same | `telephone.acknowledgeOriginalDial`, `telephone.endOriginalDial` |
| `effect.residual:refused` | same | same | `telephone.acknowledgeOriginalDial` |

- `authenticReply` is a new guard. It is true only if checks 1–6 passed.
- No row assigns a state. `Operation.effect` and `Capacity.hold` stay `unknown`.
- `chart.rs` states that no restart row dispatches an adapter. That stays true:
  these rows run on a reply, never at start-up.
- The per-call limits are bounds in the adapter that carries out the effects,
  not chart state.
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
   one bounded, optional receiver. If it is full, the reply is dropped.
3. **Three stateless builders and sends**, each from a reply and a next hop:
   CANCEL from a 101–199, ACK from a 2xx or 300–699, BYE from a 2xx. They reuse
   the existing header and route-set code. CANCEL and BYE use ordinary
   non-INVITE transactions, so their retransmission is the stack's own.

The host does all matching. rvoip learns nothing about Connect operations.

## Connect changes

- One new module in `connect-service` owns the list, the check and the call to
  the generated `step`. The list is built once at start-up, before the SIP
  listener opens, from `Recovered.teardown` and two bounded Store reads.
- Each dial path passes its derived From tag. Dials made before this change have
  random tags, so their replies match nothing and get no answer.
- An entry goes away when its operation is settled or the process ends. There is
  no timer.

## Known limits

- Answered and acknowledged before the crash: not handled.
- The server must be back within 64*T1 of the answer (32 s with the default T1)
  to see a repeated 2xx.
- A callee should repeat a 101–199 at least once a minute (13.3.1.1). Many may
  not. Then only `Expires` ends the ringing.
- The ACK for a 2xx should carry the INVITE's credentials (13.2.2.4). The
  challenge is lost, so a strict trunk may ignore our ACK.
- The server must restart on the same signalling address. It does if the
  configured `bind` and `advertised` are unchanged.

## Tests, written first

All on loopback, with the server in its own process. The test stops exactly the
process it started, by process ID, with SIGKILL.

| Case | Expected |
| --- | --- |
| Peer repeats 200 after the restart | One BYE, an ACK for each 200, no INVITE |
| Peer sends 180 after the restart | One CANCEL with the INVITE's branch; the peer's 487 gets an ACK |
| 200 crosses the CANCEL | ACK and BYE |
| 401, 407, 302 after the restart | ACK only, no INVITE |
| Right Call-ID, wrong From tag | Nothing sent |
| Right From tag with another Call-ID | Nothing sent |
| Valid tag of a different abandoned dial, this Call-ID | Nothing sent |
| Everything right, wrong source port or address | Nothing sent |
| Everything right, Contact at a third address | Nothing sent to it |
| Exact replay of an accepted reply, 100 times | Within the per-call limits |
| Forged reply that names a **live** call | The call continues, nothing sent |
| Second crash and restart | Same behaviour, still no INVITE |
| Operation read after each case | Still `unknown` |

Each negative case runs beside its positive twin in the same test, so a peer
that is simply not heard cannot pass. Each check 1–7 is also removed once in a
scratch copy to show that its test fails.

## Questions for the reviewers

1. Is it right to leave the operation `unknown` even after a 487 or a 200 to our
   BYE? It keeps capacity held, but no forged reply can settle anything.
2. Is the strict next-hop rule acceptable? A trunk that sets neither
   Record-Route nor its own address in Contact would get no BYE.
3. Is UDP only acceptable for the first version?
4. The Session SIP leg runs only in the older server (`RunningServer`), not
   under `connect serve`. Should it be covered at all?
