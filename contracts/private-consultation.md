# Private consultation and remote hold (G6-021)

The managed rvoip Session owns reusable audio audience changes. This is the
upstream media engine contract; durable Connect operations, HTTP/SDK methods,
private message/history projection and application decisions belong to their
later Gate 6 tasks. Local media outcomes are not journal receipts or presence.

## Prepare a private leg

Create the consulting Connection through the existing bounded physical admission
path, negotiate actual resources, mute its publishing audio, then use
`admit_private_peer_session_connection_with_held`. The supplied policy must
explicitly approve `PreparePrivateAudio` for the exact operation, revision,
Connection, owner and membership epoch using its actual current domain grant.
The private admission accepts audio ports only. It refuses unmuted publishing
sources before taking their inputs. Unsupported or unready resources do not
switch the original speaking path.

Private admission installs a one-Connection quarantine before activating its
source. Existing and later receivers inherit that restriction. A shared
Participant or credential does not join an old public AI Context to the new
private Context. An ordinary unmute or subscription cannot bypass the quarantine.
Admission and audience changes preserve the retained Session and remote physical
Connection; neither creates a replacement call.

For an initial SIP call, keep the actual `PreparedOutboundConnection` and use
`activate_private_initial_participant_with_held`. Signaling activation retains
the original ticket and publishes no Participant or media source. The returned
`ActivatedInitialParticipant` freezes private audio mode across ringing; its
ordinary commit method preserves that mode rather than choosing public
admission. The original actor and target membership epochs, identities and roles,
and the Endpoint identity, Device, address, transport and verification state
remain pinned across activation and final admission. These pins retain no
permission reader; both phases still require current authorization. Only the
disposable Session revision may change. The final callback
must install the actual SIP controller bound to the supplied
`OutboundParticipantPreparation`, negotiate audio, and mute its publishing
source before returning fresh held authority. `PreparePrivateAudio` then owns
the same quarantine checks as native private preparation. No native
`PeerAdmission`, signing identity or replacement connection is created for SIP.
The preparation's `is_private_audio` value is metadata, not authority. Failure,
cancel or drop leaves cleanup with the original outbound supervisor.

Within one Session a person is in at most one open private consultation, as the
one who asks, the one who is asked or the retained remote on hold, and whatever
devices they use. A second request that names one of these people is refused
before anything is recorded or prepared, until the first consultation is over.

A private consultation exists only in a Session that carries sound alone. A
Session in which any Connection carries a picture or a data stream refuses the
consultation as `unsupported-media-profile` before anything is prepared, and a
Session that carries sound alone refuses a later offer of a camera or a data
channel. This limit is what keeps pictures and data out of a private
consultation. Lifting it is a privacy change: the rule under "Switch the
intended bridge" then carries them and needs its own tests with such media.

While a consultation is prepared and until its switch, the call stays as it
was when everybody the consultation names uses a signed Connect device of the
Session: the primary and the retained remote go on hearing each other, also
while the switch waits for another change, and when the consultation is
refused, cancelled or times out before its switch nothing was interrupted.
When the consultation names a telephone that the server called or an AI, the
call closes when the consultation is prepared.

The person who waits may be on a telephone to which they moved the call. Until the
switch the call goes on as it was, also beside such a telephone. From the switch on
it hears silence and none of the private audio, nobody of the private pair
hears it, and its key presses reach neither of them. The same telephone, on the
same call, resumes when the consultation ends. It is not dialled again. If that
telephone leaves the call while the consultation is prepared, the consultation
ends then. That telephone can only wait: it is refused as the primary, its person
as one of the private pair, and the call cannot be handed to the consultant.

The server calls nobody and starts no assistant for a consultation in a call that
somebody moved to a telephone. When it would have to do so to reach the consultant,
the consultation ends `failed` with `native-consultation-not-applied`, no telephone
rings, and the call goes on as it was.

## Switch the intended bridge

`plan_private_consultation` names the primary, retained remote, consulting
Connection and optional admitted hold source. No hold source means silence.
The plan replaces only those three receiver programmes: primary and consultant
hear each other; the remote hears the hold source. A common closed-audience rule
also fences unrelated receivers and later admissions. Their unrelated public
routes remain available. The lower-level `AudioAudienceRequest` supports other
explicit closed audio audiences and complete receiver programmes.

`start_private_consultation_with_held` requires fresh approval of the actual
scene-issued audience plan. Core freezes the participating controllers, stages
all programmes and the source unmute, drains admitted sends, revalidates every
target under the same held grant and publishes all changes together. It never
clears and subscribes through separate public mutations. Stale revisions,
foreign plans, policy denial, deadline, cancellation or dropping a pending drain
leave the original programmes and revisions intact. Queued frames from the old
audience cannot cross a successful switch.

From the moment the switch is published, no packet of any medium is delivered
between a member of the private group and anybody outside it. Connect decides
this for every packet on Core's own publication, in the same step as the
switch, whether or not the record of the switch has been saved. Members of
the group reach each other, and people who are all outside it reach each
other, as before. A group that was only staged, or whose call is restored,
keeps nobody apart.

A broad Participant selection remains subject to the receiver's closed audience
on every frame. Restoration can resume an allowed public device while another
device of the same Participant remains quarantined. Exact prohibited source
requests fail explicitly.

## Observe audio and recover

`wait_private_consultation_audio` observes successfully decoded, freshly admitted
audio from the exact consulting Connection after the committed switch. It
returns `DecodedAudioObserved`, `MediaTimeout`, `Cancelled`, `PrimaryEnded`,
`ConsultantEnded` or `AlreadyRestored`. It retains no permission
reader while waiting. The sound is observed at the consultant only. It does not
prove that the primary hears the consultant. The end of the primary or the
consultant wins over a sound decoded before it. The held remote takes no part in
this audio, so its end is not an answer here. It is reported at once as its own
Connection's end. Neither resource readiness nor activity on an older
public AI Connection satisfies this observation. This result alone does not
assert `connection.ready` or Participant presence.

The consultation is `completed` when its media switch is confirmed. That the private
audio was heard is a separate fact, and Connect records it once. A handoff to the
consultant needs it, besides the fresh audio that every handoff proves at its own
switch. A return never needs it: the remote can always come back to the agent.

After a timeout, cancellation, failed preparation or completion, obtain a new
restore plan from the actual handle and apply it with fresh current authority.
Restoration reports departed Connections, restores only surviving original
programmes and preserves their original owner/controller pins. It cannot lend
an old private or public programme to a replacement membership epoch. A denied
restore leaves the private audience closed; the host can retry under new current
authority. Handles contain metadata, not cached authorization.

Restoration mutes the consulting source and leaves its exact old private Context
quarantined while the original public bridge resumes. Provider cleanup may be
uncertain; it must not make that Context public. Remove the consulting Connection
through the existing owned lifecycle after cleanup. External cleanup is a
separate outcome and is never represented as a successful rollback of external
side effects. Business approval, prompts and Context content stay in the host.

## When someone is gone

This section says what the server must do. `orchestration/connect.yaml` holds
the rules (ORCH-CONSULT and ORCH-RETURN).

A person is **gone** when their authority was revoked, or when the end of their
current Connection is confirmed and no device move protects them. A move protects
a person until its own deadline, and not when its result is unknown. The server
reads this from the present state, never from the report that raised the question.
`disconnected`, a repair, missing audio, an ICE restart, a network change under the
same native Connection, a refreshed credential and a finished device move are not
an end. For a telephone the end is the BYE or the confirmed retirement of that
call. One person has no reconnect time; the reconnect grace belongs to the Session.

Before the private audience is switched, the consultation ends if any of the three
people is gone. After the switch it ends if the agent or the consultant is gone. A
remote who is gone does not end the private talk.

The server ends it itself, in this order:

1. It withdraws the consulting Connection's permission, closes its receiver, mutes
   its source and removes every route. No consultation, return or handoff is
   accepted from here on.
2. It confirms that this exact Connection can neither hear nor speak in Connect.
   Sound already queued for that device has been delivered or dropped, so none of
   the restored call can reach it.
3. It restores the surviving original programmes. This is a second switch and is never
   combined with step 1. If something else changed the call at that moment, the server
   plans the restore again.
4. Once the media core has confirmed the restore, the remote is off hold and the
   consultation is over. The server records the end. The audio does not wait for the disk.

A BYE, a peer's close and a provider's cleanup are recorded with their own original
effects. They may stay uncertain and hold nobody. The server ends the Session if step 2
can't be confirmed or has no answer by its own deadline, and if step 3 is refused for good,
has no answer by its own deadline or its result is unknown. A restore with nobody left
to connect is applied and not refused. A failed attempt never leaves the remote on hold.

Step 1 covers every route of that device: the media core's, a private route of a phone
or a browser, and the loop of a private assistant. If an unknown move of the consultant
succeeds later, the new device is refused.

The agent did not end this talk and may be in the middle of a sentence. The server
puts a [notice](connect-operations.md#operation-notices) that the agent is back with the
remote into the writer of each of the agent's connected clients. Only then does it ask the
media core for step 3. That order is all it guarantees. Neither the restored call nor
anybody's audio waits until the notice is written, received or read, so the remote may
hear the agent before the agent's client shows it. Sound that reached Connect before the
call was given back never reaches the remote. Sound that was still on its way to Connect
at that moment may. A client that was away gets the notice
when it is back, unless the agent has left or consults somebody again by then.

Nobody's credential is needed, because these steps only take rights away. They are
not an operation of the person who started the consultation, so nobody can cancel,
repeat or block them. Everyone who is about to hear something again is checked for
the permission they have now.

Each answer from the media core belongs to one request and is used once. A confirmation of
the restore can't stand in for the one of step 2, and a second confirmation of step 2 asks
for nothing. A report about a person belongs to the consultation as a whole, so a
revocation counts in every step.

If the agent is gone when the hold ends and the remote is still there, the server
tells the application that the remote is alone. It asks once more when a device move
that was running at that moment is settled. What the application then does with the
remote is its own choice. A snapshot shows it too, as
[`alone`](connect-events.md#who-is-alone).

## Retain native resource confirmation

Every successful audience commit issues an opaque `AudioAudienceCommit` through
its handle. The native adapter's `observe_audio_audience_commit` checks the exact
installed controller, credential, committed revision and unchanged physical
ports, then carries forward an existing signed resource confirmation. Public
outcome fields cannot manufacture this proof. Repeated observation is safe;
foreign controllers and stale commits fail. It creates no new wire confirmation,
media flow observation or permission. Hosts must present the proof to each
involved native adapter before subsequent native reconciliation.

## Read an earlier private transcript

When the same two people consult privately again in one Conversation, the new
consultation's provider context may include the transcript of their earlier
one. Both conditions apply to each transcript line:

- The new private audience is exactly the people the line was recorded for. A
  consultation with anyone else never receives it. An explicit history share
  with another person does not change that.
- Every one of those original people may still read the line now. Their current
  membership epoch must be the one it was recorded for, or an explicit history
  share that is still in force must give it to their current epoch. A person
  who left and came back has no access from the earlier epoch alone.

Both credential limits also apply: the context owner's credential and the
assistant's credential must each permit `context_view` and the line's speaker
as a recipient.

Check this when the context is selected, before the item limit, watermark and
omitted count. Check it again on every use of the stored provider memory. If
access is lost after selection, that provider memory stops. The delivery that
was already recorded stays as history.

The caller on hold, a public provider view, a task and every other member see
nothing of such a transcript: no item, no count and no watermark.

An explicit history share shows the line to the person it was shared with, in
their own context view. It does not change any other view. A task, an
assistant's own view and every provider view that isn't the private one above
still show no item, no count and no watermark, also when they act for someone
the line was shared with. A `system` identity counts as an assistant here.

## When the remote leaves

After the private audience is applied, the remote party's departure or loss of
access ends only its own connection. The consultation stays open and its private
members keep hearing each other until a return, a handoff or the end of the
Session (`ORCH-CONSULT/remote-fenced`, `ORCH-END/remote-end`). A later return reports
no continuing remote call. During reservation, the departure abandons the request
(`ORCH-CONSULT/anyone-gone-reserving`). During preparation, it ends the attempt
(`ORCH-CONSULT/anyone-gone-preparing`).

This also holds when the remote leaves before the first private sound. If they
are gone before the switch is recorded, the consultation's result does not list
them among the retained Connections. A remote who comes back on a new Connection is not the
one on hold and hears nobody of the private pair.

## How long the private audio lasts

The pair may hear each other from the recorded switch. That record is the only
source of this right. If it cannot be saved, no private route is renewed and the
prepared ones end. The consultation completes right after it. Silence does not
end the audio and is no failure: a return is still accepted, and only a handoff
waits for the consultant's first sound. A cancel after the switch does not undo
it either.

The right ends at the first of these events:

- a return or a handoff is recorded as applied;
- the outcome of a submitted return or handoff is unclear;
- one of the two private members leaves or loses a right;
- the Session ends, or a new server starts.

Moving a device, and returning after such a move, still need the completed
consultation. Each route also keeps its own expiry.

## Answer a consultation

The consulted person joins with a `connection.offer` of their own, signed with their
own credential. It is an ordinary offer of a new Connection in the same Conversation
and Session, plus one marker:

    "private_consultation": {
      "profile": "connect-private-audio-v1",
      "operation_record_id": "<record of the accepted session.consult>"
    }

The offer has exactly one stream, `sendrecv` audio. The marker excludes
`handoff_preparation`. There is no separate command, permission or operation kind:
operation ID, replay, status and cancellation are those of `connection.offer`.

The record ID names the consultation and grants nothing. The server takes the offer
only from the person whom `session.consult` names, at the membership epoch recorded
then, on a verified Endpoint of their own, while the consultation is `preparing`. It
answers everybody else `forbidden`, also when there is no such consultation. A second
device of the same person gets `conflict` until the call is switched and `forbidden`
after it. A person whose configured phone the server calls answers there and not with
an offer. While other work holds the Store, the server waits a short bounded time and
then refuses with 503 `authorization/authority_unavailable`. Nothing was taken then,
and the same offer with the same operation ID may be sent again.

`completed` means that the device is ready and still muted. The signed result then
carries the same profile and record ID with `prepared_muted: true`. It says neither
that the call was switched nor that anybody was heard. The server goes on to the
switch by itself. One consultation takes one answer: if the device fails or leaves
before the switch, the consultation ends and the agent asks again.

| Language | Join | Read from the completed Connection |
| --- | --- | --- |
| Rust | `Session::answer_consultation` | `Connection::prepared_consultation` |
| Node | `connections.answerConsultation` | `preparedConsultation` |
| Browser | `connections.answerConsultation` | not shown; completion says only that the device is ready |
| Python | `connections.answer_consultation` | `prepared_consultation` |

The method takes the new Connection ID, the record ID, the one audio stream and the
usual mutation options. It refuses any other medium or direction before it sends
anything. A transport that cannot carry a private leg is refused as well: today only
native QUIC and WebTransport can.

`prepared_consultation` only reads. It returns the record ID from the server's signed
result of this offer and nothing for any other Connection. It sends no request and is
no permission. A handle built from an ID alone does not have it.

## Evidence boundary

The qualification driver is `scripts/check-gate6-private-consult.py`. Its report
records actual executed cases, source hashes and executable hashes. The default
lane uses isolated policy/adapter fixtures and local TLS native endpoints.
Decoded speaker markers use distinct owners in the Core scene. The native
confirmation fixture uses two endpoints of one Participant and retains MCU
self-echo suppression; it does not independently prove distinct-owner private
audio. Linux ARM64, remote/native/browser acceptance, named provider rehearsals
with G6-093 configuration, full Gate 6 acceptance and publication are separate
requirements.
