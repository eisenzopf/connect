# Parley reference scenario

The G6-072 application shell in `app/` provides one-command scoped setup,
participant selection, conversation history, invitations, original-operation
recovery and native media controls through the installed public Node SDK.
Run `npm run test:app` here for component checks with simulated SDK clients;
installed execution has separate evidence.

The current source-bound local runs pass all37 installed app checks on macOS
arm64 with Chrome156.0.8078.80 and on Ubuntu24.04 ARM64 with full
Chromium156.0.8078.4. All100 application component cases also pass on both hosts.
These runs cover desktop and320px keyboard flows, denied microphone/camera,
message recovery, identified duplex audio/video, original Connection restart,
permission revocation, offline recovery, same-command restart and owned shutdown.
The original archives, installed files, source bindings and paired AV windows
were independently audited. See [the local results](../../docs/evidence/gate-6/reference-app-local-components-verified.json).
The owner selected ARM Linux and deferred x86 on November2. G6-072 is complete
for the local Mac/ARM profiles; the full Parley scenario remains open.
The earlier bundled macOS21b4de99 result remains in
[its original evidence](../../docs/evidence/gate-6/reference-app-bundled-macos-verified.json).

The earlier `cc45db42` app run also passed37 behavior checks, but its producer
reused Homebrew static Opus despite the requested bundled build flags. Its native
package provenance remains unqualified. The producer and consumers now reject
that cache state; the retained result is explained in
[the codec provenance evidence](../../docs/evidence/gate-6/native-runtime-codec-provenance.json).
Earlier platform results retain their original source and behavior scopes in
the [installed keyboard](../../docs/evidence/gate-6/reference-app-installed-keyboard.json),
[audio](../../docs/evidence/gate-6/reference-app-installed-browser-audio.json) and
[AV component](../../docs/evidence/gate-6/reference-app-installed-browser-av.json) evidence.

The app keeps its private setup manifest, administrator configuration and
credentials on the backend. Application recovery state remains separate from
Connect's journal and database. Only installed public SDK packages perform
Connect operations.

With Node 22.16 or later, the ordinary `@rudeless/connect` 0.1.0 package installed
here, and the matching candidate's `connect` executable on PATH, run:

```sh
npm run app
```

This creates a private `.local/parley` installation, provisions the four synthetic
participants, installs separate credentials limited to their three peers, and
prints the loopback UI URL. It starts neither a model nor a communications
provider. An explicit installed executable or application state location can be
selected with `npm run app -- --connect /installed/bin/connect --state .local/demo`.
No participant IDs, tokens or database changes are entered manually.

### Rehearse the voice stages with simulated people

Two flags add simulated people. Both run on this computer only, and neither starts a
model, a phone company or a message provider.

```sh
npm run app -- --state .local/parley-people --assistant simulated --contacts simulated
```

- `--assistant simulated` starts an assistant that is an ordinary second SDK
  participant with its own credential. It answers the owner's voice calls, calls the
  organizer when asked, and plays a tone. It reports by message what came of a call:
  it says how long it heard sound and never claims to have understood it.
- `--contacts simulated` gives the organizer a telephone and text messages, and the
  booker text messages. The command prints a second address, "Simulated phones". That
  page answers, declines or hangs up calls, presses keys, switches a phone off, writes
  texts and reports them as delivered. Setup creates two conversations and adds the
  operator's phone account and routes to the server's settings
  (`installation/server.local.toml`, written again at each start). The app and its
  pages never see these settings or their keys.

What the page tells apart:

| Fact | Source |
| --- | --- |
| Handed to the phone company, delivered, failed, uncertain | the delivery observations of one's own message |
| Invited, joined, sound ready | the Session, the appearance and the Connection |
| Declined or unanswered, or uncertain whether it rang | the state of Connect's own dial operation |
| Private, returned, handed over | the original consultation and handoff operations |
| Interrupted | no device in a call that Connect still keeps open |

The owner's device in a call lives in the app's process, so Connect cannot see that a page
was closed. A visible page asks the app something every few seconds. When nothing has come
from the owner's page for 15 seconds in the middle of a private talk, the app ends the
owner's device. Connect then ends the talk and gives the caller back to the assistant, and
the owner can ask for a private talk again. Hiding the page counts as leaving, because a
hidden page already stops its sound. Any other call stays as it is.

A delivered text is not a reply, and an uncertain call is not repeated by itself. After a
restart the assistant ends a call that has lost its sound and tells the owner once. A
quotation in a new message comes from what its writer can read at that moment.

With simulated contacts the owner has a telephone too. "Continue on my phone" calls it
while the browser keeps the call. The switch happens only when the owner presses 1 on the
phone, so a mailbox, a wrong key, a declined or an unanswered call leaves the browser call
as it was. "Stay on this device" stops the ringing. If Connect cannot say how the attempt
ended, the page shows that, and nothing is dialled again by itself. To come back, the
owner hangs up on the phone itself and joins again from the browser in the same Session.
That is a new device in the call, so the other person presses "Listen to Owner" and "Start
microphone" once more to hear it. A call with anybody else in it, the assistant included,
stays in the browser: Connect moves only a call between two to a phone. Connect lets only a device end
its own connection, so the page cannot hang up the phone, and the Node SDK cannot be the
target of a device change.

### Talk with a live assistant at a provider

`--assistant vapi` replaces the simulated assistant with one that Connect hosts at
Vapi. The assistant keeps the same identity and place in the conversation; its voice
and its typed answers come from the provider through Connect. The app calls no
provider itself. Calls to a live assistant are billed to the provider account.

```sh
export CONNECT_SECRET_REFERENCES="$PWD/.local/secret-references.toml"
npm run app -- --state .local/parley-live --assistant vapi --vapi-assistant <assistant id>
```

- The key is never given to the app as a flag or written into its files. The file
  that `CONNECT_SECRET_REFERENCES` names (mode 600, see `docs/SETUP.md`) must hold a
  reference `[references.VAPI_PRIVATE_KEY]`, either `storage = "environment"` with
  `variable = "VAPI_PRIVATE_KEY"`, or `storage = "keychain"` with
  `service = "Connect/provider"` and `account = "vapi"`. With the first, the variable
  must be set in the shell that starts the app, which hands it to the Connect server
  alone.
- Without a usable reference the app stops with `app-live-assistant-key` before it
  creates anything. It never falls back to the simulated assistant.
- `--vapi-assistant` is the id of an assistant in the provider account. Make a new
  one for this example and keep its id, like every provider answer and recording,
  under `.local/`.
- The setup creates the conversation with the assistant and names it in the server's
  settings, because Connect hosts an assistant only in conversations bound to it
  there. Open that conversation in the page; the assistant is labelled
  "Assistant (live, Vapi)" and the page says that calls are billed.
- `--assistant vapi-loopback` runs the same path against a stand-in on this computer
  (`fixtures/vapi.mjs`). It is labelled as a loopback provider and proves nothing
  about a live assistant.

`node scripts/check-reference-app-live-assistant.mjs --provider vapi|loopback` (from
the repository root, with `--consumer`, `--connect` and `--output` as for the other
rehearsals) first shows that a start without the key fails, then makes one call and
records its length. It has no default provider and repeats nothing by itself.


A change must name the other person's device. After the owner took a call over from the
assistant, Connect shows the owner the phone of a caller whom it called, and no device of
somebody who was in the call with a browser before the owner joined. The second kind of
call stays in the browser. The first kind continues on the owner's phone: the caller's
phone is not dialled again and keeps its connection and its call.

The app's rehearsals drive these stages in Chromium against a real server. Their comments
show the arguments:

| Script | Stages |
| --- | --- |
| `scripts/check-reference-app-stages.mjs` | messages, the assistant's calls, private talk and takeover |
| `scripts/check-reference-app-contacts.mjs` | text messages and the organizer's telephone |
| `scripts/check-reference-app-devices.mjs` | the owner's change to a phone and back |
| `scripts/check-reference-app-journey-move.mjs` | takeover of a caller on a telephone, then the owner's change to their own phone |
| `scripts/check-reference-app-continuity.mjs` | follow-up, lost answers and restarts |

For an explicit developer CPU diagnostic, append `--cpu-profile bounded`. Only
the app's Node process is sampled, for at most 120 seconds or until its original
shutdown. Raw profiles have a private 8 MiB cap and stay in `.local/.../logs/`.
The installed rehearsal's optional `--profile-app-cpu` flag retains only curated
app/SDK module basenames, source lines and sample counts in its browser report;
raw profiles and absolute paths are excluded from CI artifacts. Sampling has
overhead and does not change request deadlines, media thresholds or authorization.

Setup profile 3 retains the original media Endpoint decisions and adds only the
literal connection.end, stream.subscribe and stream.unsubscribe participant
permissions needed for the new controls. Earlier profile-1 and profile-2
directories are refused unchanged. Use a fresh explicit state directory such as
`--state .local/parley-media`; existing grants and saved operations are not
expanded or rewritten to adopt the new workflow.

The UI opens audio or audio/video Connections in accepted Sessions and exposes
mute/unmute, hold/resume and original Connection end. Original Connection/Stream
IDs are saved before SDK submission. “Listen to” selects a present peer's audio;
“Watch” selects their video through the public participant/kind selector.
“Stop watching” removes only the negotiated incoming video binding, preserving
the local camera publication. Consented Sessions remain live as they progress
from accepted through ready and active; a view refresh retains their original
capture binding. Ending, closed, absent or changed scopes still stop media.
Both current local macOS and native ARM64 Linux runs verify these controls
and identified VP8 capture/render; x86 qualification is deferred.

Joining negotiates native resources. Explicit “Start microphone” or “Start
microphone and camera” begins browser permission, capture, encoding and playback.
Stop media releases local tracks, WebAudio, codecs, queued frames and requests.
Capture also stops when the page is hidden/offline or its actor, Conversation,
Connection or negotiated binding changes. There is no automatic capture restart.
The browser holds no backend credentials. Per-packet native checks and a separate
owned read-only signed control supervisor retain current authorization; retiring
that supervisor cannot cancel the client owning original actions/native media.

The app's private same-origin HTTP media boundary batches at most eight original
packets per request to amortize round trips. `POST /api/media/send` accepts
`{leaseId, streamId, packets: [{sequence, remainingMs, packet}]}`; each packet is
the original `{kind: "rtp", base64}` or `{kind: "clock", report}` value.
`remainingMs` is an integer from 1 through 200 and continues counting down during
the batch. The response's ordered `submissions` retain each original
`datagramSequence` and either its SDK `local-media-queue` boundary or `expired`.
`POST /api/media/receive` accepts `{leaseId, streamId}` and returns
`{packets: [...]}` with zero through eight ordered original RTP/clock/gap values.
It long-polls the first packet, then drains for at most four milliseconds without
waiting to fill a batch. The bridge rechecks the current binding between packets;
the SDK and service still authorize each original packet. RTP stays within 1180
bytes, requests/responses within 64 KiB, and original source timestamps, frame
queue capacities and playback limits are unchanged. A fragmented video frame's
remaining packet sequences precede its next sender report.

The AV rehearsal uses separate owned synthetic red/green cameras and requires
the other marker at decoded, painted output, with video source-clock reports;
those checks do not use a local preview as evidence of reception.

Source RTP timestamps retain each device's original clock. The application
calibrates that clock to the page's monotonic time at first accepted capture and
pairs its extrapolated current RTP point with current NTP time in sender reports.
This avoids treating a device clock's arbitrary origin as page elapsed time.

The installed rehearsal additionally checks actual tracks after explicit stop,
a controlled late device result after cancellation, real microphone permission
revocation, offline retirement and participant switching. The delayed result
uses a real owned synthetic browser stream; it models promise delivery rather
than claiming an OS permission dialog was exercised. Both current local profiles
pass actual ended-event and stop-cause checks; x86 is deferred. The
old fake permission-UI bypass is removed; explicit browser permission grants
remain limited to owned synthetic devices.
The rehearsal explicitly launches the installed full Chromium browser in headless
mode. It clears prior permission overrides before applying a camera-only grant
to revoke the microphone; adding another grant alone does not revoke one.

After going offline, capture and mutations stay stopped and passive polling
stays suspended until an explicit Reconnect refreshes current access. Original
Connection end happens before replacing the owning SDK client, and recovery
observes the same saved operation ID. Identical reads already in flight share
work only within the same actor, selector and SDK owner. No snapshot or
authorization result remains cached after that work finishes.

Ctrl-C joins the app, its SDK helpers and its owned server. Repeating the same
command preserves the original ports, identities, issuance IDs, absolute expiry
and application state. Interrupted child installations use `connect issue-resume`;
changed assets, a different runtime, expiry or an unsealed initial bootstrap
refuse and retain the original state for inspection. This is the local synthetic
profile. Both local profiles pass video and lifecycle checks. The owner deferred x86 qualification; the later full Parley scenario remains unfinished.

G6-071 defines the reusable example in [scenario.json](scenario.json). It has
seventeen stages, explicit audiences, business gates, observable outcomes and
public SDK target-contract mappings. The owner, assistant, booker and organizer
are required; the observer is optional. Synthetic travel facts and approval
policy belong to this example.

The scenario follows the [October 13 Parley implementation status](https://github.com/eisenzopf/parley/blob/b2984928916a3b6ccca5c501457e509cd7a50df7/docs/CONFERENCE_IMPLEMENTATION_STATUS.md)
and its [task-content profile](https://github.com/eisenzopf/parley/blob/b2984928916a3b6ccca5c501457e509cd7a50df7/docs/UCTP_CONFERENCE_PROFILE.md#L210).
The prepared upstream checkout is older; no upstream files were edited. The
example uses canonical Connect operations instead of importing the older
application-specific wire dialect.

The owner opens a browser conversation with the assistant. After the closing
speech and authoritative Session end, the assistant gathers an itinerary from
the booker. An attributed affirmative reply to the organizer's call-permission
question permits the organizer invitation. Private consultation holds the same
organizer leg silent. Owner consent and an assistant action are both required
before takeover. A proposal requires an attributed owner decision for that exact
proposal before four separate follow-ups to the selected people.

The later Parley demo moves to the phone on answer/readiness. This Gate 6 example
selects the approved configured DTMF `1` profile, so wrong-digit and no-confirmation
failures can be rehearsed. Answer alone cannot replace confirmation. The policy
and stage graph are identical in fixture and live modes; only model, telephone,
SMS and contact bindings change. Binding a live definition does not activate a
provider. Named live rehearsals require their G6-093 configuration.

Run the isolated definition and transport fixture checks from the repository root:

```sh
node --test examples/parley-on-connect/tests/*.test.mjs
```

The checks validate every stage against `contracts/sdk-gate-6-api.json` and the
canonical envelope schema. Historical context uses the public validated raw
`message.history` interface. The scripted assistant always labels its output
`SIMULATED`; its output cannot become an owner decision.

`rehearsalPath(bound, { consultation, observer })` supplies the common ordered
stage definition for both fixture and live bindings. Select `takeover` or
`decline-return` explicitly; the optional observer changes only the selected
audiences. The function preserves every business gate, observation requirement
and A6 mapping. It refuses cycles and unresolved branches. Its call lists describe
available public SDK actions, including alternative status/cancel actions; they
are not an instruction to invoke every listed action. Selecting a path satisfies
no consent, readiness, delivery or approval gate and executes no communication.

`fixtures/index.mjs` composes the scripted model, three UDP SIP/RTP participants
and a Telnyx-style SMS HTTP fixture. Supply an absolute isolated state directory
under the repository's ignored `.local/`. The fixtures bind only `127.0.0.1` and
use reserved synthetic `+12025550100` through `+12025550104` addresses. Each
speaker has a distinct G.711 mu-law tone; tests independently decode the samples.
The owner phone waits for three actual prompt frames before returning its
configured RFC 4733 digit. Wrong-digit and no-confirmation profiles are available.

SIP is a deliberately small PCMU/UDP fixture profile: INVITE, ACK, CANCEL, BYE
and OPTIONS, eight retained dialogs, explicit refusal of unsupported codecs and
re-INVITEs. It does not implement carrier routing, TLS, SRTP, registration or
crash recovery. Media timestamps preserve elapsed time through a pause. Exact
duplicate invitations share one leg; ended dialogs cannot restart media. SIP
and RTP sources are bound to the original loopback peer ports. `close()` fences
new work and drains owned timers and sockets.

The SMS fixture uses a public test signing seed and bearer. Its HTTP acceptance
response says `queued`, not delivered. Delivery/failure callbacks are explicit
fixture actions, signed over the timestamp and exact raw bytes. A serialized
ledger retains up to 256 accepted effects, refuses corrupt state, and survives
restart. Equal bodies are separate intended messages: the fixture does not invent
a provider idempotency key. Withheld acknowledgement tests retain the original
accepted effect without retrying. This ledger models fixture acceptance only;
Connect's journal and current authorization remain responsible for recovery.

Tests retain synthetic state under `.local/gate-6/reference-scenario/` regardless
of the caller's working directory. They passed on Node 26.7.0/macOS arm64; the
declared Node 22 minimum and Linux lane have not been qualified here.

G6-071 verifies the shared scenario/path definition and simulated peers over real
loopback HTTP and UDP. Both consultation branches and observer choices use the
same stage path under fixture and live bindings; 19 definition/fixture checks
pass locally. Installed SDK execution belongs to G6-069 and G6-072–G6-080, which
depend on this definition task. This evidence does not launch a model, contact a
provider or qualify the full browser/telephone application journey. Those later
tasks and Gate 6 acceptance remain open.
