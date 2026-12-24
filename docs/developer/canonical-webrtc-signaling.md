# Canonical WebRTC signaling component

G6-051 implementation is complete for the recorded local functional scope. The
public browser surface exports `CanonicalWebRtcSignaling` and owned voice/video
sessions using signed `connect/2` control. All four installed Chrome/Firefox
60-second AV profiles and all four transition-control cells pass with both signing
algorithms and real UDP failure. See the
[completion evidence](../evidence/gate-6/browser-fallback-completion.json) for exact
versions, hashes, original-intent journal counts and requirement mapping.

The default canonical server leaves WebRTC disabled. Protected `[webrtc]`
composition requires signed WSS, Local media addressing, an `opus` or `opus-vp8`
profile and 1–512 peers within the connection limit. Remote ICE/TURN remains a
separate task. Current control parity does not qualify successful movement-media
quality, repeated outage recovery or Gate 6 acceptance. The chronological
checkpoints below retain their original source-specific observations.

The component borrows the authenticated `BrowserClient` and takes ownership of
one supplied `RTCPeerConnection`. The caller configures transceivers, channels
and capture before transferring that peer; capture tracks remain caller-owned.
Conversation, Session, Connection, participant, revision and logical operation
IDs are explicit. The component snapshots offered capabilities and streams before
its first asynchronous operation. It gathers complete ICE before sending one
signed `connection.offer` with `substrate: websocket+webrtc` and the frozen
`substrate_setup` SDP shape.

The original exact SDP, payload, scope and submission-attempt flag remain
available after failure. A missing answer, lost response or timeout cannot
generate another SDP offer or operation ID. Recovery must inspect the original
operation using current authorization. Local close/cancellation does not issue
durable operation cancellation or invent a remote outcome. The shared client's
existing timeout policy can retire uncertain physical control; this helper does
not add a second control transport or retry policy.

An answer must match the original Conversation, Session, Connection and operation,
name the same substrate, and select unique offered stream IDs and kinds. SDP is
bounded to 512 KiB and applied through the browser API. Applying an answer is a
signaling observation: actual media requires independent ICE/DTLS, decoded
content and presentation evidence.

Canonical incoming ICE uses `sdp_mid` and `sdp_m_line_index`, converted explicitly
to the browser's camel-case fields. Candidates arriving before the answer wait
until the remote description is applied. One serialized queue has a lifetime
limit of 64 candidates/64 KiB, including work held inside the browser API; one
candidate is limited to 4 KiB. Foreign scope and operation candidates are ignored.
Malformed candidates or exhausted bounds retire the owned peer. Terminal
Connection/Session/Conversation events and shared control loss remove listeners,
gathering callbacks and queued candidates, and close the peer once.

Verification uses controlled peer and WebSocket boundaries. Two signing
algorithms exercise the actual `BrowserClient`, signature verification and
canonical frame encoding, without a WebTransport API. These are component tests,
not TLS/network, installed Chrome/Firefox, Core WebRTC or actual media tests.
The subsequent peer-state correction has 279 passing SDK tests, including
15 signaling methods; see the separate peer-lifetime evidence.

Next, complete the wider media profiles, data/transition routing and run
forced WT/UDP failure in Chrome and Firefox with the same
Conversation and transition intents. Current authorization, uncertainty,
permission/background/resume, loss and owned teardown remain required.

## Explicit local server profile

The canonical server configuration can install the media host before physical
intake. WSS control and its exact allowed web origin remain explicit:

```toml
[websocket]
bind = "127.0.0.1:8443"
mount_path = "/connect"
allowed_origins = ["http://127.0.0.1:8080"]

[webrtc]
profile = "opus-vp8"
max_peers = 8
```

Use `profile = "opus"` for one duplex mono Opus stream, or `"opus-vp8"` for
that audio plus one duplex VP8 camera or screen. Both use the reviewed Opus 48 kHz/20 ms
mono profile with a 32 kbps receive limit. Opus SDP retains its required `/2`
mapping. VP8 advertises the local 640×360/30 fps capacity, preserving the
peer's directional receive parameters and negotiated payload IDs.

`max_peers` must be 1–512 and within the server connection limit. The profile
requires configured WSS. Both Local and Remote network profiles can install the
host; Remote requires explicit media addressing. Public addresses, ICE servers,
relay policy and protected TURN secret references are described in
[native network configuration](native-network.md). Installation alone does not
qualify a remote media route; the remaining G6-054 network, recovery and browser
quality matrix is still open. Unknown profiles or fields refuse.
Omitting `[webrtc]` leaves WSS control available without a media host.

ICE restart is not yet installed on the canonical Connection control path. The
[ICE restart contract](../../contracts/webrtc-ice-restart.md) defines its bounded
request shape and remaining Store/Core, physical-peer, SDK and HTTP work.
Recovery must retain the existing Core-reserved peer; the separate upstream
WebSocket/WHIP signaling routes do not grant authority over canonical resources.

A participant still needs an enrolled signing Device, a verified WebRTC
Endpoint with the actual media capabilities, current authorization and an
accepted Session. Submit an original scoped `connection.offer`, observe its
journal completion, then apply an explicit original receive selection. The
configuration alone does not establish a live Connection or media consumption. Participant audio selectors can retain future audio intent; this fixed RTC
profile requires selecting the counterpart's original video stream ID explicitly.
A future-video Participant selector requires renegotiation and refuses with
`unsupported-media-profile`.

The example owns one signed `auth.keepalive` every 20 seconds, with a five-second
request bound and at most one pending renewal. Media RTP does not renew the
60-second control reachability registration. Closing the original client cancels
its timer/request; a renewal refusal closes that peer without retrying a mutation.
WSS uses normal platform TLS trust; isolated qualification profiles are described
in [browser-profile-trust.md](browser-profile-trust.md). Server HTTP operation
and status semantics remain in [canonical-http.md](canonical-http.md), with
unchanged shared OpenAPI contracts.

## Durable offer preparation

The initial Connection intent contract now accepts `websocket+webrtc` and maps it
to the already provisioned `webrtc` Endpoint technology. Its SDP setup must have
the matching `kind`, a `v=0` CRLF prefix, no NUL, and at most 512 KiB of UTF-8.
The serialized offer is limited to 544 KiB, with at most 32 KiB of non-SDP
metadata. Native QUIC/WebTransport offers retain their 32 KiB limit. These are
contract bounds; the WebRTC engine must still parse SDP and validate the actual
selected media before exposing IO.

Trusted preparation selects exactly one verified Endpoint for the authenticated
Device and the intent's technology. A same-Device QUIC Endpoint cannot satisfy a
WebRTC offer, or vice versa. The original selected Endpoint, exact SDP and all
other intent fields remain immutable on replay. The Store preparation API and
current Connection projection enforce the same technology binding. These APIs
are trusted backend operations; this checkpoint adds no browser provisioning or
new HTTP endpoint.

Preparation creates only a dormant Connection and an accepted original operation.
It allocates no WebRTC peer, starts no physical effect, and reports no media
readiness. Endpoint revocation prevents current selection, projection and new
attempt issuance. Under current owner authorization, historical receipt reads
remain possible; those reads do not restore the revoked Endpoint or grant IO.
The protected service composition below retains this preparation boundary before
starting its original physical effect.

## Owned transport preparation

The internal server component `canonical_webrtc::Peer` starts from a Store-issued
origin and consumes its non-cloneable original attempt lease. It accepts no caller
SDP, Device or Endpoint selector. The backend retains the owner outside answer
and connection waits, so a cancelled wait cannot discard or replace that lease.
The original attempt remains available by reference for later attributed Core
readiness or cleanup work.

One worker owns SDP application and ICE/DTLS observation on the exact original
`WebRtcPhysicalBinding`. Trusted service composition first attaches the current
WSS peer to the Session, reserves its typed Core WebRTC Connection, and configures
its controller. Only then may that binding start its one physical allocation.
The binding and Core route retain the host capacity permit through actual RTC
close and original controller/resource cleanup.
Explicit shutdown callers share the original completion; dropping one shutdown
wait cannot take its join. Owner drop or supplied physical cancellation fences
the worker. Current Store lifetime checks retain no domain reader while idle;
current answer/connection observations reacquire their own source read.

Before allocation, the worker parses the saved original SDP and checks active
media kinds/counts against the original logical stream intent. SCTP channels share
one application m-line. This is transport preparation, not Core stream admission:
Codec, direction, MID/SSRC, subscription, media packet and transition authorization
belong to the canonical adapter/controller integration. The component exposes
no media frame interface. An SDP answer or ICE/DTLS connection cannot complete the
durable media operation. The default canonical WSS route does not install this component; no new HTTP
endpoint or fallback support is advertised.

Four local server-library tests verify actual loopback ICE/DTLS, current endpoint
revocation while prepared/idle, original attempt custody, refused foreign origins
and unoffered media, deadline refusal and owned cleanup. A test-only gate holds
close pending after a shutdown wait is dropped: both capacity and the actual
configured UDP port remain occupied. After the original close completes, that
port can be rebound. The ordinary library also compiles with `cfg(test)` disabled.
These checks use trusted isolated Store admission; they do not qualify signed
canonical WSS dispatch, browser interoperability or decoded media. Details are in
[the peer-owner evidence](../evidence/gate-6/webrtc-peer-owner.json).


## Protected canonical WSS SDP dispatch

`Service::install_canonical_webrtc` installs one trusted signaling host before the
first physical admission. Configuration is sealed by that admission. This hook
is not a public command or JSON configuration field. The server's
`canonical_webrtc::SignalingHost` composes the existing owned peer with a bounded
capacity pool. Its protected profile requires exactly one mono Opus or G.711
audio codec and one logical audio stream. Video and SCTP remain implementation
work; this is not the final Gate 6 browser media profile.

A WebSocket offer enters the same signed canonical handler and Store authority
as other transports. The exact verified `webrtc` Endpoint is selected, one
original offer attempt is issued, and its lease enters outer service-worker
custody before the first setup suspension. The host receives the exact context
already reserved by Core; it cannot allocate a second peer context. Exact replay returns the existing operation record without starting a
second peer or resending an SDP answer. An origin-issuance or capacity refusal
retains that original lease for attributed cleanup.

The host derives the selected RTP payload mapping from the actual original SDP
and engine answer. The service independently plans streams against current
Session acceptance, verified Endpoint capabilities and the authenticated
principal. Stream identity, medium, direction, codec, clock, channels and
participant must agree. It binds one immutable answer payload into the current
invocation grant. The physical signed writer admits exactly that payload with
the original Conversation, Session, Connection, operation and reply correlation;
the existing native-prepared datagram policy is unchanged. Standalone ICE
candidate admission is still required; this path gathers complete ICE in SDP.

The initial RTC preparation borrows the actual originating Store reader through
the saved origin. It revalidates that exact reader against the Store rather than
reentering an authority fence already held by the signed command. The tracked
worker releases every initial reader after answer/refusal, retains the peer after
answer delivery, releases the original command grant during idle waits, and observes spontaneous peer closure, physical
retirement, installation stop and the original preparation deadline. It joins
actual peer close before recording Store retirement. SDP and ICE/DTLS leave the
operation preparing, with no admitted managed Session Connection, media-ready result or fabricated
lifecycle success. The default host continues to advertise control only.

### One owner for every browser connection

The in-memory Session owner holds a browser's media connection from its offer to
its end, as it does for QUIC and WebTransport. The choice is made once, when the
offer is admitted. Subscribe, unsubscribe, hold, mute, codec change, ICE restart
and `connection.end` follow that owner. Results go to the Session journal; no
setup state is stored.

Two answers differ from the earlier browser path, and match native applications:

- An offer that was answered but not confirmed when the server is killed is
  settled as `unknown`. It was `failed` with `interrupted`. The server cannot
  know whether the browser had taken the answer.
- After the Endpoint is revoked, a repeated offer is refused with 503
  (`temporarily_unavailable`). It returned the earlier outcome. That outcome
  stays readable with `operation.get`.

The recorded attempt of a browser command is no longer listed under `effects`
of its operation.

A browser cannot yet renew its credential during a call: `auth.refresh` is
refused with 403 and leaves the call as it was. When the credential expires, that
person's connection ends; the other people's connections stay.
The owner accepted this on December 24, 2026 until the migration is finished; see
[the exception](../../contracts/connect-uctp.md#credential-renewal-during-a-browser-call).
Give a browser a credential that outlasts the longest expected call.

Temporary metadata contention grants no IO. RTC setup and answer observations
wait for fresh read admission within the original preparation/observation deadline,
and stop on physical retirement. Only reads are retried: SDP creation, peer
allocation, signed answer submission and the original Store attempt are not
repeated. The service also bounds originating reader/answer-plan preflight.
Worker negotiation and HTTP3 fixture authentication futures are heap-owned at
async composition boundaries. Verification uses the default worker/test stack.

RTC close now uses the recorded dependency patch
`gate6-webrtc-driver-close-join.patch`. An abort request alone does not confirm
cleanup: the actual driver must finish destruction before close returns. The
original handle remains owned if an observer cancels its wait. The separate
[driver-drain evidence](../evidence/gate-6/webrtc-driver-drain.json) records a
forced pending UDP destructor and 64 public RTC close/immediate-rebind iterations.

The current protected integration has 20 passing selected methods: 12 WSS,
7 RTC owner and 1 decoded WebTransport regression. The final run uses
the default worker stack. Full scope, bounded repetitions, source/artifact guards
and earlier failures are recorded in [the WSS dispatch evidence](../evidence/gate-6/webrtc-wss-dispatch.json).


## Deferred primary RTP delivery

The recorded `gate6-deferred-owned-rtp.patch` adds a driver-owned primary RTP
submission boundary. Queued jobs hold an opaque producer and a one-use delivery
ticket. The producer supplies its packet only when the RTC driver invokes it
against a borrowed socket sink. This is the boundary where the Core
adapter calls `QueuedMedia::deliver`, retaining fresh source and target
permission through the actual UDP future.

`TrackLocalStaticRTP::owned_rtp` returns an owner before asynchronous queue
admission. Result observations share the original worker; cancelling an observer
does not cancel that ownership. `cancel_and_drain` requires the original driver
receipt after callback and IO destruction. Missing receipts remain unconfirmed.
A cancelled write that may have started reports an unknown outcome and is never
automatically retried. A producer returning success without a socket write cannot
produce a successful delivery receipt.

The initial supported path is negotiated PCMU/PCMA, 8 kHz, one channel, with an
exact sender SSRC and payload binding, current and requested sending direction,
and the reviewed immediate interceptor pipeline. Its transport-cc feedback is
allowed; retaining repair profiles are refused. The ordinary queued RTP writer
is unchanged. The staged canonical adapter consumes the exact port-owned queued
frames through this boundary.

The [reproducible probe](../evidence/gate-6/webrtc-owned-rtp-probe.rs) exercises
actual loopback ICE/DTLS/SRTP with an instrumented permission fixture. It verifies
packet content, queued expiry, revocation before callback, foreign SSRC/payload,
direction withdrawal, a cancelled result observer, actual pending UDP destruction
before permission release, no late packet, and subsequent delivery on the same
peer. These are driver-boundary checks. The probe does not implement or qualify
Core `QueuedMedia`, canonical media admission/readiness, Opus/VP8/SCTP, installed
browsers, or the complete fallback journey. See
[the scoped evidence](../evidence/gate-6/webrtc-owned-rtp.json).


## Core port audio egress

`rvoip_webrtc::media::core_audio::CoreAudioEgress` consumes the egress receiver
belonging to one exact Core `AdapterMediaPort`. It accepts no arbitrary queued
frame, payload, stream ID or source permission. Binding checks the Core audio
format against the actual track encoding; each write is independently checked
against the current negotiated RTC sender by the driver. A selected sibling
codec cannot silently rewrite the requested payload type.

`submit_next` waits for that port's queued frame and the existing shared
audio/DTMF sequence owner without retaining a Core reader. Its deferred producer
calls the production `QueuedMedia::deliver` inside the RTC driver. Fresh source
and target authorization, original frame age, cancellation and route generations
therefore cover the actual socket future. Sequence and timestamp allocation
happens only inside that guarded call. Unknown submissions burn their sequence
and are never automatically repeated. A pending write retains the shared writer
even if the queue owner is dropped, so rebinding cannot restart the SSRC timeline.

The physical adapter must retain its existing shared RTP writer for the complete
track lifetime, independently of port retirement. The caller must register
exact-port cleanup before binding and retain every
returned original `OwnedRtpWrite` through `cancel_and_drain`. This component does
not own physical peer shutdown or report stream readiness. A missing original
driver receipt remains unconfirmed cleanup even if another owner subsequently
closes the physical peer. The driver destroys uninvoked producers and their
sequence custody before acknowledging definite pre-write refusal.

This is the initial G.711 mono egress implementation used by the protected
canonical server adapter. The peer and engine share one configured
primary codec table, so single G.711 peers allocate an actual G.711/8 kHz track
and shared writer. `RvoipPeerConnection::core_audio_egress` derives the unique
completed SDP mapping and peer-owned track/SSRC, checks stable connected state
and exact Core format, and retains the physical peer. It rejects ambiguous or
mismatched candidates before taking the queue. Configured preference alone does
not prove final codec selection; payload-aware multi-codec media and active-clock
changes remain work.

The [peer audio probe](../evidence/gate-6/webrtc-peer-audio-probe.rs) verifies
actual PCMU with dynamic PT109 and PCMA with PT8, two exact packets per peer,
refusal without queue consumption, retained ownership and physical close. Its
[scoped evidence](../evidence/gate-6/webrtc-peer-audio.json) records eight assertion
groups, the twelve Core probe regressions and twenty Connect methods separately.
The protected service integration now supplies ingress, owned port pumps and
cleanup, canonical Core admission and sealed actual readiness. Opus/VP8/data, timing,
MID/SSRC mapping and browser qualification remain open. The [Core egress probe](../evidence/gate-6/webrtc-core-egress-probe.rs) uses
actual Core controllers/queues and a real RTC pair with isolated policy and
synthetic capture fixtures; its [evidence](../evidence/gate-6/webrtc-core-egress.json)
keeps those limits explicit.


## Fresh original-offer continuation

`Store::resume_webrtc_offer_authority` reacquires current control for the exact
original Store-issued WebRTC origin and non-cloneable attempt after the SDP
handler releases its readers. It restores the original offer request, checks the
current credential, key, Device, Endpoint, membership, runtime owner and original
attempt, and derives a media read under that same new proof. It never prepares or
begins another attempt. Caller cancellation/deadline and the original source and
operation expiry bound acquisition; fresh authorization cannot renew those bounds.
An expired attempted operation remains uncertain, rather than becoming successful.

The protected G.711 service path now waits for the original handler to finish
and releases its originating readers before network resource observation. A
connected peer with no primary RTP remains `Preparing`; an independent
Conversation writer can run during that wait. The exact original physical
lifetime and host completion cancel a pending resource wait when that owner
retires. Observer cancellation retains the original source job and cleanup join.

After actual resource observation, the service reacquires the original offer's
current Store proof and derives its media read under that same interval. The
bounded control hook stages only the original selected streams, admits the
participant once, and commits readiness from the actual controller, activation,
peer, bindings and managed Session. Only precommit participant revision conflicts
may retry admission; metadata contention retries the same observation and
original effect. A fresh proof cannot renew the original source/operation expiry.
No reader survives into idle resource monitoring.

The local signed-WSS cases verify genuine primary RTP, original completed replay,
current endpoint withdrawal, and original RTC/source/port/controller joins before
slot and live-peer Core quota reuse. A remote UDP close is detected through the
pinned ICE policy (5 seconds disconnected plus 25 seconds failed detection),
rather than an invented close acknowledgement. Retirement appends its causal
journal event while preserving the original completed result and effect. WSS
control remains usable after the media route retires.

## Explicit RTC audio subscriptions

Protected WSS `stream.subscribe` and `stream.unsubscribe` use their own current
signed command and original Store stream-operation lease. The service checks the
actual originating WSS `PeerAdmission` against the installed RTC route, as well
as the current WebRTC Endpoint and original runtime Connection/generation. A
second WSS peer using the same credential cannot begin the original route's
mutation. Completed replay reads the same journal outcome under current authority.

Typed public participant and stream selectors resolve through the guarded Core
scene. The current source/receiver reads belong to that same command interval;
Core commits only its exact selection plan. Audio routing uses the existing
negotiated mixed port, with no SDP/native counteroffer or resource replacement.
Other media or a selection requiring new negotiated resources is explicitly
unsupported in this profile. Later routing revisions keep the original resource
monitor current while its actual bindings and activation remain identical;
initial readiness completion still requires its exact original revision.

With no selected source, the mixer emits no audio packet. Actual received media
continues to require fresh source and receiver permission through the final UDP
write. Unsubscribe removes delivery, and explicit reselect can restore it on the
same physical peers. Metadata contention retries only the captured original
outcome; it cannot repeat the routing effect or retain idle command readers.

The [stock RTC subscription evidence](../evidence/gate-6/webrtc-explicit-subscriptions.json)
records two signed EdDSA/ES256 journeys with independent G.711 decoding, no
implicit receive, same-credential foreign-peer refusal, replay, stale/unsupported
refusal, unsubscribe/reselect with reverse positive control, and publisher
Endpoint withdrawal. Those cases and all fourteen existing WSS methods plus one
decoded WebTransport regression pass on the same guarded source and executable.

## Explicit RTC termination

Signed `connection.end` requires its own current permission and the exact
originating WSS peer and RTC route. The service retains one original Store
stream-operation lease while Core closes the installed RTC connection. A
successful returned Core call and confirmed absence of that original route are
both required before it captures an ended receipt. The adapter retains physical,
source, port and controller cleanup custody through the joins; absence after an
uncertain call cannot manufacture a successful outcome.

Deadline, stop or cleanup uncertainty keeps the original attempt uncertain.
Metadata retries record only the captured actual success and cannot repeat the
close. A completed replay uses current journal authority, returns the same end
receipt and never creates another peer. The WSS control connection remains usable
after its media connection ends.

The [explicit end evidence](../evidence/gate-6/webrtc-explicit-end.json) records
both signing algorithms, real marked duplex before termination, original resource
and quota release, completed replay, continued WSS use, and refused end without
scope while duplex stays usable. Four RTC methods plus all fourteen existing WSS
methods and one decoded WebTransport regression pass. Separately injected
service-level pending-close/lost-receipt/deadline uncertainty remains unqualified.

The default host still makes no browser media advertisement. Wider RTC lifecycle control, reoffers, DTMF,
reconciliation/query/credential refresh, broader Opus/video/data profiles,
ICE/MID/SSRC/source-clock profiles, actual Chrome/Firefox forced fallback and
approved Linux/remote hosting, package and full acceptance qualification remain
required. G6-051 remains in progress.


Idle RTC readiness now reconciles current durable Session roles through the
shared bounded role projection. Signed EdDSA/ES256 fixtures verify actual Core
observer projection, publication silence with reverse decoded audio, restoration
and superseded-operation replay without reinstating an old role. Short registry
and activation metadata exclusion no longer establishes withdrawn authority;
fresh authority and actual resource checks still follow after unlocking.

The [current role checkpoint](../evidence/gate-6/webrtc-current-roles.json) records
controlled negative/fixed cases and the original failed repetitions. The
[subscription contention correction](../evidence/gate-6/webrtc-subscription-contention.json)
keeps one original command while waiting for the scene tick slot or source
metadata before commit. It preserves the original deadline, cancellation,
current authorization and exact revision. A genuine revision conflict remains a
conflict; uncertain operations are never resubmitted.

The same six component cases fail on the original implementation; all35 fixed
Core scene methods pass. The unchanged signed journey passes all21 selected
RTC/WSS/WebTransport methods, four quiet six-method RTC repetitions and two
native QUIC regressions. Full G6-051 media/browser/hosting/package and acceptance
qualification remains open.


## Signed RTC runtime gates

The protected RTC audio profile accepts signed `connection.update` actions
`hold`, `resume`, `mute` and `unmute` on the original WSS peer and confirmed
Connection. The current named permission, exact Endpoint/runtime generation,
expected stream revision and Store command lease remain mandatory. Unknown
streams and unsupported quality/codec actions are explicit refusals. Gates use
Core's held control and drain admitted IO before committing; they retain the
original negotiated ports and opening budgets without another SDP offer.

Mute suppresses the endpoint's publication while preserving playback. Hold
directions describe the endpoint: `recvonly` preserves playback, `sendonly`
preserves publication, and `inactive` pauses both. Resume restores both allowed
directions. The receipt captures Core's returned historical gate states.
Completed replay needs current authority and never reinstates superseded gates.

The [runtime gate evidence](../evidence/gate-6/webrtc-runtime-gates.json) records
both signing algorithms, independently decoded audio through each edge, source
and permission refusals, replay, unchanged bindings/allocations and subsequent
original-resource termination. All23 selected RTC/WSS/WebTransport methods,
four quiet eight-method RTC rounds,40 Core component methods and six native
regressions pass. Service failure/deadline and broader media/browser/hosting
profiles remain separate qualifications; G6-051 remains in progress.


## Bounded canonical Opus audio

The protected host accepts one mono Opus stream at 48 kHz, 20 ms and a
32 kbit/s encoder target. Its canonical channel count is one; its actual SDP
retains `opus/48000/2`, as required even for mono by
[RFC 7587](https://www.rfc-editor.org/rfc/rfc7587.html#section-7).
Both actual offer/answer parameter sets must fit the fixed encoder profile.
Incompatible bitrate, stereo, constant bitrate or packet-duration preferences
refuse. Additional active video/SCTP sections refuse even when the logical offer
claims only audio. Video and data need their own canonical adapters.

The actual track, SSRC and selected payload type remain bound to the exact Core
port. This first profile admits one mono 20 ms Opus frame per RTP packet,
checking its TOC and length using the
[RFC 6716 framing](https://www.rfc-editor.org/rfc/rfc6716.html#section-3).
Egress advances by 960 samples rather than compressed byte length. Current Core
source/audience permission and the original owned driver write still cover IO.
The shared codec factory now uses the approved 32 kbit/s mono target; stereo
retains its existing 64 kbit/s target.

The [local evidence](../evidence/gate-6/webrtc-opus-audio.json) records both
signatures with real Opus encoding and independent decoded duplex tones,
48 kHz RTP timing, explicit subscription withdrawal/reselection and original
resource cleanup. Four signed unsupported SDP profiles retire without media
admission. There are 27 final RTC/WSS/WT, six native, 94 Core, seven SDP/profile
and one codec-factory checks. An earlier invalid SDP test fixture and an
interrupted build remain recorded. These checks do not qualify actual browser
fallback, wider Opus profiles, VP8/data, Linux/remote hosting or full Gate 6.
G6-051 remains in progress and default browser media advertisement stays disabled.


## Core video repair ownership

`QueuedMedia.deliver_video_with_repair` can return an opaque `VideoRepair` after
successful original guarded VP8 packet delivery. Retention preserves only the
original packet and its source/recipient/selection/generation metadata. Every
explicit repair reacquires current Core permission and consumes one of four
attempts. Retention holds no idle policy reader. Failed or uncertain originals
return no handle, and callers cannot replace its source, target or payload.
A transport must bind it to the exact original physical sender/wire identity in
a bounded cache. It does not authorize a native interceptor to resend stored
bytes independently.

Initial and repaired video IO now retain the original arrival-plus-200ms cutoff;
pending delivery cannot renew that interval. Shorter current credentials still
bound IO, and cancellation destroys IO before releasing its permission readers.
The [component evidence](../evidence/gate-6/webrtc-video-repair-core.json) records
115 selected Core methods and production compilation. Both pending-age cases
fail with the prior deadline condition and pass with this correction using the
same fixtures and dependency artifacts. Early test-fixture/control-copy errors
remain recorded. Canonical RTC video, actual NACK/RTX wire repair and browser
fallback are still implementation and qualification work; G6-051 remains open.


## Guarded VP8 driver repair

The opt-in `register_owned_video_interceptors` profile disables the native
outgoing video NACK byte cache before the first packet. It retains advertised
feedback and inbound RTX/NACK handling. Authenticated NACKs reach the driver,
which resolves a bounded original-packet entry and invokes a fresh producer
callback. Retention holds no policy reader. The callback must acquire current
permission and disclose the exact original primary packet; the driver checks
current track, direction, negotiated encoding and the full original packet.
Only an actual successful original UDP submission may create an entry.

The current negotiated `apt` and FID encoding control RTX PT/SSRC and the
sender's separate sequence counter. Declined RTX uses guarded primary repair.
Each original has at most four attempts, its original expiry (at most 200 ms)
and a timer-driven cache bound of 512 packets / 819200 packet bytes. Pending IO
is destroyed before its callback releases permission. Cache bytes are equality
facts; they are never an independent source for a socket write.

The [checked-in probe](../evidence/gate-6/webrtc-owned-video-probe.rs) and
[component evidence](../evidence/gate-6/webrtc-owned-video.json) record 13 video
methods, all 23 stack unit methods and eight existing audio assertion groups
against current production libraries. The native-cache control emits a repair
after either fixture permission is revoked; the corrected profile refuses both.
The fixture uses synthetic RTP declared as VP8, not independently decoded
pictures, and instrumented permission readers rather than Core/Store policy.
Canonical video still requires its actual Core retainer producer, ingress,
source clocks, port/controller lifetime and readiness integration. The canonical
host continues to refuse video/SCTP. Whole Connect, actual browsers, fallback,
Linux/remote and full Gate 6 qualification remain open.


## Core video egress and repair

`CoreVideoEgress` consumes the exact VP8 Core port queue. Inside the owned RTC
driver, original delivery calls `QueuedMedia::deliver_video_with_repair`; each
explicit repair calls the resulting opaque `VideoRepair::repair`. Both calls
retain current Core source/recipient permission through actual socket IO. A
failed or uncertain original creates no repair entry. Subscription changes,
gate transitions, route generations and the original age budget still apply.

One timeline belongs to the physical track and primary SSRC, shared by cloned
track handles and retained through egress rebinding. Target sequence gaps,
fragment timestamps and wrap are preserved. Source replacement advances the
target timeline and translates source-clock RTP offsets consistently. Repair
reconstructs the original target mapping rather than allocating another one.
The timeline stores metadata and holds no current authorization reader.

Clock-carrying IO must use the exact clock instance installed by that peer's
reviewed pipeline. Source lifetime is checked before UDP; primary clock mapping
is committed after successful submission. Repair checks lifetime without
replacing current sender timing. Core `None` provenance retains native timing;
`Some` without an authoritative anchor stays pending. Clock metadata grants no
media permission and cannot substitute for Core admission.

The [actual Core/RTC probe](../evidence/gate-6/webrtc-core-video-probe.rs) and
[evidence](../evidence/gate-6/webrtc-core-video.json) record 14 network methods,
24 stack methods, 135 interceptor methods, three timeline/clock methods,
13 prior video methods and 20 prior audio assertion groups. Exact original
mapping, current revocation, old-selection invalidation, pending IO custody,
source/egress replacement and foreign peer-clock refusal pass. Initial fixture,
compile and disk-full/stale-library failures are explicitly retained. Probes now
require a successful current build marker with matching source/artifact hashes.

This uses real Core controllers and encrypted RTC sockets with isolated policy,
capture and port-cleanup fixtures. It does not qualify Store/canonical video
admission, original port/controller cleanup, independently decoded pictures,
actual SR/A/V synchronization, installed browsers or full fallback/hosting.
Canonical video integration and whole Connect rebuilding remain next; G6-051
remains in progress and default browser media advertisement stays disabled.


## Canonical audio/video Core ports

Protected canonical peers now use the reviewed video repair and sender-clock
pipeline. The adapter owns separate audio and video ingress jobs and prepares
one exact Core port per selected medium. Actual matching RTP and live original
workers are required for readiness. Cancellation and worker failure preserve
original peer/port custody until joined cleanup; a failed preparation can recover
without reallocating the original peer.

Video negotiation accepts one exact VP8/90000 primary with optional matching
RTX apt. Original and repaired packets carry the negotiated MID. Ambiguous
mappings, MID collisions, unsupported fmtp and RID/simulcast declarations refuse,
including declarations omitted by the shared SDP parser. Audio writers receive
the peer clock on creation, preserving Core source provenance through guarded IO.

The [canonical AV probe](../evidence/gate-6/webrtc-canonical-av-probe.rs),
[profile probe](../evidence/gate-6/webrtc-canonical-video-profile-probe.rs) and
[evidence](../evidence/gate-6/webrtc-canonical-av.json) record 179 distinct
methods, 11 AV assertion groups and 14 lifetime groups. The latter include the
seven staged audio regression groups. Actual encrypted peers deliver independently
decoded duplex PCMU audio and distinct synthetic VP8 pictures. Receiver-side
primary loss recovers through authenticated RTX with original packet identity.
Explicit video selection and current video permission withdrawal/restoration
leave audio and reverse video active. All four ports and original peers join
before quota refund. Initial compile, preparation, clock, repair-fixture and
SDP-parser failures are recorded with their passing recovery checks.

These are real canonical Core/RTC paths with isolated policy and capture fixtures.
Root signed WSS still rejects AV and awaits integration and a current rebuild.
Opus+VP8 composition, actual SR/A/V synchronization, motion/camera capture,
installed browsers, full fallback, data, Linux/remote and package qualification
remain open. G6-051 stays in progress; default browser media advertisement remains
disabled.


## Planning exact video onto existing negotiated ports

Core now provides a separate existing-port planning SPI. Exact current direct
sources map onto one compatible confirmed receiver for that medium, retaining
different source and target logical IDs. It creates no new port, changes no
direction and chooses no replacement format. Unsubscribe names source IDs and
resolves the actual installed route, so a receiver ID cannot remove another
source. Current authorization and old queued-route invalidation remain in Core.

The [evidence](../evidence/gate-6/webrtc-existing-port-selection.json) records two
new methods and all 37 media-scene methods (the new two are included), plus an
ordinary production Core compile. Existing target transport/local IDs and opening
budget survive selection/removal/restoration. Ambiguous sinks and future video
participant selectors refuse without revision or budget changes. An initial
fixture lookup assumed equal source/target IDs; the corrected test reads the
actual distinct target and retains the original assertions.

This is an isolated Core fixture qualification. The signed AV composition that
uses the new SPI is being rebuilt separately and remains unqualified here.
Future non-audio selectors, wider media/browser/fallback/clock/hosting/package
scopes remain required. G6-051 stays in progress.


## Worker readiness under concurrent observation

Activated RTC IO readiness now follows original monotonic worker lifetime.
Another observer holding the bounded setup mutex cannot establish withdrawal.
Original join handles remain in setup; activation requires installed handles and
actual port readiness. Worker completion publishes retirement before metadata
access, and the guard is captured before spawn so abort-before-first-poll also
retires readiness. A late ready observation cannot resurrect a cancelled worker.

The [worker probe](../evidence/gate-6/webrtc-worker-health-probe.rs) and
[evidence](../evidence/gate-6/webrtc-worker-health.json) record the failing causal
try-lock control, three passing worker methods, 14 actual resource-lifetime groups
and 11 actual PCMU/VP8 AV groups. The lifetime groups include seven earlier audio
groups. Original no-RTP refusal, cancellation recovery, controlled actual worker
failure, decoded pictures/RTX and original peer/port joins pass. A fixture return
type compile failure and its corrected sealed checks are retained.

Signed build05 also exposed intermittent unknown restoration and audio loss
following video-only mute. This metadata defect is independently established;
those historical outcomes are not conclusively attributed here. The corrected
full signed Opus/VP8 host has the separately bounded local evidence recorded below.
G6-051 and the wider browser/fallback/timing/hosting/package scopes stay open.


## Signed canonical audio/video hosting

`SignalingHost` can now explicitly admit one duplex mono audio stream plus one
VP8 camera. The AV configuration requires an exact VP8/90000 capability. Original
logical IDs, kinds, duplex directions, active SDP sections and distinct MIDs must
match; the actual answer preserves their section identity and carries the exact
negotiated codec/PT per original logical stream. Extra data, missing video,
duplicate MIDs and AV offered to an audio-only host refuse and retire the original
resources. Default startup still requires deliberate host installation.

Exact current video sources reuse one compatible negotiated receiver port through
Core's existing-port planner. Source and target keep their own stable logical IDs;
unsubscribe resolves the actual installed route from the source ID. No new
receiver port or format is synthesized. Audio participant pins remain supported;
future non-audio participant selectors explicitly refuse in this bounded profile.
Two new Core cases and all 37 media-scene methods pass (the new cases are included).

The [signed AV fixture](../../crates/connect-server/tests/support/canonical_websocket_control/webrtc/av.rs)
and [evidence](../evidence/gate-6/webrtc-canonical-signed-av.json) use the current
production server/service/client/media graph with real isolated Store policy and
signed WSS. Both EdDSA and ES256 carry actual encoded Opus and distinct synthetic
VP8 pictures across four Core ports. Receiver-side libopus and FFmpeg's native VP8
decoder identify the opposite source. The service reserves ports from the exact selected program; its selectors and gates
use confirmed negotiated audio/video bindings. Video unsubscribe/restoration and
publication mute/unmute preserve
both audio directions, reverse video and original peer allocation. No media is
received before explicit subscription; all original resources join before capacity
refund. Existing signed audio/control and native WebTransport regressions remain
separate recorded checks. The decoded-picture lane is explicitly ignored by
default and was run with bounded local synthetic sources and a named decoder.
All 31 distinct Connect methods pass; both signed AV methods also pass in two
additional paired cohorts. Repeats do not increase the distinct method count.
Earlier unknown restoration/audio-loss failures remain recorded. The current
worker-readiness fix has its own causal control; these finite local repetitions
do not qualify the full failure/browser/remote matrix.

This fixed duplex profile does not qualify real capture, motion, actual SR/A/V
synchronization, other directions or nonempty VP8 fmtp. Public browser migration,
installed Chrome/Firefox, permissions/background/resume/reoffer/DTMF/data, private
consultation/handoff/preparation, complete
forced fallback, Linux/remote and packages remain required. G6-051 remains in
progress and no Gate 6 acceptance is promoted.


## Browser control and pending capture lifetime

`BrowserClient.controlTransport` records the physical transport selected at
construction. Mutating the caller's options cannot change that observation.
Canonical WebRTC rejects a non-WebSocket or closed client before taking the
supplied peer. ICE failure also retires that peer and its observers while keeping
the shared signed client and original operation identity.

The capture helper accepts an optional cancellation signal. Cancellation before
capture does not prompt; cancellation or timeout during permission acquisition
stops every late track. Successful capture transfers ownership and removes that
callback. This prepares the coordinated public voice/video wrapper migration;
at that checkpoint the public wrappers had not yet been migrated. The following
section records their migration.

[Evidence](../evidence/gate-6/browser-webrtc-capture-lifetime.json) records all 289
SDK methods passing with source/generated-module guards, including ten new
transport/ICE/capture methods. Edited sources pass formatting. The SDK-wide format
check remains failed on three byte-identical HEAD files, recorded explicitly.
These synthetic boundary checks do not qualify installed-browser media or close
G6-051.


## Public browser session API

`BrowserVoiceSession.open(client, options, request)` and
`BrowserVideoSession.open(client, options, request)` borrow an authenticated
canonical WSS `BrowserClient`. Options require `conversationId`, `sessionId`,
`connectionId`, `operationId`, `expectedRevision`, `participantId` and
`audioStreamId`; video also requires a distinct `videoStreamId`. Voice opts into
video only with `video: true`; the video facade selects it directly. The fixed
program advertises mono Opus/48000 and optional VP8/90000. The complete answer
must preserve all original logical streams and accept duplex media with no extra
SCTP channel. Public capture never creates an unoffered control data channel.

Before creating an offer, the native receivers must retain an 80 ms
`jitterBufferTarget` for both audio and video. Missing support, a refused setter
or an ignored value fails with `unsupported-media-profile` and retires owned
capture and the peer without submitting an offer. This is a preferred native
playout target, not a measured latency guarantee; browsers can adapt the actual
buffer. The [WebRTC specification](https://www.w3.org/TR/webrtc/#dom-rtcrtpreceiver-jitterbuffertarget)
defines the target and synchronized receiver behavior. Decoder observations
still determine content and AV-sync acceptance.

```ts
const media = await BrowserVideoSession.open(signedClient, {
  conversationId, sessionId, connectionId, operationId, expectedRevision,
  participantId, audioStreamId, videoStreamId, inputStream,
}, {timeoutMs: 15000, signal});
// Receive authorization is a separate original signed stream.subscribe command.
await media.attach(remoteVideo);
await media.end(endOperationId, currentConnectionRevision);
await media.close();
```

Scope, profile, device selection and cancellation signal are snapshotted before
permission acquisition. Wrong/closed control and invalid supplied tracks refuse
before capture ownership. The session owns validated supplied tracks or acquired
capture, the actual RTC peer and the optional video worker. Capture constraints
finish before sender creation; the video transform attaches in the same task as
`addTrack`. Control loss, terminal scope events, capture loss, ICE/peer failure,
encoder failure, timeout and cancellation retire those original resources. Late
permission results are stopped. Remote routing uses only the negotiated event
track; unrelated tracks in its stream do not gain admission.

`close()` is local and never sends a durable mutation or closes the borrowed
client. `ended` describes local retirement, not a journal receipt. `end()` takes
an explicit original operation/revision, submits at most once, checks journal
status and retires local media even when the durable result remains uncertain.
Repeated identical calls share the original promise; changed operation/revision
refuses. `savedEnd` and `savedOffer` are copied snapshots. Failed initialization
exposes `BrowserVoiceOpenError.savedOffer` with original SDP, scope and submission
attempt. Keep SDP in private application state and inspect the original operation
under current authorization; never invent another offer after uncertainty.
The shared BrowserClient's existing request timeout/cancel policy may retire
uncertain control for all borrowers.

The reference page and live rehearsal read a private JSON configuration file
(maximum 64 KiB) instead of the former bearer-only route. Its fields are:

- `url`, `credential`, `identityId`, `device`: the enrolled WSS BrowserClient fields.
- `signing`: `algorithm`, `keyId`, private `jwk`; `server`: `algorithm`, `keyId`,
  public `jwk`, `notBefore`, `expiresAt`. Keys must match existing enrollment;
  timestamp values are the actual trust interval in Unix seconds.
- `connection`: the explicit scope/stream/revision options above.
- `subscribe`: original `operationId`, `expectedRevision`, `subscriptions`.
  Current fixed-host selection supports audio participant pins and exact current
  video sources. Both peers must answer before selecting a current video source.
- `end`: original Connection-end `operationId` and current `expectedRevision`.

The page applies receive selection only through its explicit button; accepted
selection is observed through journal status. Its owned client closes separately
from media. Failed/uncertain operations keep their IDs in the private file and
snapshots. The browser qualification pipe now takes `participants` with those
same configurations and one explicit `terminal` Session-end operation/revision.
It applies selections after all peers answer, then uses the original signed
Session end and journal receipt for paired termination. Observer quality limits
are unchanged. The former Gate 5 bearer-only fixture inputs explicitly refuse;
their provisioning runners require migration to the signed canonical host.
The current SDK component checks do not qualify that prepared browser runner.

Installed Chrome/Firefox signed-host media, forced WT/UDP failure, real capture,
background/resume/reoffer/DTMF/data, wider selectors/directions/fmtp,
consultation/handoff/preparation, Linux/remote and packages remain required.
G6-051 remains in progress and acceptance scope is unchanged.

[Current wrapper evidence](../evidence/gate-6/browser-canonical-sessions.json)
records all 305 SDK methods, 34 unchanged verdict methods and 29 package inventory
methods passing with source/generated-module guards. Both signature algorithms
exercise the actual public SDK offer and journaled-end envelope path with
controlled capture/RTC boundaries. The earlier compile/helper-parse failures and
unsupported legacy provisioning lanes remain recorded explicitly.


## Explicit canvas capture and actual browser offers

For generated canvas video, pass `videoCanvas: canvas` and an audio-only
`inputStream` to `BrowserVideoSession.open`. Without a supplied audio stream,
the SDK acquires only the microphone. The canvas must fit 640×360; it cannot be
combined with a camera device selector or another supplied video track.
The SDK owns the derived canvas track and its dimension observer. Intrinsic
resize retires that track and the original audio owner. Local cleanup and all
existing control/capture failures release the same resources. Camera capture
continues to use native constraints.

Firefox canvas tracks reject the native camera constraints used by the original
wrapper. The explicit source lets the SDK call the standard
[`captureStream(30)` API](https://w3c.github.io/mediacapture-fromelement/#html-canvas-element-media-capture-extensions)
on the original canvas itself. Missing Firefox `getSettings().frameRate` is not
replaced by an unverified caller value. The SDK checks exposed output settings,
observes intrinsic dimensions and adds no image scaling or timestamp offset.
The qualification source retains its canvas/tone/marker content and observer
limits, with an explicit mono audio destination matching the frozen Opus profile.

[Evidence](../evidence/gate-6/browser-canvas-offers.json) records 312 SDK methods
(including seven canvas cases), 34 verdict methods and 29 asset-inventory methods
passing with source/generated-module guards. Actual Chrome155 and Firefox158 each
produce a complete local offer through the public API and retire capture after an
intentional fixture refusal; both also retire on actual canvas resize. Each run
observes original audio and derived video ended before reporting and joins its
selected browser process. `scripts/video/canonical-offer-profile.py` reproduces
this isolated local lane; raw SDP and profiles stay under `.local/`.

The client boundary is controlled: it records and refuses the offer before any
remote submission. These are capture/SDP observations, not signed-host media,
decoding, DTLS/SRTP, timing or complete fallback evidence. Firefox's actual Opus
`stereo=1` and VP8 `max-fs=12288;max-fr=60` reveal the next fixed-host compatibility
work. Their directional meaning must follow
[RFC7587](https://www.rfc-editor.org/rfc/rfc7587.html#section-7.1) and
[RFC7741](https://www.rfc-editor.org/rfc/rfc7741.html#section-6.2.2), retaining actual
mono/packet/source bounds. G6-051 and the full105-task objective remain open.


## Installed Chrome fixture

The ignored `canonical_webrtc_browser::canonical_chrome_signed_av_normal_trust_clean_eddsa`
integration test uses an explicit installed Chrome and Node runtime, private
Playwright module, and absolute private output directory through
`CONNECT_GATE6_CHROME`, `CONNECT_GATE6_NODE`, `CONNECT_PLAYWRIGHT_MODULE`, and
`CONNECT_GATE6_CANONICAL_BROWSER_ARTIFACTS`. It imports its fresh CA into a new
private browser profile, configures the production host and exact asset origin,
then enrolls two signed participants through the common isolated fixture.

It waits for both original publisher operations before selecting either receive
route, then attaches playback. The existing source, independent observers,
60-second clean thresholds and original Session end remain intact. Reports and
private state belong under `.local/`. This fixture currently exposes a decoded
video throughput failure; see the installed-browser evidence. It is not a
passing browser/fallback qualification.


### Actual installed-browser UDP fallback checkpoint

The explicit `canonical_webrtc_browser` integration lane now owns two real UDP
blackholes. Each browser makes a normal WebTransport connection attempt with its
participant identity and server trust, then opens canonical WSS after the bounded
physical failure. The original accepted message, Session invite and Session accept
retain their logical operation IDs. WSS responses and current operation status
confirm the original effects; database counts check that message/journal effects
were not repeated. This fixture does not replace the WebTransport or media APIs.

Installed Chrome155 EdDSA passed the original60-second identified duplex Opus/VP8
profile after this transition, including paired terminal delivery and owned cleanup.
The Firefox158.0.1 BiDi lane passed signed WSS control recovery but failed native ICE
before measurement. It remains a failed media run. See
[`browser-actual-udp-fallback.json`](../evidence/gate-6/browser-actual-udp-fallback.json)
for frozen inputs, digests, counts and limits. Optional Session identifier fields
are omitted according to the current wire schema; sending literal null is invalid.
The full browser/algorithm/profile matrix and the earlier audio failures remain
open. G6-050/G6-051 and acceptance are unchanged.


### Installed-browser transition control

The explicit ignored `canonical_*_actual_udp_failure_transition_control_*`
methods run Chrome and Firefox with both signing algorithms, normal isolated CA
trust and actual owned UDP blackholes. The production BrowserClient then opens
signed WSS, recovers the original accepted message/invite/accept intents and
submits consult, handoff and replacement commands. The short control lane
checks admission, current refusal, cancellation, unchanged-ID replay and scoped
status parity against public native QUIC and canonical HTTP.

Trusted unready adapter rows cannot establish live movement media: consult is
cancelled while unprepared; handoff/replacement retain their exact preflight
refusals. A bounded read-only private journal oracle verifies unchanged expiry,
one original operation and zero external effects. Those private fields are not
invented in the browser status API. Constructing a WT datagram MediaPeer on the
actual WSS control explicitly refuses `unsupported-transport`.

All four control cells pass. The original 60-second AV observer remains unchanged
and is checked separately. See
[`browser-fallback-transition-control.json`](../evidence/gate-6/browser-fallback-transition-control.json).


## Typed browser Screen checkpoint

The explicitly configured AV host also accepts one logical Screen alongside
Opus audio. Original logical Screen kind and ID remain in the answer and durable
observations; only the SDP/RTP resource uses the physical video section. Audio
is required, and camera plus screen cannot share the host's single video slot.
The pinned adapter maps Screen to that source slot for readiness, ingress and
failure cleanup while retaining the exact original logical binding and current
authorization. It does not create a Screen floor from camera capability.

The high-level browser owner selects display capture explicitly, separately from
microphone capture. The bounded local fixture restricts selection to a titled
owned Chrome tab and witnesses its pixels. Server host configuration and source
capture do not establish remote decoded playback. Existing RTC subscriptions
and gates retain their narrower audio/camera profile pending their Screen
integration; the typed initial Screen offer/capture/render/end checkpoint does
not qualify those commands or the full G6-061 lifecycle/API matrix.

[Typed browser Screen evidence](../evidence/gate-6/browser-sdk-screen-owners.json)
records the current guarded checks and prior-host refusal.


### Current selected-source picture feedback

Authenticated PLI/FIR for the original local video SSRC wakes one owned video-port worker. It coalesces requests and shares one 250 ms schedule across the original physical connection's port rebindings. The worker waits without holding a Core or Store reader and has a 100 ms forwarding deadline.

The source comes from the latest successfully guarded VP8 delivery. The original 200 ms age, four-attempt budget and fresh Core source, recipient and selection checks still apply. The worker resolves that exact original browser route, logical stream, transport, generation and source SSRC before queuing a standard RTCP picture request. Withdrawal, retirement, changed binding or stale delivery refuses forwarding. Native sources retain their periodic-keyframe profile.

RTCP queue admission is a control hint. It creates no durable operation, delivery receipt or media grant; every subsequent source RTP packet still follows ordinary current authorization. The worker joins with its original video port. The focused signed AV fixture checks both directions, wrong-source silence, selection withdrawal/restoration and original peer/server drains. Qualification evidence is recorded in [canonical picture feedback](../evidence/gate-6/canonical-picture-feedback.json).

The picture-request worker may wait for a fresh successful delivery when Core metadata admission refuses before the forwarding callback begins. This stays inside the same 100 ms request deadline and retains the original packet age/attempt limits. Once the callback begins, refusal or uncertain IO ends that request; it is never retried. The signed AV component still requires both active directions, withdrawal refusal, restoration and original cleanup.
