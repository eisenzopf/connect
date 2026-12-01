# Physical native replacement peer

Current movement profile (owner amendment, November 2): four physical moves
in total, one switch and one return per Session, scheduled at 15 and 40 seconds
on the original 62-second programme clock. There are eight distinct original
64 KiB movement Data messages and six current-owner ends. All media-quality,
current-authorization, original-operation recovery, independent decode/capture
and cleanup checks still apply. The dated twenty-move observations below are
historical stress evidence, not qualification of the amended profile. See the
[operating profile](../decisions/015-gate-6-operating-profile.md) and
[owner amendment](../evidence/gate-6/owner-movement-amendment.json).

The independent Rust SDK consumer now has a `replacement_peer` mode. It uses
only `connect_client::canonical::CanonicalClient` and the public allocation,
media-start, signed-answer and native-datagram interfaces. The SDK controller's
movement handle remains a metadata handle; it does not own the destination's
physical media connection.

The parent saves the complete original command and operation root before target
IO. Its private input includes a CLI-issued native configuration path, one
sendrecv Opus stream, explicit native codec capabilities, 20 ms encoded mono
48 kHz packets, an SSRC and a new private observation path. Native offer
`audio_codecs` entries contain codec parameters; Session capability name arrays
are a different interface. Source input is bounded to 30 seconds and the frozen
1180-byte complete-RTP limit. Negotiation is bounded by eight seconds and 128
verified hints. Unsolicited hints never establish original-operation completion.

Both negotiation legs must retain the original resource/operation scope and
selected codec, hop handle and stream ID. Frames keep their original source
schedule; sources delayed by 200 ms are discarded rather than relabelled.
Received native datagrams remain private and bounded. They include RTCP clock
compounds as well as RTP: classify them with the public native observer before
decoding Opus. Clock compounds are not audio frames or media-readiness evidence.
The consumer joins its original client on success and failure and records the
work phase before shutdown can retire a failed allocation.

One local macOS arm64/EdDSA rehearsal passes with the verified production server,
three SDK helpers and an independent physical target. The original move and
captured destination binding complete, the original Connection is observed
retired, its incoming path becomes quiet and its owner explicitly joins.
Independent Opus decode identifies the original 440 Hz speaker before the move
and destination 660 Hz speaker afterward at the retained peer; both old and new
receivers identify the retained 880 Hz speaker. The measured decoded-packet
arrival gap is 40.033 ms. A fresh SDK process subsequently restores the same
original completed reference without another mutation.

This is one audio-only component observation. It does not establish device
presentation timing, all privacy/quality conditions, twenty transitions,
video/paired AV alignment or a complete transport cell. Earlier diagnostic
failures and the corrected RTCP/audio demultiplexing audit remain recorded in
the [local evidence](../evidence/gate-6/physical-native-opus-replacement-local.json).
Integration of this target and its independent decoder into every required
matrix producer remains open.

`scripts/lib/transport_replacement_target.mjs` now owns the public SDK controller
and Rust target stage. It copies and validates the bounded source, saves the
complete original command and both observed Connection generations before
submission, saves the returned original reference and checks the allocation
root's command, operation, expected revision and record. It starts only the
source-hashed independent executable with private input/output. Completion comes
from the original operation; retirement uses bounded reads of the same source
Connection and a newer generation. The retained Connection keeps its original
generation and the completed destination binding must identify the designated
Device. The caller joins the original source owner through an explicit callback.

The stage restores the same original reference, waits for the original worker,
records forced cleanup as failure, and verifies unchanged executable/config
bytes. It neither decodes packets nor infers completion from negotiation or
traffic. Controlled tests cover copied sources/native capability shape,
bounds/refusal and a mismatched original root that cannot launch a physical
target. Actual repeated transition and full matrix integration evidence remain
separate requirements.

The target stage polls only its original operation until the journal reports
`native_replacement_prepared:true`; acceptance and preparing alone do not allocate a candidate. These reads and the
original completion wait share one eight-second budget. The source/retained
generations and original record remain pinned throughout. The backend's metadata
reservation reacquires the complete current source read interval outside SQLite,
then resolves every current scope/fact again before its once-only durable
reservation. This metadata creates no live binding or authorization change. It
shares packet readers; an actual queued authorization writer still closes fresh
admission. Graph, binding and authorization commits keep their separate writer
footprints. The original bounded SQL wait, IDs, expiry and once-only effects are
retained. The focused before/after candidate is recorded in
[the reservation fence evidence](../evidence/gate-6/reservation-source-read-candidate.json).

Two local captures through the reusable stage independently identify duplex
Opus and original decoded-packet arrival gaps of 16.673 and 39.876 ms. The
twenty-move sequence stops at its original second failure: the first move passes,
the second root stays accepted without preparation/effects, and the target's
early allocation is refused. A separate two-move reproduction records repeated
reservation authority contention. See
[the stage evidence](../evidence/gate-6/physical-native-replacement-stage-local.json).
A newly compiled and independently verified production runtime with the writer
correction completes seven consecutive original moves with independently decoded
duplex audio; its largest decoded-packet arrival gap is 100.783 ms. The eighth
original fails after attach/activation when a read-only readiness observation
returns `Media(Model(Conflict))`. The sequence stops without resubmitting that
original, and all physical peers/server join without force. The journal retains
`native-target-stopped` with no readiness or movement capture.

Readiness capture and observation use nonblocking media-state locks while Core
holds connection fences. The earlier correction deferred a broad model conflict.
The November 5 correction instead returns `MetadataBusy` only for an actual
`WouldBlock` at the planning/readiness mutexes. Poisoned locks and genuine model,
binding, intent and authorization refusals are not converted into retries.

Core checks captured and final current media readiness before consuming an event
sequence or changing a partial digit prefix. The service releases the held
invocation before its next 50 ms readiness poll. Effect-free pre-commit planning
uses fresh reads under one fixed original-root/five-second cutoff; no allocation
or movement effect is replayed. Original operation IDs correlate refusal logs.
[26 actual ARM Core replacement tests and four service projection checks](../evidence/gate-6/replacement-metadata-exclusion.json)
pass. The partial-confirmation fixtures use separate full-confirmed and reachable
`77` partial states with actual decoded duplex readiness; these white-box checks
do not replace public signed DTMF/server execution or the full transport matrix.

`scripts/lib/transport_replacement_audio.py` independently decodes the private
original RTP payloads after native RTCP demultiplexing. It requires exactly 960
decoded samples for each original Opus packet and classifies speaker identity
against the original receive order/timestamps. Its ten-second component requires
at least twenty identified baseline packets and three hundred identified
destination/retained packets. It refuses self audio, an identified old speaker
after the destination, and a decoded packet-arrival gap over one second. This
observation does not measure device presentation, paired AV synchronization or
the full media quality profile. Four controlled cases cover sample/arrival
correspondence, speaker/refusal conditions and that original gap bound.

The source196 readiness correction builds as an independently verified production
runtime. Its new twenty-move sequence stops at original move three: two original
roots and independently decoded audio pass, with a maximum 62.297 ms packet
arrival gap. Caller-monotonic intent-to-first-identified-destination-arrival
observations are 949.656 and 685.529 ms. These are arrival observations, not
device presentation or full-profile transition qualification.

The third original captures attach, activation and actual duplex readiness,
then returns `Media(Model(Conflict))` from Core movement. Its durable commit
effect and operation remain **unknown**. The caller does not resubmit or retry
that original. The new readiness-contention branch was not reached in this run.
A recorded upstream debug-only observer now identifies managed mixer admission,
changed managed state and target-validation refusals before publication. It
changes no commit/retry semantics. Exact production diagnosis remains pending;
a generic conflict must not be treated as permission to repeat an uncertain
movement.

The source946 debug-observer production binary completes all twenty new original
audio moves in a bounded local run. Independent journal inspection confirms one
completed root and one confirmed commit effect per original; independent Opus
decoding confirms all twenty original captures. The largest packet-arrival gap
is 101.957 ms. Caller-monotonic intent-to-identified-destination arrival timings
are recorded separately per move in the stage evidence. Every owner joins
without force and all original source/credential/executable guards remain valid.

No Core refusal is observed in that run. A debug-only observer cannot establish
that an intermittent fault is fixed, and the earlier original unknown commit is
neither retried nor reclassified. These twenty two-peer audio observations do
not qualify the concurrent four-participant/six-Connection/two-Session workload,
device presentation, paired AV, impairment or a complete transport cell.

The same twenty-move log records two actual readiness-conflict deferrals that\ncomplete after the service releases its invocation and reacquires fresh\nauthority/event state for the original root. This exercises the readiness\ncorrection; it does not diagnose or resolve the separate uncertain commit.\n
The current AV target implementation extends the private source input with an
optional `video` object: `stream_id`, `receive_audio_stream_id`,
`receive_video_stream_id`, `ssrc` and `frames`. This profile accepts up to 62
seconds of original 30 fps VP8 at 640×360, with an original keyframe at least
every second, a 256 KiB per-frame bound and 16 MiB total encoded video. The
three video-related IDs and original audio ID must be distinct; Audio and Video
use separate SSRCs. Audio-only sources retain their 30-second bound. Selected
codec/rate/channel values and unique hop handles are matched by original stream
IDs, including when the signed answer changes array order.

Both media timelines keep their original source coordinates. Video uses 90 kHz
RTP timestamps and fragmented VP8 within the unchanged 1180-byte complete-RTP
limit. The target first reads the same original replacement operation. It keeps
Video closed while that root is accepted/preparing/ready/committing, and requires the completed
root to retain the designated physical Device and every original negotiated
resource. It then durably saves separate current-authorized video-unmute and
retained-stream subscription intents before submitting them. The corresponding
signed receipts and actual incoming Video negotiation stay private beside the
original root. A failed or uncertain control stops the target without another
mutation or a new operation ID. Opening audio does not open Video.

This AV implementation is still undergoing standalone Cargo and signed integration
verification. Its seven pure Rust cases pass against the source-matched normal-feature
public client library, including actual public VP8 reassembly and full journal identity
checks. All 4297 prepared/public source inputs, peer sources, linked public library
bytes and the test binary remain unchanged. These checks establish neither an
actual physical AV move nor decoded quality,
paired synchronization, uninterrupted audio during control waits, twenty moves
or any complete transport-matrix cell. The independent retained-packet decoder
and the full required workload remain separate completion obligations.

The target reads the full signature-verified operation payload through public
`request_value("operation.get", ...)`, retaining the correlated ACK and original
journal fields. The narrower typed `OperationUpdated` projection omits
`command_type` and `expected_revision`; serializing that projection cannot prove
these original preconditions. Audio and Video sender reports share the original
source clock and CNAME. Pending status reads never authorize Video.

The separate signed service AV fixture now passes on local macOS arm64/EdDSA
with normal production features. Actual PCMU readiness and generation-two
movement retain both original resources. The retained peer observes muted
replacement Video after audio commit; a distinct authorized unmute and its
original receipt replay then allow exact encoded VP8 reception in both
directions. The fixture retires its Video subscriptions, preserves the later
strict audio and authority probes, drains native slots and joins its server.
Its retained journal has one reservation, one completed original replacement,
one commit at attempt one, one original explicit camera-unmute row, and all
three physical Connections/lifetimes retired. The full source/binary guards pass.
See [the scoped service result](../evidence/gate-6/native-av-replacement-signed-local.json).
This service fixture does not execute the independently owned Rust target or
establish decoded moving-video quality or a complete transport cell.

After byte-verified relocation of the active dependency cache to external storage,
the independent consumer's locked Cargo build and all seven peer tests pass with
unchanged inputs. The following existing four-scene audio regression passes its
first three scenes, then fails before preparation in the fourth. Its retained
original remains accepted at revision zero with no reservation or effects.
The current worker change keeps that same job across transient metadata failure;
current Store proof of an exact, unreserved, effect-free original is required
before another preflight attempt. Reservations or effects prevent whole-preflight
repetition. Current cancellation/revocation/expiry continue to refuse execution.
Three Store guards, three worker cases and the full service typecheck pass.
Fresh normal-feature signed AV and all four existing audio scenes now pass,
including the subsequent generation-three move. Full source/binary guards and
a read-only audit of six completed original roots across five isolated scenes
pass; all phase attempts stay one and all Connections/lifetimes retire. The
failed original remains retained and is never replayed. These healthy scenes
do not reproduce its original contention; the deterministic guard/worker tests
separately cover that recovery decision. All150 Store replacement cases pass. See
[the original failure and scoped checks](../evidence/gate-6/native-replacement-preflight-deferral.json).

`startPhysicalReplacementTarget` now separates admission from physical ownership.
It returns the completed destination Connection, original movement facts and
original operation reference while the target is alive. `join()` observes its
bounded source expiry; `stopAndJoin()` requests cooperative local retirement and
joins the same process. Concurrent joins and repeated stop requests share one
final result. The existing `physicalReplacementTarget` retains its complete-stage
behavior. Neither method submits another service mutation.

Admission separately saves `admission.json` with `passed: false` and no joined
worker. Only final exit, private observation validation, original client shutdown
and unchanged executable/config checks can produce the final `stage.json` pass.
The Rust owner's immutable private readiness marker identifies the original
operation, candidate and negotiated streams after actual source packet writes;
it grants no journal completion or decoded-media claim. A private, original-ID
stop marker is published atomically and read at most every 20 ms between media
work. The original bounded source duration remains the fail-safe lifetime, and
source timestamps and the 200 ms stale-frame bound are unchanged.

Nine Rust peer cases and seven controller cases pass, including real separately
owned synthetic child-process lifecycle tests. Those process doubles establish
controller ownership behavior, not native negotiation or media quality. Native
ownership integration observations, including final journal cleanup checks, are
recorded separately. The full concurrent AV workload and its twenty transitions
remain required before any transport-cell completion.

The new local native ownership component completes one original move and
independently decodes 34 additional destination-speaker packets after admission
returns. All three Connections and native lifetimes retire, and the target,
helpers and server join without force. The first scene lacked the retained
Connection's final retirement observation and failed independent cleanup audit;
it remains retained. The corrected observer runs a fresh scene and waits up to
five seconds before stopping the server. It never replays that earlier original.
This short audio ownership component does not invoke or weaken the existing
ten-second/300-packet transition oracle and does not qualify a full AV cell.
See [the ownership evidence](../evidence/gate-6/native-replacement-live-owner.json).

Continuous movement can now supply `source.programStartUnixUs`, the immutable
Unix microsecond origin of the shared media program. The controller refuses a
future or expired program before submitting the original move. The Rust target
checks it again before opening a physical client and after negotiation, computes
the current 20 ms audio and 30 fps video indices, and retains the original RTP
coordinates and sender-report origin. Its deadline remains the original program
end. It never restarts the source when another destination joins. The first
submitted audio packet emits a sender report even when its index is not a
multiple of the periodic report interval. Final observations retain the program
origin and both initial indices for independent checks.

The private Rust input now carries VP8 frames as canonical base64 strings. The
controller validates the same original byte arrays, dimensions, keyframe cadence
and byte limits, then encodes them without decimal-array expansion. The Rust
consumer decodes those exact bytes before applying the existing source checks.
The independent consumer explicitly pins its already-present base64 dependency;
its locked build verifies the matching lockfile. Neither source codec nor media
limits change.

The six-Connection `nativeAv` worker now owns packet tasks per Connection. Its
optional `during` callback receives the shared program origin, the workload abort
signal and each Connection's `stopAndJoin`. That method cancels and joins only
that Connection's four media tasks, preserving another Session on the same
participant's SDK/helper. Callback failures still abort and join the remaining
packet work; callbacks must own bounded original operations and join their own
physical targets. This is the integration interface for continuous replacements,
not completed twenty-move workload evidence. The caller still needs to collect
replacement media segments, replace subscription bindings, independently decode
the complete timeline, and qualify every required cell.

`scripts/lib/transport_replacement_observation.mjs` now reads an already joined
physical AV capture against its three original negotiated stream IDs and shared
program origin. It excludes pre-completion row indices from audio, clock and
video assembly state, preserves original receive times and separates codec
histories by SSRC. VP8 assembly uses recorded receive intervals for the existing
200 ms expiry. A failed or unjoined target, regressed completion observation,
changed binding or malformed RTCP claim refuses interpretation.

Six controlled offline cases verify those boundaries, including a video frame
whose fragments straddle completion and another whose fragments exceed the
original assembly age. These cases use synthetic encoded fragments and do not
decode media. Connecting this reader to the movement collector and independently
decoding the complete physical timeline remain required.

`physicalMovementSegments` in `scripts/lib/transport_movement_observation.mjs`
binds the twenty target captures after the caller confirms that all original
packet workers have joined. Each of the two ten-step chains must preserve its
original operation, Conversation, Session, predecessor and retained Connection.
The reader checks final target ownership, unchanged executable and capture
digests, and the original ready marker before interpreting codec bytes. Reads
are bounded and reject substituted symlink paths or non-private evidence files.
The result retains each physical capture separately and records both final
Connection IDs. The original six captures and whole-window decoder still need
to be connected by the main producer; this reader creates no quality result.


The target constructor also accepts an explicit `dataStreamId` alongside its AV
source. It offers reliable ordered binary Data with a distinct logical identity.
The Rust peer matches that negotiated resource and hop handle without assigning
Data an RTP payload type or sample clock. The original completed-root resource
set must include Data; the AV profile's subsequent unmute checks both Data and
video gate results against the original handles, generation and revision.
Resource negotiation and gate-result tests pass19 Rust cases; the target,
owner-lifetime and capture-boundary Node cohort passes15. The release peer builds
with unchanged inputs. These are component checks. Server allocation, suspended target projection and
provisional format intersection now preserve provisioned Data; see the later
[server policy evidence](../evidence/gate-6/replacement-data-policy.json). Real
replacement Data IO, recipient subscriptions and the complete main producer
remain open. See
[the Data resource evidence](../evidence/gate-6/replacement-data-resources.json).


The Data resource contract also carries the declared retained Data stream into
the physical target's subscription. Incoming video and Data each retain their
exact format, direction and distinct hop handle; every own resource must remain
unchanged. The capacity check counts all five resulting resources. The movement
planner carries all six original Data identities and updates the recipient's
Data/video selectors together for every planned replacement. Stopped-capture
custody validates both Data bindings in each of the twenty original records and
rejects undeclared, omitted or reused identities. Reliable Data handles are
excluded from RTP/RTCP decoder inputs, and negotiation never proves Data IO.
The current19 Rust and30 Node checks pass, with a built release peer. Actual targets now pass allocation, but the measured run stops at media-answer
before resources or Data IO. The complete physical workload remains open; see
[the subscription evidence](../evidence/gate-6/replacement-data-subscriptions.json).

A completed replacement journal can be observed before its ordinary service media policy is adopted. Stream-control metadata preparation now distinguishes that exact active committed provisional target from a missing or cancelled route and waits within the original accepted operation deadline. The wait returns no provisional authority and never repeats an engine effect. Packet policy lookup remains fail-closed. Current candidate verification is recorded in [the adoption metadata evidence](../evidence/gate-6/replacement-adoption-metadata-wait.json).

The live physical owner accepts a separately planned `source.terminalEndOperationId` only for its original 62-second AV programme. It stops media at that boundary and submits one original `connection.end` on its own public client, within the same programme's five-second teardown cutoff. Complete original intent and verified reply batches remain private. Unknown submission permits only status recovery of that saved key. The parent binds the receipt to the actual admitted connection and unchanged cutoff. The retained-route helper ends only the four retained SDK connections and joins all their packet work and original outcomes, including on failure. Full workload orchestration and runtime qualification remain open; these components do not qualify a transport cell.


The pre-amendment twenty-move media producer wired seven enrolled Devices, two independent movement controllers, forty distinct original64KiB Data messages, and all six current-owner ends. The final two physical owners also require current-authorized retired-generation observations within the original programme's62..67s cutoff. Full runtime qualification is pending. See [the applied Data integration](../evidence/gate-6/replacement-data-integration.json).

Joined capture inspection keeps the full Data receipt in its original private
capture and receipt files. The worker transfers a digest of every flat receipt
field instead of duplicating its64KiB body in the control summary. The existing
64KiB metadata limit remains unchanged. The parent reads the private receipt
through the existing256KiB, no-follow, immutable-file checks, binds it to the
worker's digest, and still verifies exact payload bytes, original scope, command
IDs and cutoff. Independent whole-window inspection retains its original raw
receipt comparison. Before/after verification reads the same stopped production
captures without resubmitting any original mutation; it cannot turn the earlier
failed runtime workload into a pass. See [the scoped inspector fix](../evidence/gate-6/capture-data-control-summary.json).

Each physical peer now records `root_completed_observed_programme_us` at its verified original-root read boundary. This is its application observation time, not an invented backend commit or kernel arrival time. Packet interpretation retains pre-observation rows separately. The pre-amendment twenty-move producer bound the original six recordings and twenty physical captures; separate Opus/VP8 histories never share compressed decoder state across physical receiver, stream or SSRC boundaries. Ownership intervals exclude old-owner rows after the next recorded root observation. The whole-window decoder keeps original timestamps, refuses duplicate frame coverage, and resets marker onset detection per history.

The controlled encoded-source calibration passes all six full60s receiver windows across92 decoder histories, while preserving the frozen quality/marker limits. Its custody input is synthetic and proves no live service, Data, journal, device presentation or transport behavior. Normal production verification and the actual full main rehearsal remain required. See [capture integration and calibration evidence](../evidence/gate-6/moving-capture-integration.json).

Provisional replacement decoder and scene authority reads use the independent
read-only packet SQL observers. Holding an unrelated command/status connection
therefore cannot prevent their current read. The Store still admits one complete
file authority interval and seals the same observer SQL/schema/clock before and
after final source, target and audience construction. A busy observer pool has
no command fallback. External commits during construction refuse and release
every reader; original revocation, expiry, generation and scope checks remain.
The before/after contention and recovery cases are recorded in
[the SQL isolation evidence](../evidence/gate-6/replacement-current-sql-isolation.json).
These Store components do not qualify the full media programme.

Compound replacement projections rederive pure metadata when the policy clock
advances during final construction. They retain the same complete authority
interval, cap expiry at the first derivation, and allow at most three
construction attempts. A queued writer never causes reader reentry. Changes
to SQL, schema or observer identity still refuse, discarding all partial reads.
The frequent private-partner view query reuses only its compiled statement; it
executes current rows on every call within the unchanged32-entry cache. See
[the statement and clock evidence](../evidence/gate-6/packet-sql-statement-reuse.json).

Native retirement keeps the original opaque cleanup lease across immediate SQL and authority attempts. Graceful shutdown now reports incomplete retirement instead of claiming success when metadata cannot settle. A stopped custodian has one three-second metadata retry budget, including when server Drop retires installation ownership without an async drain. An exclusive successor recovers the original absent lifetimes; cleanup does not replay the original mutation. The local signed failure/recovery checks and Store checks are recorded in `../evidence/gate-6/native-retirement-settlement.json`. Full programme and transport-cell qualification remain open.

The same retirement candidate built as the normal production CLI and executed six original replacement roots: five completed and the sixth stopped before commit. Four movement stages passed. The stopped journal has no unretired native lifetimes, both servers joined normally, and the failed root records six one-attempt compensations. The third movement pair still exhausts the original observation budget; full programme, original source-owner joins, decoded-window and transport-cell acceptance remain open. See the normal-production follow-up in the retirement evidence.

Busy packet metadata reads now pause up to 100 microseconds inside their original ten-millisecond retry budget. Each retry constructs a fresh read, and the engine still checks the frozen generations, credentials and earliest queued expiry after the callback. Two packet-policy cases and nine signed native/RTC cases pass; this change still needs a normal production workload to establish a performance benefit. The diagnostic and scoped verification are in `../evidence/gate-6/packet-authority-backoff.json`.

The packet-backoff normal run still fails: three of four original replacements complete, and the fourth refuses during metadata preparation before the prepare effect starts. No native lifetimes remain unretired. This is a recorded refusal, so the original mutation is not replayed. Separately, the App native-timer ownership check now captures its three synthetic frames after native source-timer yields. Expired frames retain their original timestamps and still drop at the unchanged 50 ms limit; later frames are newly captured. Exact-source real-browser before/after comparison, seven renderer tests and six installation-boundary tests pass. Full corrected App rehearsal remains required.


The stage-only diagnostic run V20 used normal CLI `4b0c76c2` and unchanged peer `8e54cbb7`. Its two first-move roots completed; it did not reproduce V19's unstarted preparation refusal. A primary Session snapshot read returned `409 state/resync_required`, aborting the workload before the second moves. Target Data receipt failures followed during cleanup. Both servers exited normally, both target workers joined without force, and the stopped journal had zero unretired native lifetimes. This is a negative diagnostic result, without full decode or capture qualification. See [the evidence](../evidence/gate-6/native-preparation-stage-diagnostics.json).


V22 completed four original moves before another read deadline. Its third video root has a confirmed durable commit while the operation remains preparing; a wait timeout does not authorize replay. Phase logs and one owned server stack sample identify snapshot planning among active paths without proving a causal bottleneck. The transaction-local snapshot executor now reuses its exact source-validated projection, retaining current actor, key and coverage checks. Its component evidence records 1,325 passing Store tests and three subprocess entry points exercised by their passing parents; the new normal CLI is `faa5fbde`. The unchanged full media workload must still verify the performance effect. See [snapshot reuse](../evidence/gate-6/snapshot-single-capture.json) and [the original diagnostic](../evidence/gate-6/native-movement-snapshot-contention.json).

The media rehearsal reports a first control failure before stopping its physical owners. The AV coordinator retains that original cause while all control and packet tasks join, so a later missing publisher during cleanup cannot replace it. V23 first retained an unknown video subscription with engine `Capacity`; its later camera404 followed the owner-stop request. Unknown effects remain uncertain and are never replayed. The coordinator regression and normal lifetime check are recorded in `../evidence/gate-6/media-first-control-failure.json`.

Resource-changing subscriptions now recover a PreparedRoutes metadata Backpressure before the first adapter preparation poll. Each attempt drops its metadata grants and locks before the existing two-millisecond wait, keeps the original candidate ports and credential/cutoff, and rechecks cancellation, expiry and current source authorization. This adds no retry after possible adapter I/O and no general native Capacity retry. Four controlled before failures and the current full 588-case Core result are recorded in ../evidence/gate-6/resource-subscription-metadata-recovery.json; the live failure cause and production quality still require fresh verification.

The explicit native replacement metadata diagnostic also enables bounded Node
helper timing (`CONNECT_SDK_HELPER_TIMING=1`). Its private stderr records at most
2048 control events per helper, then one truncation marker. Fixed action/phase
labels and original queue/active/deadline durations distinguish a locally queued
read from one dispatched to helper stdin. Dispatch is not server acceptance.
Only a hashed configuration-path identifier, helper PID and local sequence bind
records; no configuration contents, credentials, logical IDs or payloads enter
this trace. Default execution leaves it disabled, and the producer clears an
inherited flag unless its named diagnostic is selected. Queue capacity, original
timeouts, cancellation/fencing, uncertainty and mutation behavior are unchanged.
These diagnostics do not qualify media or prove the deadline cause by themselves.
See [the timing candidate](../evidence/gate-6/sdk-helper-timing-candidate.json).

### Original preparation readiness

The `preparing` operation state includes reservation and the once-only Core preparation call. It does not establish that the owned ticket has been installed and durably recorded. The controller reads the same original operation until its `native_replacement_prepared` boolean is true (the unique original prepare effect confirmed at attempt one without compensation), within its unchanged original deadline, before launching the independent target. Allocation immediately refuses an absent or unrecorded capture before any effect: it never retains a peer authority reader while waiting for the preparation worker, whose queued writer may need that reader released. Cancellation and current authority remain mandatory. A status observation grants no allocation authority; an intervening refusal stays a refusal without replaying preparation or allocation. Allocation still validates the exact original intent, target and source under current authority before its once-only durable begin.

The workload controller observes a failed physical target while waiting for the original operation. An early worker failure cancels only that read-only wait, preserves the physical failure as the first cause, and joins the original worker. It never resubmits or cancels the logical mutation. The original reference remains available for recovery. See [the negative timing diagnostic](../evidence/gate-6/native-helper-timing-result.json); the changes require fresh local ARM verification.

### Lifetime metadata availability

The background credential/key watch supplies a negative lifetime hint. Temporary storage or authority unavailability defers that hint; definite refusal still retires the peer, and its independent credential/key expiry timer remains active. Every operation and packet still requires current authority. The exact-source signal recovery/revocation checks are [recorded separately](../evidence/gate-6/peer-lifetime-availability-candidate.json); the change is not yet runtime qualified.

The explicit metadata diagnostic can record closed static command kinds and admission/retained-grant durations above100ms. It shares a2048-record cap per policy with lifetime refusal/defer records and captures no IDs, scopes, payloads, credentials or configuration. Renewed credential grants are outside command attribution. This changes no wire command, queue, deadline, permission or media effect.

### Final mixer publication fence

The final managed replacement fence follows original role/port preparation and ticket quiescence. Ordinary mixer ticks take the same Tokio mutex. A busy mutex is not proof that the compound publication failed: acquire that metadata mutex asynchronously under the earliest original cutoff and every original cancellation token. Keep the already prepared transaction; do not reopen ports or resubmit the logical mutation. After acquisition, retain the existing current-authority, lifecycle, plan/model, source, target and readiness checks before the single publication. Handoff behavior is unchanged.

The original [runtime rejection](../evidence/gate-6/peer-lifetime-availability-result.json) identifies this exact busy lock before publication; [four focused helper checks](../evidence/gate-6/replacement-mixer-publication-wait-candidate.json) cover recovery and refusal. Full Core integration and normal optimized media verification are still required. Historical unknown effects remain unknown and are never replayed.

The current packet loop claims `NativeDatagrams` from its original public
`CanonicalClient`. An inline pump services the same original RTP/clock schedules
while each pinned completion read, publication/subscription control or Data
exchange awaits its signed result. It does not restart those futures, create
another peer, renew the programme, retime packets or infer root completion.
Actual observed root completion still separates quarantined capture rows; video
remains gated until its original controls succeed. All packet futures settle
inline and the exclusive reader drops before final control-only end. The private
observation records packet events completed during control waits. This integration
is implemented but its compilation and next selected rehearsal remain pending.

An already-started local stop-marker read can finish within the original
post-programme join cutoff. Packet pumping stops at the original source end,
and the loop starts no further control work after that read crosses the end.
Completion/publication/Data futures keep their original programme cutoffs.


### Application decoder start after original completion

The physical peer starts its incoming video decoder at its verified original-root
completion observation. `NativeVideoDatagrams::reset_video_receive_decoder(handle)`
returns the exact monotonic cutoff used by the capture. It resets only local
assembly/recovery state for a currently selected receiving video stream. Signed
history, feedback sequence and rate bounds, original RTP clocks, and server media
authorization remain unchanged. Earlier raw packets retain their original arrival
for custody but cannot initialize the new decoder's recovery state. The next fresh
interframe requests a current keyframe; a fresh keyframe completes bootstrap.

This aligns live recovery with the existing verifier's pre-completion quarantine.
The verifier, independent decoder, observation window and quality limits are
unchanged. The v116 capture exposed the mismatch: receiver4 keyframes arrived55.310ms
and4.390ms before its first-move and return completion observations, respectively;
the next keyframes arrived943.495ms and993.702ms after those observations. This
implementation still requires its new regression and failed-workload validation.


### Bounded authority contention observation

The local failed-workload diagnostic can set `native_authority_summary=True` in
`scripts/check-transport-fixtures.py`. This enables a separate Store trace target
that records at most 256 authority intervals exceeding one 20 ms audio quantum
and at most 256 failed replacement-projection acquisitions per server process.
The latter identify the admission stage, scope kind, mode, and completed/total
scope counts; they contain no scope IDs, credentials, or packet content. Output
runs after the corresponding Store file guards are released. The summary lane
captures no backtraces and does not enable SQL or packet tracing. Existing bounded
peer-command lifetime observations identify slow command kinds.

This is diagnostic evidence, not a quality waiver. It changes no authority scope,
file-lock order, retry budget, packet age, physical movement count, or quality
threshold. A failed acquisition stage identifies where admission stopped; it does
not by itself identify a competing owner. Correlate with the released-interval
records and original workload evidence before assigning a cause. The decoder
boundary regression is recorded in `docs/evidence/gate-6/decoder-start-boundary.json`;
full workload validation with that fix and these diagnostics remains pending.

### Exact future-process readiness before the programme

The Mac readiness path now admits the four actual future replacement processes
before `nativeAv` starts its original 62-second clock. This is separate from the
sealed executable's disposable startup probe. Each process stays in the existing
programme supervisor's process group and publishes a private application-entry
receipt with its exact PID, nonce and future input path. The parent observes all
four parent/group memberships and binds the cohort to its executable, bootstrap
and receipt hashes. No client configuration, SDK connection or codec opens in
this standby phase.

Standby accepts one private activation or cancellation line, with a maximum
120-second wait. An unbuffered Unix poll/read owns the pipe, so EOF, cancellation
and expiry leave no uncancellable stdin worker behind. A missing entry receipt
fails preflight; only the original launched child is signalled and joined. No
replacement launch or startup retry supplies a passing receipt.

The original move still creates and saves its own command and operation ID,
starts the same eight-second cutoff, submits once, and reads the same durable
prepared root. Only then does it save the complete target input and activate the
assigned process. The original SDK, codec preparation, physical allocation,
move, current authorization and programme deadlines remain in the normal peer
path. The stage binds activation to the original operation and input digest and
requires entry before the programme origin. A hard link keeps the same original
log at the usual per-move `target.log` path. Active ownership follows the existing
retirement/join path; unused standby children cancel and join in the enclosing
programme cleanup. The cohort receipt includes every future PID, including slots
that never reached an original submission.

Process-only and controller evidence qualify this startup boundary only. They
cannot establish QUIC setup, media continuity, independent decoding, original
handoff quality, a Mac media cell, or the full matrix. Those remain the separately
scheduled integration checks.

The verified Mac process receipt is
[`physical-peer-process-readiness.json`](../evidence/gate-6/physical-peer-process-readiness.json).
All 59 fixture/controller cases and all 55 original fixture/archive/matrix-wiring
checks pass. Four actual release cohorts cover cancellation, one-shot normal
replacement-consumer activation, parent EOF and deliberate dormant expiry; all
16 original processes joined without force. The expiry cohort correctly records
failed readiness with completed physical joins. Timed internal-scratch markers
were copied to a verified 60-file external archive before scratch retirement.
An earlier external-scratch rerun retains its three unchanged-deadline failures;
its original roots were not replayed and its verdict is not replaced by the
passing internal-scratch run. Actual signed media integration remains unrun.
