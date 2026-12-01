# Gate 6 transport matrix

Owner update, November 2: the active Linux target is **Ubuntu24.04 ARM64** on
the local Mac Studio VZ guest. x86 is deferred. The32 cells retain MacARM64 and
UbuntuARM64, both network profiles, all4transports and both signing cohorts.
All media, current-authorization, capture, recovery and cleanup checks remain.
Earlier x86 reports keep their historical architecture/source scope. GitHub-hosted
media workflows below are historical descriptions; use the local producer now.
The owned systemd/netns lane requires
`CONNECT_GATE6_OWNED_LINUX_VM=connect-gate6`, a native ARM Ubuntu24.04 guest and
an ordinary user. No named host, provider or model account is enabled by it.

## Mac-local prequalification

Run the eight original Mac Studio loopback cells serially from a clean,
committed candidate. This mode uses the same three-cycle producers, capture
requirements, evidence archive and cell verdicts as the complete matrix.

```sh
python3 scripts/run-gate6-transport-matrix.py --phase run --mac-local-only \
  --output .local/g6-058-mac-local \
  --mac-local-scratch-parent /private/tmp/connect-gate6-runtime
```

The output contains a live `status.html` and preserves all 32 cell descriptors in
`matrix.json`. The 24 unselected cells remain pending. The receiver and server
run on the Mac Studio without starting the ARM guest. Full matrix qualification
requires its separately authorized two-host run.

The alternate scratch must be on a separate fast volume and owned by the
current user with mode 0700. The Mac loopback server executable, SQLite state,
browser profiles and timed browser, authority and resource markers use it.
Packet capture, top-level logs and durable evidence stay in the selected output.
After all original owners join, the verified `runtime-scratch.tar.gz` inside
the cell's private archive retains the original browser evidence at
`.local/browser`, including per-cycle authority and resource markers.

## Non-A/V execution

Use `scripts/run-gate6-transport-matrix.py --phase run --stage non-av
--all-cells --browser-image <verified-local-arm-image-id> --output <fresh-.local-directory>`
on the owned ARM VM. This explicitly selects all 32 cells and continues after
individual failures. It runs native data/control workloads and available real
browser admission/control stages without requiring decoded A/V quality first.
The browser admission stage negotiates media connections, but does not run the
62-second quality programme or claim decoded media quality.

Every original requirement remains visible. Current producers cover four Linux
native local/isolated-remote signing cohorts and four Linux local Chrome cohorts.
Other host/network/browser producers must still be connected and executed;
preflight results do not count as tests. Available producers also have outstanding
replacement, expiry and idle clauses. The non-A/V mode therefore cannot yet
qualify every non-A/V requirement or close a cell. A/V fixes and qualification
continue separately under the owner's latest instruction.


[The matrix contract](../../../contracts/gate6-transport-matrix.json) preserves
32 required cells: two server platforms, Local and isolated Remote-profile
topologies, native QUIC/Chrome WT/Chrome WSS-WebRTC/Firefox WSS-WebRTC, and both
signing cohorts. [The operating profile](../../../docs/decisions/015-gate-6-operating-profile.md)
and media budgets remain binding. Named remote hosts use the separate concrete
G6-093/G6-095 execution lane. G6-054 remains deferred.

Each complete cell needs its own exact candidate, client/server versions, actual
topology, current authorization/refusals, participant changes, Session upgrade,
device replacement, four-Participant/six-Connection/two-Session workload, private
packet capture, independently decoded duplex observations, media budgets and
original lifetime drain. Browser cells also require observed transport choice,
WT-unavailable fallback and neither-path-usable refusal. No old component report
or neighboring cell supplies those results.

Generate an unqualified inventory in a new ignored directory:

```sh
python3 scripts/check-gate-6-transports.py --phase inventory
```

The input templates [Local](local.json) and [Remote-profile](remote-profile.json)
declare configuration and private assets that full cell materializers must
supply. Actual assigned addresses, trust, Device credentials and owned network
cleanup must be recorded before peers open. Full cell materialization and runtime
collection remain required. The templates contain no generated credentials or
assumed accessible remote hosts.

The current non-media control component runs 15 exact existing functions against
the production listeners: independent signed HTTP3/TLS WSS, both signing
algorithms, native original-receipt parity, authenticated discovery, Origin/mount/
trust refusal, shared physical admission, retirement and actual Node browser-SDK
WSS control. Node supplies its own explicit Origin and normal TLS trust in that
fixture. It does not establish browser behavior. No media, SIP, TURN, provider,
model or named remote-host execution is selected.

With the pinned compiler, Node 22 or later and native prerequisites installed:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix sdk/typescript
npm run build --prefix sdk/typescript
python3 scripts/check-gate-6-transports.py --phase control
```

The runner prepares verified dependencies before building. Full optimized test
compilation performs Rust type validation and produces the actual executable;
the report explicitly records that no separate `cargo check` was run. It
identifies/seals that executable, verifies the
selected names exist, executes one exact function at a time, refuses zero/ignored
test passes, and rehashes source/executable/generated SDK inputs. Compiler and
runtime commands own bounded process groups. Raw logs, credentials and fixture
state stay under `.local/gate6-transports/private/`; uploaded reports contain
counts, fixed source coordinates, hashes and outcomes. Existing result directories
refuse replacement. A successful control component leaves every full matrix cell
`not-run` and `matrix_qualified: false`.

The `transport-control` definition selects the owned local Ubuntu24.04 ARM64/
Node22 runner through `gate6-transport-matrix.yml`. Execute the commands above
on the Mac Studio's local ARM VM; do not dispatch a GitHub-hosted test job.
Other platforms, actual Chrome/Firefox, remote
profiles, captures and decoded media still need their explicit cell producers and
source-bound results. G6-058 stays open until every required cell verifies.

## Protected fixture configuration

`scripts/materialize-gate6-transport-fixture.py` prepares a new server/operator
instance from a **stopped canonical backup** created by the production CLI. It
invokes the same production `restore` command; it does not copy or edit SQLite
state. Keep the seed, parameters and output under ignored `.local/`, with private
directory/file permissions. Select the actual server OS, network profile and
client/server signing cohort before creating the seed. The tool refuses an
expired server pin, shared server/operator signing material, a changed provisioned
endpoint, an existing output directory or configured external components.

Create an ES256 seed with production `connect init --signing-algorithm ES256`.
The default is EdDSA. Each cohort has independently generated server/operator
keys; the fixture requires the actual server, operator and enrolled client
algorithms to match the selected cell. The isolated configuration, actor,
conversation and data lanes accept workflow input `transport_signing` (EdDSA or
ES256), passed as `--signing-algorithm` to the rehearsal. ES256 artifacts have an
`-ES256` suffix. Each run records its cohort and proves its own behavior; selecting
a cohort does not qualify a matrix cell. Unsupported algorithms and attempts to
initialize over an existing installation must refuse without changing its files.

The private JSON parameters have exactly these fields (replace angle-bracket
values with the inspected candidate and seed values):

```json
{
  "cell_id": "G6-058/ubuntu24-arm64/local/native-quic/EdDSA",
  "candidate_source_revision": "<40 lowercase hex characters>",
  "candidate_binary_sha256": "<64 lowercase hex characters>",
  "seed_manifest_sha256": "<64 lowercase hex characters>",
  "browser_origin": null,
  "topology": {
    "kind": "local-loopback",
    "server_platform": "ubuntu24-arm64",
    "client_platform": "ubuntu24-arm64",
    "client_emulated": false,
    "native_endpoint": "<exact provisioned IP:port>",
    "server_name": "<exact provisioned TLS name>"
  }
}
```

Remote-profile rows use the frozen `ubuntu-netns` or `macos-linux-guest` topology
and the matrix's expected client platform; these declarations still require
independent runtime observation. Browser rows require the exact HTTPS origin,
both `/connect` listeners with that allowed Origin, HTTPS application enrollment
and existing WebRTC configuration in the seed. A native-only seed refuses a
browser row. Actor/device enrollment, an actual owned topology, the full workload,
packet capture and media observations remain required stages.

Select workflow input `transport_network=remote-profile-fixture` with
`transport_target=ubuntu24-arm64` for the isolated Ubuntu producer. It requires
a disposable native Ubuntu24.04 Actions host with systemd and a regular owner
user. The owner saves fresh physical-resource names before privileged IO,
creates one veth pair and client namespace with only its connected route, and
starts the production server as that regular user in an owned systemd unit.
Native CLI requests and all SDK helpers run in the client namespace after root,
supplementary groups and capabilities are dropped. Account/provider/model
environment settings are removed. The trusted enrollment backend stays on host
loopback; participant configurations retain only their scoped credentials.

The same public scenario observes actual executable images, ordinary process
users, distinct network namespaces, the client interface/route without a default,
and the server-owned UDP socket. The optional data capture uses the owned host
veth and exact server/peer/port filter. Forced process cleanup cannot pass. Both
original systemd servers, all client helpers, the original namespace and both
veth endpoints must retire. Raw state, routes, process information and logs stay
private. This producer does not contact a named external host or qualify WAN,
browser, decoded media or complete transport cells. macOS Remote-profile guest
execution still requires its own producer; it is explicitly refused here.

```sh
python3 scripts/materialize-gate6-transport-fixture.py \
  --seed .local/transport-seed \
  --parameters .local/transport-parameters.json \
  --binary .local/transport-candidate/connect \
  --output .local/transport-instance
```

The output contains private `server.toml`, `operator.toml`, restored `state/`,
`restore.log` and a hash-only `materialized.json`. Only path references change;
credential, pin validity and all other configuration values are retained. No
listener is started. Materialization cannot qualify a matrix cell.

The isolated `transport-fixture` CI lane builds the normal production CLI,
creates a synthetic stopped backup, materializes it and exercises native reads of
the original conversation/operation. It also requires unchanged seed bytes,
private output modes, occupied-output/signing/browser refusal and original server
shutdown. Its result is configuration-stage evidence only; all 32 complete cells
remain unqualified. Raw logs and state stay private; only curated hashes and
outcomes are uploaded.

## Actor and Device enrollment

With the materialized production server running, enroll the matrix's four
synthetic human identities and five independent native devices. The fifth device
belongs to the first identity and is reserved for later replacement tests. Supply
the private application administrator configuration for this exact server; it
must select its loopback HTTP listener and the same operator credential. The
administrator configuration remains outside every participant installation.

```sh
python3 scripts/enroll-gate6-transport-actors.py \
  --instance .local/transport-instance \
  --admin-config .local/original-installation/operator.application.toml \
  --binary .local/transport-candidate/connect \
  --output .local/transport-instance/actors
```

The tool saves `plan.json` before public provisioning, including original identity
and credential operation IDs and an absolute expiry. All state changes use the
production `provision`, `issue` or `issue-resume` command. Each child receives 28
literal control permissions, the other three identities as its recipient ceiling,
and a new device signer matching the cell's signing cohort. It checks the returned
scope, expiry and identities, distinct credentials/keys, and absence of the parent
bearer in participant files. Credential expiry is at most one hour and never
exceeds the administrator or server pin expiry. Neither an administrator scope nor
external communications permissions are included.

An interrupted enrollment retains its files. Reinvoke the same command with
`--resume` to replay original identity operations and recover existing issuance
through `issue-resume`. The plan refuses changed candidate, issuer, scope or
expired validity. An installation interrupted before its immutable CLI intent was
saved requires inspection; the tool does not delete it or choose new IDs.
`actors.json` privately records configuration paths and identities for the cell
executor; `enrollment.json` contains curated hashes, counts and scope only.

The `transport-actors` CI lane additionally executes all five signed clients,
checks original-ID resume without asset changes, refuses a changed issuer before
network access, and verifies current revocation with an independently usable
replacement. Rehearsal revocation happens only after the enrollment checks; the
standalone tool does not revoke an enrolled device. Enrollment does not create
Conversation participants or establish actual concurrent connections, sessions,
device replacement, browser transport, media or topology outcomes. Those remain
required complete-cell execution stages.

## Conversation and Session control

The isolated `transport-conversation` lane runs the same production bootstrap,
restore and scoped enrollment, then executes
`scripts/check-transport-conversation.mjs` through the current public Node SDK.
Five real SDK helpers use the normal production binary; the fixture binds their
actual `/proc` executable hashes and requires their original exits. Raw inputs,
operation references and diagnostic logs remain private. Generated SDK files are
hashed before and after execution.

The scenario observes four active Conversation participants, add/update/remove
and readmission with a stable Participant ID and a new membership epoch, original
mutation replay, conflicting content and stale revision refusals, and message
audiences before/after membership changes. It creates and accepts two simultaneous
data Session intents, adds an offered audio capability to one intent, refuses an
unoffered video upgrade without changing that Session, and ends both intents.
After the original helper closes, an independently enrolled Device recovers the
original creation and authorized history. Logical IDs are fsynced before public
IO; no private Store or direct database access is used.

These are actual control observations. An accepted capability intent does not
prove live audio/video, a media ownership replacement or the six-Connection
workload. Actual owned topology, browser transport selection/fallback, packet
capture and decoded duplex observations still belong to the full cell executor.
The scenario's reports keep every complete matrix cell unqualified.

The Ubuntu/local/native EdDSA control stage is independently verified at
`5552d367` in [the source-bound report](../../../docs/evidence/gate-6/transport-conversation-verified.json):
13 configuration/enrollment/rehearsal checks, nine SDK scenario checks, 40 public
CLI commands, five joined SDK helpers and two joined servers. Nonempty history
reads followed their cursor through the terminal page. Earlier pagination and
active-snapshot fixture assumptions are retained as negative evidence. This
result grants no other platform, topology, signing cohort or complete cell a pass.

## Actual native data workload

`transport-data` runs the current scenario with `--data-workload`. It enrolls
fresh scoped actors with the additional literal `stream.subscribe` and
`connection.end` permissions required for owned routing/drain; an existing plan's
scope is never expanded on resume. The earlier 26-permission enrollment proof
remains bound to its original source. Current fresh plans have 28 permissions.

The trusted fixture backend first reads each safe Endpoint receipt from public CLI
issuance output. Endpoints start unverified. After observing a successful signed
native control read from each independently enrolled Device, the backend saves
the exact verification commands and proof references before public IO. It rejects
participant self-verification, verifies each Endpoint through the administrative
API and replays the original commands without another revision change. The
fixture does not inspect the installer's private intent or write Store state.

The configuration, actor, conversation and data lanes accept workflow input
`transport_target`: `ubuntu24-arm64` or `macos-arm64`. The latter uses the native
`macos-15` arm64 runner and its existing platform build cache. Actual host,
toolchain and architecture checks remain required. The macOS producer identifies
the original server and helper executable images through native process reads
and checks the server-owned UDP loopback socket through `lsof`. Linux retains
its `/proc` executable, socket-inode and network-namespace observations. These
collectors do not execute a browser or infer another platform's result.

The data lane owns a separate `tcpdump` process on native loopback, filtered to
UDP traffic at the exact synthetic server port. The Linux runner grants
`cap_net_raw` to its capture tool; the disposable macOS runner grants its user
access to BPF devices. The server and clients remain regular processes. Capture starts
before the SDK workload and stops after revocation checks. Raw PCAP and logs stay
in the private fixture directory. The collector bounds file/packet sizes,
requires zero kernel drops, accepts identified Ethernet or BSD-loopback IPv4
records, rejects truncated/foreign/fragmented packets, counts
both directions and requires the captured UDP bytes in each direction to cover
the six payloads. It joins the original capture owner on success and failure;
forced cleanup or early capture termination cannot pass. Public evidence contains
only hashes, version, duration and counts. Encrypted packet capture does not
establish decoded audio/video or a complete matrix cell.

Four participants join the main data Session; two join the second Session. The
public SDK offers six distinct native Connections and subscribes each to the
previous participant's stream in its Session. All six must be ready at the common
observation boundary, carry one independently identified 64KiB binary payload to
the intended recipient, and remain current at the second boundary. Original data
replay must recover the receipt without a second delivery. Every original
Connection must retire through the public API, with owned data queues empty.
After the six original end receipts, one current-authorized public Conversation
snapshot observes the six original Connection IDs and their original Sessions
per round. Pagination must retain one revision and watermark, and missing IDs,
duplicates, changed Sessions or invalid continuations refuse the observation.
Every Connection must be `retired` with a later generation under the same shared
eight-second observation deadline. This avoids six independent captures of the
same topology per round; it does not change end operations, cleanup behavior or
retirement criteria. A partial or still-ready snapshot cannot pass.

The fresh synthetic server explicitly configures `limits.message_bytes` to cover
the 64KiB decoded payload before its first start and stopped backup. The normal
initializer's smaller message default remains unchanged. Materialization refuses
a supplied seed whose configured message limit is missing or too small; it does
not edit that seed. The rehearsal records the initialized, configured and required
limits. Successful native publications also appear in durable addressed history:
the workload checks exact sender/recipient message IDs for all four participants
and includes the original owner's native messages in independent-device recovery.

The same run observes the server's actual loopback UDP socket through its owned
socket inode and verifies that all five original SDK helpers share the server's
network namespace. Process and configuration bindings use the same production
executable and protected instance. Raw process/socket state stays private;
published topology observations contain hashes, counts and booleans.

This is a native reliable-data workload and local-topology check. It does not
qualify simultaneous audio/video, decoded duplex, live media upgrades, replacement
media ownership, packet capture, browser or remote-profile behavior. Complete
matrix cells remain unqualified until their full checks execute and verify.

## Independently verify retained component evidence

Use `scripts/verify-transport-component.py` after downloading a curated workflow
artifact ZIP and obtaining its digest from GitHub. Supply the original full Git
revision, selected component, native platform, signing cohort and network. The
verifier reads JSON only; it never extracts or executes an artifact. For example,
to audit the retained data refusal:

```sh
python3 scripts/verify-transport-component.py \
  --artifact .local/gate-6/transport-matrix/data-abff.zip \
  --artifact-sha256 477c69e3111aacd2423f22b52b1ea9a070cb853e75b1b6ab47ded7a7d11c6357 \
  --revision abff53a6a94a7ed92de2f3d9b3b18416ff8f29d2 \
  --component data --target ubuntu24-arm64 --signing EdDSA \
  --network local --expect-result failed
```

The prepared source tree must match that candidate. `--prepared` selects it;
`--archives` may point to the four pinned crate archives when they are retained
separately. `--sdk-dist` selects the exact generated SDK runtime to compare.
Every Git blob and mode, complete prepared-file inventory and pinned archive is
checked independently. The verifier also checks report hashes, shared service
contract, runtime platform/signing/network bindings, component outcomes and
original owner observations. The complete control lane uses `--signing both`;
partial control selections cannot stand in for its complete case list. Reports
that lack runtime host or executable integrity observations cannot pass this
audit; older historical evidence remains scoped to its recorded manual audit.

Exit zero means the explicitly requested positive or negative evidence was
verified. Read `component_passed` for the actual runtime result. The retained
negative above remains a failure with zero submitted/completed/received payloads.
The artifact contains reported binary hashes, not binary bytes; the verifier
checks their report bindings without claiming an independent binary download.
No component audit qualifies a complete transport cell or Gate 6 task. Missing
media, browser, replacement and full workload evidence remains required.

## Native Opus/VP8 workload

The `transport-media` workflow lane and `--media-workload` fixture mode add six
native Opus/VP8/data Connections across four Participants and two Sessions. The
original data checks still run on those Connections. Before media admission,
the backend provisions and verifies five separate full-capability native
Endpoints through public administration. Data-only issuance receipts stay
unverified; participant credentials cannot verify their own Endpoint.

```sh
python3 scripts/check-transport-fixtures.py --media-workload --signing-algorithm EdDSA
```

This requires FFmpeg/libopus/libvpx and the same private packet-capture access
as the data workload. Use the scoped tcpdump prerequisite on the owned local ARM
VM and record its actual capture access. It generates six distinguishable 48 kHz mono/32 kbit/s Opus sources in
20 ms frames and six moving 640×360/30 fps VP8 sources at a 500 kbit/s target,
1 Mbit/s encoder maximum and at most one second between keyframes. Each source
has a distinct tone and colored pixel marker. Files and raw observations stay
in the private `media` directory.

All original owners must expose their negotiated media before a shared clock
starts. Sender deadlines retain original source time; frames delayed by 200 ms
are discarded. Six simultaneous native routes run for 62 seconds, with the
first two seconds reserved for clock establishment. The next 60 seconds must
have independently decoded expected audio, at least 24 decoded moving video
frames per second, correct source pixels and source-clock reports. FFmpeg PTS
must match the retained original RTP timestamps. Failed work cancels and joins
all twelve readers before original Connection ends and SDK owner closure.

When an in-window control workload is supplied, normal packet-read completion
stops only its original packet owners at the unchanged62.2second cutoff. Final
control/capture owners join by the original programme end plus five seconds.
An earlier failure narrows cleanup to five seconds from that failure; later
events cannot renew either deadline. Parent cancellation remains a failure even
when all scheduled control roots have already completed. A deadline failure retains
ownership until original control and physical owners join; it cannot abandon or
replay an uncertain mutation. These joins add no packets to the measured window.

The physical Rust replacement owner checks its original clock before awaiting
another datagram. Due source frames and original-status polls take priority over
already queued input, so receive pressure cannot postpone them until a queue
empties. A signed `operation.get` storage-unavailable response leaves that same
root pending and returns to the existing media/poll loop. It grants no readiness,
retries no mutation and renews no deadline; other refusals still fail.

Retired physical captures are read, parsed and hashed in a separately joined
worker thread. Only bounded metadata and original-root boundary flags return to
the live media coordinator; packet bodies remain in the original private file.
The existing file, packet, programme and owner checks still apply. A worker
failure or inspection timeout fails the original call after the worker joins.
This avoids synchronous capture parsing on the shared six-route event loop; it
does not establish media quality or remove any independent decoder checks.

The reserve Device's initial SDK helper is explicitly closed before the long
media phase. Its unchanged documented configuration is opened after the source
owner closes, and the same original Create reference is restored under current
authorization. This is an explicit Device activation; there is no transparent
SDK reconnect or mutation replay. Native QUIC has a 30-second idle timeout, and
local capability snapshots perform no network IO. Every helper epoch is counted
and must join. Completed decoder observations are retained even if a later
control or recovery action fails; the overall result stays failed.

The decoder calibration uses encoded sources directly, without Connect. Its
success proves only the observer: wrong tones and corrupt/truncated containers
must fail. Actual transport execution has its own result and source identities.
The media capture budget is explicitly 200,000 packets/256 MiB for the larger
workload; the existing data capture budget remains 8,192 packets/64 MiB. Both
inspect every packet for the exact owned UDP addresses and server port.

This is a required component of complete cells. Paired decoded AV alignment,
source-age measurements, live upgrade/replacement, impairment, resource profile
and all browser paths still require their own observations. A green component
retains `cell_qualified: false` and cannot promote any of the 32 matrix cells.

## Local Linux native process observations

The native media component now collects one-second numeric observations of its
original server and helper process trees on local ARM Linux. Helpers include the
Node controller, SDK helpers, independent physical peers and their small Python
supervisor. CPU is the maximum observed lifetime counter per known process;
the server counter also includes its earlier setup. RSS can double-count shared
pages. Thread and open-descriptor counts expose no names, commands or targets.
Samples can miss very short-lived children. Descriptor metadata that cannot be
read remains unavailable rather than zero.

The original command retains its 300-second bound. Its supervisor stays unreaped
through worker cleanup, with one fixed five-second post-exit cutoff capped by
the original command deadline. An early successful controller exit with live
workers fails collection and retires the original group. PID start-time checks
prevent reuse from adopting unrelated processes. Collection is bounded to 128
known processes, 4,096 descriptors per process and 310 samples. These are
collector bounds, not advertised application capacity.

Full numeric samples stay in the private `process-profile/process-resources.json`;
the rehearsal records its hash and per-role aggregates. Resource collection
failures retain completed media decoding. The observations do not establish
idle-resource restoration or complete-cell qualification. The macOS and isolated
Remote-profile native collectors remain unrun. See
[the focused candidate evidence](../../../docs/evidence/gate-6/native-resource-profile-candidate.json).

The selected media fixture also saves existing administrator Health media counters
before and after the programme: queue observations, forwarding timings and QUIC
counters. Those reads add no periodic network/SQL observer during the measured
programme. The explicit replacement metadata diagnostic enables numeric SQL
custody records lasting at least 500 microseconds, alongside its existing phase
and authority logs. All raw logs and Health responses remain private. A failed
post-workload diagnostic retains completed independent media decoding and still
fails the overall component.

## Historical G6-058 audio replay

Run the archived Firefox C214 and Chromium audio controls on macOS or ARM Linux from the Connect worktree. Supply the original private Firefox `browser.pcap` and the ARM Chromium `arm-chrome-steady-audio/private/materialized-server.log`. The replay checks the SHA-256 of both originals before decoding their contents. Provide a scratch volume with room for a local Rust build.

```sh
python3 scripts/replay-gate6-mp02-audio.py \
  --firefox-pcap "$FIREFOX_C214_PCAP" \
  --chrome-writer-log "$ARM_CHROME_WRITER_LOG" \
  --independent-decoded "$ARCHIVED_CHROME_DECODED_JSON" \
  --scratch "$PRIVATE_BUILD_VOLUME" \
  --cache "$PREPARED_CONNECT_DEPS"
```

Supply the optional independent libopus decode (`original-chrome-server-opus-decoded.json`) to check all 6,720 samples around the phase reversal. The optional dependency cache can be a previously prepared Connect dependencies directory. Cargo runs offline. Set `CARGO_TARGET_DIR` to reuse a local build directory. The runner prepares a private copy of the pinned sources, adds the test-only probe there and runs both Core controls on one test thread. The normalized inputs, runtime log and replayed PCM remain in the newly created private directory. Use `--inputs-only` to verify and extract the inputs.

The Firefox recording supplies two original RTP timelines. Its encrypted payloads are represented by an authored 440 Hz signal. The Chromium recording supplies 876 original compressed writer packets, including the damaged output at sequence 873, for comparison against an independently configured Opus transcode. These are component replays. Browser handoff verification uses the live transport fixture.
