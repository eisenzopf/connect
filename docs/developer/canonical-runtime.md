# Signed canonical native runtime

Current runner requirement (owner amendment, November2): execute Linux fixtures
locally on native Ubuntu24.04 ARM64. Use ARM images/assets, AArch64 Rust and
ELF183; no GitHub Actions test dispatch or hosted VM. See the
[local procedure](../../scripts/fixtures/local-linux/README.md). Dated x86 and
emulation results below remain historical evidence and cannot qualify ARM.


`connect serve --config .local/signed/server.toml` runs the production
canonical QUIC listener. [Fresh initialization](canonical-bootstrap.md) now writes
its protected signing configuration and enrolled client keys. It composes `StoreValidator::canonical`,
`StoreKeyResolver`, `StorePeerAuthority`, the shared `CanonicalHandler` and its
per-physical-peer subscription factory. The optional HTTP listener uses that same
Service and Store. This is an explicit connect/2 runtime with no stock Core
fallthrough or protocol downgrade. The [default request and application commands](application-sdk.md) now use the
signed SDK and explicit HTTP APIs. The earlier high-level facade and other
workflows still await migration.

The protected server TOML names `bind`, `database`, `certificate`, `private_key`,
`signing_key_id`, `signing_algorithm`, `signing_private_key`,
`signing_key_not_before`, `signing_key_expires_at` and optional `http_bind` plus
`limits`. TLS and envelope signing use separate explicit key files. Signing keys
are PKCS#8 Ed25519 (`EdDSA`) or P-256 (`ES256`). Paths resolve against the config
file. Invalid/expired signing material is refused before installation recovery or
binding. The signing-key deadline closes the endpoint and owned peers and marks
the intake failed; changing keys requires an explicitly configured restart.

### Session model at startup

Fresh canonical installations place `connect.yaml` alongside `server.toml`.
The `orchestration_model` path resolves relative to that TOML file. Before
opening the installation, recovering operations or binding the listener, the
server checks the file against the exact bytes that generated the typed
orchestration tables. An unreadable or changed file stops startup. Distribute
the chart and executable from the same build. Rule changes require rebuilding
the typed tables, reviewing the resulting transitions and restarting.

An embedded host can use `RuntimeModel::from_yaml` and
`Service::install_canonical_runtime_with_model` to supply the same checked
model. With no path configured, the server selects the embedded chart used by
the library. The Linux installer configures no path, because its configuration
outlives a release and the chart does not. `Service::canonical_runtime_model` exposes the installed release
and SHA-256. This selection establishes model identity. Command coverage is
tracked separately in the [migration plan](session-runtime-migration-plan.html).

### Native Session handoff ownership

Set `native_session_observe_owner = true` in the protected server TOML to enroll
new eligible consultations. The default is `false`. The first profile covers a
direct, signed Session-scoped handoff with the outgoing speaker becoming an
Observer. All three physical connections must use native QUIC and have negotiated
only mono PCMU audio at 8 kHz. The private consultation must have decoded audio.

The Rust Session owner selects and fences the media route. SQLite binds the
original operation to its owner incarnation at admission and records its effect
and outcome. A retry uses that original. The public signed SDK command and the
existing [HTTP operation recovery interface](../../contracts/openapi-operations.json)
retain their existing representations. A participant cannot enable this deployment
option through an SDK request. Other profiles follow their existing control paths.

A second handoff can reuse the speaker and retained peer installed by the first.
To start a new private consultation, the Session owner identifies the completed
handoff. The Store checks its confirmed effect and the identities, generations
and runtime bindings of both continuing Connections. Core stages the new
consultation against that handoff’s committed audio handle. Its first route
continues carrying audio during preparation. The private cut holds the retained
peer while the new candidate consults with the current speaker. The next public
cut requires decoded duplex evidence for the new consultation. The original
operation for each cut remains recoverable. An outgoing Observer can disconnect
its physical endpoint while its authorization and original remain in scope.
These checks occur at control transitions. Admitted packets use installed routes.

A signed cancellation before the second handoff reserves an effect leaves the
completed consultation in place. Late candidate audio stays within its private
audience. If an already decoded candidate disconnects before reservation, the
original fails without a handoff effect. If the Store already reserved the
handoff but its physical attempt never started, the original fails and the
existing intent is marked cancelled at attempt zero. A handoff waiting for
confirmation of its candidate's retirement holds no media or signaling writer.

An exclusive restart reopens the durable ledger with a new runtime identity.
For an accepted Rust-owned handoff whose private consultation belonged to the
lost runtime, startup fails the unreserved original with `runtime-interrupted`
and zero effects. It finds eligible originals through a partial index and checks
the previous consultation's runtime. If media switched before the process
recorded the physical outcome, recovery reports `Unknown` on the original and
its single started effect. If the Store recorded the switch before the
process died, the same effect stays `Confirmed` with its original attempt
and causal observation. The SDK reports the overall handoff as `Unknown`
because the Session role projection still lacked a completion record. An
exact signed replay returns that original. The new server leaves the
historical cut and the last committed roles intact. Media on the lost
server's QUIC connections requires new transport establishment after restart.

For the SQLite execution path, a three-connection QUIC audio Session/Observe
handoff carries scope names from its planning read into reservation. In the
reservation transaction, the Store rechecks the current scene, plan and writer
coverage before claiming the original. If the required scopes have grown, it
releases the transaction and reacquires them within the original wait budget.
At Begin, the Store
acquires those scopes and validates the current scene and original operation in
the same transaction before recording the one submission. It then reads the
three endpoints in one committed snapshot to stage the selected audio routes.
Revocation, expiry, generation, negotiated format and recipient rights still
govern each route. The signed three-party profile selects six routes.

Both modes use the indexed Session route lookup wherever the Store reads installed
routes. Public operation recovery selects journal events by their operation references
before checking the current reader’s visibility. It returns the visible total and
the ordered first page in one query. Private owner-binding metadata stays internal.
Effect reservation and recovery also use an index on
`operation_effects(operation_record_id, id)`. This supports both the check for a
prior attempt and the ordered list returned during recovery. The Store installs
the indexes for new databases and when opening an existing schema-135
database, including the ephemeral profile.

Membership changes, Session-control events and Conversation role transfers
append ordered recipient rows in batches of up to 128 inside the original
mutation transaction. Each recipient retains an individual event ID. History
sharing resolves the eligible sources and targets before it reserves journal
capacity, including any ready recording shared with a Session. A failure in
any batch rolls back the mutation and its journal entries together.

The trusted Rust process owner can now call
`RunningCanonicalServer::reload_tls_certificates().await` to load certificate
material from the original configured paths. TLS config clones used by canonical
QUIC/WT, WSS and record HTTPS share one certificate resolver. A successful
replacement preserves all served DNS/IP identities and advances a local
revision; an unchanged chain keeps the revision. Invalid, expired, mismatched,
oversized or narrower identity material leaves the last valid resolver active.
File validation runs off executor, with a short publication lock and no file IO
inside handshakes. Envelope signing and client trust retain their own configured
lifetimes and enrollment.

The [certificate rotation component](../evidence/gate-6/tls-certificate-rotation.json)
passes actual loopback TCP/TLS handshakes with normal CA/name verification:
new handshakes see the replacement, an existing session continues, and invalid
replacement retains the last valid identity. Four component/error functions pass.
Production QUIC reload also passes both envelope-signing algorithms, with six
full certificate-inspection handshakes and eight independent FFmpeg-decoded
before/after audio directions. Original runtime/generation/readiness bindings
stay fixed, fresh signed clients still authenticate, and both original media
offers remain the only rows at effect attempt one. Wrong names, unrelated roots
and missing intermediate chains still fail actual public native opening. All
owned shutdowns join. Actual WT/WSS/public HTTPS reload, operator CLI control,
public HTTPS routing and trusted proxy policy remain G6-053 work.

`session_reconnect_grace_seconds` sets the policy for future invitations (default
30, range 0–300 seconds). Each invitation freezes its policy. For a started
Session, confirmed loss of its last live Connection arms one durable deadline;
packet silence does not start the timer. Verified reconnection keeps the same SID
and clears the deadline. At expiry, a current permitted native offer/answer in
flight preserves the Session until it settles or loses authority. A previous
process, expired key, revoked credential, removed membership or narrower recipient
ceiling cannot extend it. Expiry freezes `session.ended` with reason code 408 and
`reconnect-grace-expired`; subsequent Connections require a new invitation.
A private consultation that lost somebody and whose call can't be given back ends
the Session at once with the reason `consultation-end-failed`.
A handoff that stops half way ends the Session with `handoff-interrupted`.
Explicit `session.end` takes effect immediately. Started, participant and terminal
hints use one ordered durable source queue; each physical recipient is independently
authorized at delivery. Journal catch-up preserves the original fact and creates
fresh typed envelope IDs.

Pending TLS handshakes and established physical peers retain the same configured
connection slot. Incomplete handshakes expire after five seconds, incoming queues
are bounded and admission overload is refused before a new handshake. The
runtime owns its installation, intake, peer supervisor, idle-conversation worker
and HTTP facade. Shutdown fences installation authority, closes intake and peers,
and joins owned workers. Drop also retires authority and closes the endpoint.

Explicit client/server shutdown also awaits actual QUIC protocol drain. Quinn's
closing interval includes RTT variance and can outlast the worker-drain allowance.
The local profile uses a conservative allowance derived from the pinned estimator:
27 times observed smoothed RTT plus 250 milliseconds, bounded to 5–30 seconds.
The server uses the maximum observed peer RTT. This changes no worker deadline,
does not suppress drain failures and does not revoke an earlier operation receipt.

`connect_client::canonical::CanonicalClient` is the public signed Rust transport.
`CanonicalClientConfig::load` reads a protected client TOML with `endpoint`,
`server_name`, `trust_certificate`, `credential`, `identity_id`, `device_id`,
`device_kind`, `device_platform`, `signing_key_id`, `signing_algorithm`,
`signing_private_key`, `server_key_id`, `server_algorithm`, `server_public_key`,
`server_key_not_before`, `server_key_expires_at` and `timeout_ms`. The server pin is
a raw Ed25519 public key or uncompressed SEC1 P-256 public key, separately from
TLS certificate trust. Each client key and exact device descriptor must already
be enrolled through the provisioning API and bound to its current credential.
There is no implicit enrollment or trust-on-first-use.

`open` verifies signed challenge/session envelopes against that pin and checks
the selected profile, identified assurance, Identity and expiry. `send` accepts a
typed canonical `Payload` and `CommandScope`; it generates a fresh envelope ID
and timestamp and signs the complete validated envelope. The caller persists
logical operation IDs and intent before sending. A successful send proves local
submission only. `receive` verifies each original bounded envelope before exposing
it, including live facts and terminal assurance changes. Correlate `in_reply_to`,
resource scopes and the command family's response contract. A receipt, live fact
or partial response is not another request's ACK or a completed operation.

`keepalive` signs this peer's opaque session token and returns a fresh correlation
ID. Drive and correlate its ACK before the 30-second native idle boundary when
there is no other traffic. It cannot extend the current binding's credential or server-key expiry and does
not install refreshed authority.

`refresh_credential` and `refresh_credential_with_cancel` perform an explicit
signed `auth.refresh` on this same physical peer. The caller supplies the
successor bearer and separately provisions its current credential/device/signing
key binding; the SDK never issues, chooses or enrolls it. The server checks both
incarnations through Store authority, preserves owner and existing assurance provenance,
and rotates the opaque session token. The client accepts only the correlated,
verified `auth.session` for its original Identity and `connect/2`, checks the
unchanged assurance, a future expiry and a new bounded token, and bounds
usable expiry by the existing server-signing pin. Returned
`CanonicalAuthentication` contains Identity, assurance, expiry and profile only.
It never returns the session token or successor credential.

The exchange uses one absolute deadline bounded by the previous incarnation and
pin. Unrelated/live/streaming replies cannot extend it or install authority.
Malformed replies, cancellation during IO or an unknown outcome retire the peer;
reconnect explicitly using a known current credential instead of retrying an
uncertain refresh on a partial stream. A verified correlated refusal leaves the
previous local binding intact; actual Connect tests also verify its old keepalive
and ordinary commands remain usable after unbound/different-owner refusals.
Current scope after successful refresh is the successor's scope, even when it is
narrower; predecessor expiry does not retire the valid successor. Refresh is
separate from an assurance upgrade or correlated step-up, and ordinary command
methods continue to reject generic `auth.*` payloads.

The [refresh component evidence](../evidence/gate-6/auxiliary-auth-refresh.json)
records the complete current51-case client library and two actual listener/public
SDK cases (the positive case covers both EdDSA and ES256). This is one G6-046
component, not completion of vCon, auxiliary events or the whole task.

The [explicit SDK step-up exchange](step-up.md) returns a suspended command's
signed challenge without treating it as an ACK. The caller can supply a
successor bearer to `complete_step_up`; it collects the verified authentication
transition and the original command's replies without resending that command.
It retains the original deadline and operation/revision, keeps unrelated facts
available, and retires uncertain or contradictory transitions. A pending
challenge cannot be replaced by another batch or refresh. This currently uses
the caller-driven reader before owned native audio takes custody. Actual
Store-backed user consent and shared server policy are installed by the
[user-assurance component](user-assurance.md). Task-scoped delegation and
owned-audio transitions remain open G6-046 work.

The [durable record backend](connect-record-store.md) supplies Core with Connect
SQLite persistence and retained cross-process read custody. It is a storage
component. The [owned Session outcome worker](session-record-outcomes.md)
now finalizes original terminal metadata after media ends or the host restarts;
current source-authorized public record retrieval remains to be installed.

The [typed calls and bounded batch collector](canonical-calls.md) provide
Conversation, message, history, snapshot, subscription, read-report, Participant
and operation-status methods. The collector retains unrelated live facts in a
separate bounded inbox for `receive`.

Ordinary signed commands use a caller-driven reader and bounded inbox. Owned
native audio transfers that reader to its continuous signaling owner. Deadline expiry, cancellation or a partial-frame error
closes the physical peer, so a later read cannot resume halfway through an old
frame. Reconnect and recover/replay the same operation ID after uncertainty.
Client TLS and server signing trust are mandatory and independent.

The scoped runtime tests exercise the actual CLI/runtime composition and public
client, not a test-only profile driver. Their report records the exact coverage
that passed. Full high-level SDK migration, remaining assurance/step-up composition,
canonical media and remaining command/extension installation, underlying HTTP
write custody, Linux/browser/remote/provider profiles and Gate 6 acceptance remain
open. `serve` now selects this canonical runtime. The earlier `ConnectClient` and
other consumers of its config still await migration; their parity is not qualified.


Canonical consult, handoff and device replacement now enter the shared durable
transition admission path; see [canonical transitions](canonical-transitions.md).
The installed [general native media runtime](general-sessions.md) has production
signed-peer behavior evidence. The bounded audio-only [native consultation
coordinator](native-consultation.md) now applies actual private audiences; whole
consultation completion/provider/return work remains open. Admission-only dispatch
fixtures do not substitute for those physical media cases.

The [native network profile reference](native-network.md) describes explicit
Local/Remote address policy, configured TLS roots/chains, the complete opening
deadline and same-peer QUIC UDP rebinding. Qualification scope remains in its
source-bound evidence report.


Hosted HTTPS uses the optional `https` array. Omission preserves the simple
loopback profile. Each binding selects one surface; at most one of each surface
is allowed. HTTPS uses the same owned physical writer as protected local HTTP,
including issuance and record output custody. Live sockets and pending TLS
handshakes are bounded by configured connection capacity; incomplete handshakes
expire after five seconds.

| Surface | Routes | Admission |
|---|---|---|
| `application` | Canonical commands/discovery, named application APIs, records/files | Current bearer/source access; exact configured browser origins |
| `administration` | Provisioning, credential issuance, user consent and Task access | Existing per-operation issuer/permission rules; no browser Origin |
| `callbacks` | `/webhooks/telnyx` | Configured Telnyx verification public key and explicit route ceiling; current callback source authority |
| `health` | `/healthz` | Only bounded aggregate `{profile, ready}`; no private component/media details |

For an installed host, edit the protected server configuration created by init;
keep its signing and state settings. This fragment shows explicit exposure:

```toml
network_profile = "remote"
bind = "0.0.0.0:4433"

[[https]]
surface = "application"
bind = "0.0.0.0:8443"
public_origin = "https://connect.example.invalid:8443"
allowed_origins = ["https://app.example.invalid"]

[[https]]
surface = "administration"
bind = "127.0.0.1:8444"
public_origin = "https://admin.example.invalid:8444"

[[https]]
surface = "health"
bind = "127.0.0.1:8445"
public_origin = "https://status.example.invalid:8445"
```

Replace these example contacts with the deployment's exact contacts. Provision
its certificate chain/key at the protected configured paths before startup;
every HTTPS public name must be covered. A public origin alone opens no
additional interface. The callback surface additionally requires
`telnyx_callbacks.public_key` and a nonempty `telnyx_callbacks.routes` ceiling;
its verification key is provider public material. Account API credentials remain
server-side. Other installed provider adapters keep their explicit ingress.

An optional `trusted_proxies` list names exact immediate socket-peer IPs. A proxy
must overwrite the complete one-hop `X-Forwarded-Proto: https`,
`X-Forwarded-Host: <configured authority>` and numeric `X-Forwarded-For` tuple.
Keep Host equal to the configured public authority. The server strips this
metadata; current bearer, actor, assurance and resource authority still come
from the existing Store checks. Incomplete/ambiguous chains, RFC Forwarded,
port/prefix rewrites and asserted identity/provider-context headers are refused.
The default empty list refuses forwarding headers. HTTP3 WT remains on the
canonical QUIC UDP bind with its configured mount/Origins; WSS keeps its own
TLS listener/mount. The REST surfaces use HTTP/1.1 with guarded response custody.

After `serve` reports ready, SIGHUP explicitly reloads its original TLS paths.
Successful reload prints a local revision/change observation; failure logs a
bounded reason and retains last-good material. SIGTERM/SIGINT join shutdown.
Full handshakes use the current certificate resolver; established/resumed TLS
sessions retain their original negotiated identity and requests reauthorize.

The [HTTPS surface checkpoint](../evidence/gate-6/https-hosting-surfaces.json)
passes four new actual-listener/CLI functions plus ten current HTTP, issuance
and installation regressions. A fresh CLI also produces three schema-checked
HTTPS health/policy responses with ordinary CA/name validation. The initial
moved-config build and resumed-session certificate-inspection failure remain
failed evidence. The following composition and host checks have separate
observations; no provider or whole Gate 6 acceptance qualification is inferred.

The current hosted composition additionally passes all seven hosting functions.
HTTPS, WSS and HTTP3 WT observe the shared replacement leaf in nine accepted
full handshakes across initial/rotated/last-good phases; foreign Origins refuse
both upgraded transports. Discovery keeps its configured contacts. A separate
Remote HTTPS policy fixture checks the exact published authority and wrong
TLS names on isolated loopback. Two raw sockets fill capacity, excess admission
refuses promptly, and five-second handshake expiry releases slots for reuse.
Every owned shutdown joins and no panic occurs. These WT/WSS probes check
routing and certificate lifetime, without authenticated control/media.

The isolated Linux HTTPS host runner takes an already built, source-bound
ARM64 `connect` executable and an existing image by its immutable image ID:

```sh
python3 scripts/rehearse-gate6-https-host.py \
  --binary /absolute/path/to/connect-linux-arm64 \
  --binary-sha256 <sha256-from-the-build-summary> \
  --image sha256:<existing-Ubuntu-image-id> \
  --output .local/gate-6/https-listeners/fresh-linux-host
```

It pulls no image and calls no provider or model. It initializes a new synthetic
installation, provisions a private fixture CA, and starts a bounded non-root
server with a read-only root filesystem and one writable state mount. Four
separate TLS listeners publish only on host loopback, through an internal Docker
network. The exact allocated contacts are installed before the server starts.
The host client uses ordinary CA and hostname verification, checks authentication
and origin/proxy refusals, repeats an administrative operation with its original
ID, rotates TLS through SIGHUP, checks last-good behavior, and revokes a client
through the administrative API. SQL inspection is read-only. The runner stops
the server, records its exit and join marker, removes its own container/network,
and retains synthetic private state and raw logs under the requested output.

An amd64 guest running under local arm64 emulation can prove Linux hosting
behavior; it cannot qualify native x86 performance, named remote browser/media
profiles, the supported installation lifecycle, or whole Gate 6 acceptance.
Those remain separate tasks in the approved dependency graph.

The [G6-053 completion audit](../evidence/gate-6/https-hosting-completion.json)
also records an actual Linux/Lima client reaching the current Mac arm64 server
through `host.lima.internal`. Its 25 checks pass with normal CA/name validation,
exact advertised contacts and four separate loopback TLS listeners. The remote
client observes authentication, origin/proxy and cross-surface refusals, repeats
one original administrative ID, rejects plaintext with a real synthetic operator
credential, then revokes its client through the production API. Read-only SQL
inspection finds one original identity and zero plaintext effects. The client
exits and server shutdown joins without forced cleanup or credential logs.

Replay that topology with a recorded native Mac server binary and the existing
pinned Linux image:

```sh
python3 scripts/rehearse-gate6-https-remote-client.py \
  --binary /absolute/path/to/recorded-mac-connect \
  --binary-sha256 <sha256-from-the-build-summary> \
  --image sha256:<existing-Ubuntu-image-id> \
  --output .local/gate-6/https-listeners/fresh-remote-client
```

This completes the listener/routing implementation audit. The Ubuntu server
build and installation lifecycle retain their own evidence; no Linux-server,
native x86 performance or named remote/browser/media qualification is inherited
from a Linux client running against a Mac host.

Canonical WebRTC now accepts explicit media addressing under the Remote profile,
alongside its configured signed WSS control. For example, add the following to
an already configured Remote/WSS installation, replacing the documentation IP
and relay with owned fixture or designated deployment addresses:

```toml
[webrtc]
profile = "opus-vp8"
max_peers = 2

[webrtc.addressing]
bind_ip = "0.0.0.0"
port_start = 50000
port_end = 50007
public_ip = "203.0.113.44"
ice_policy = "all"

[[webrtc.addressing.ice_services]]
urls = ["turn:relay.fixture.invalid:3478?transport=tcp"]
username_ref = "CONNECT_TURN_USER"
credential_ref = "CONNECT_TURN_PASSWORD"
```

The UDP range must cover `max_peers` and contain at most 4096 ports. The optional
single public IP uses port-preserving one-to-one NAT and the same address family
as the bind. The backend supports host candidates for this static mapping.
`ice_policy = "relay"` requires an explicit TURN service. There are at most eight
services and sixteen distinct URLs; credentials are forbidden in URLs. STUN
entries omit credential references. Local profiles allow only loopback media and
ICE addresses; omission of addressing keeps the existing simple local setup.
Neither profile inherits an implicit public STUN server.
The current server driver supports TURN control over UDP/TCP and refuses secure
STUN/TURN schemes; see [remote media configuration](remote-media-configuration.md).

The named TURN username/password references use the existing protected server
secret-reference or explicit environment workflow. Values resolve at startup,
are bounded, and remain in private runtime state. Missing values fail startup
before a partially configured host can be installed. Restart is currently needed
to load changed TURN values; this component does not provide live credential
refresh or distribute server secrets to browser clients.

The [addressing checkpoint](../evidence/gate-6/remote-media-addressing.json)
records nine library checks and two configured local Opus/VP8 duplex regressions.
Actual remote/SIP/relay traffic, expired credentials, ICE restart, loss, blocked
ports and allocation cleanup remain G6-054 work. Configuration and HTTPS
readiness do not establish successful audio or video delivery.

The separate native Ubuntu workflow runs only isolated configuration, ICE/DTLS
cleanup and HTTPS fixtures. It records toolchain/package/source hashes and
uploads source-only summaries; raw output and synthetic state stay private.
Its cache restores source times only when both bytes and permissions match a
completed build, so changed code cannot inherit an older source timestamp.
It does not qualify named remote/provider runs, media quality or installation.

Within an existing authorized canonical telephone configuration, optional
`media_bind_ip`, `advertised` and `media_public_ip` separate the RTP interface,
public SIP contact and public RTP IP. Nonloopback use requires the Remote
profile. A wildcard SIP bind requires a concrete same-family media interface
and explicit signaling contact. The media port range is limited to 4096 ports.
Each call advertises its own allocated RTP port with the configured public IP;
arbitrary RTP port translation is not provided by this mapping. Startup probes
the local media interface before trunk registration, while actual endpoint
reachability and media delivery still require separate observations.

Browser voice/video options accept `iceTransportPolicy: "relay"` alongside
explicit caller-owned scoped `iceServers`. The policy and service values are
snapshotted before capture. Missing TURN or invalid policy refuses before
capture; absent native policy inspection also refuses early. A peer that ignores
relay-only policy is closed with its owned tracks before an offer is submitted.
ICE credentials remain outside the canonical offer/control intents. This uses
the client's scoped relay credentials; it does not expose server secret refs.
The wrapper tests use synthetic RTC boundaries; actual relay traffic remains
part of G6-054 verification.

The current packet-metadata memos retain at most one entry per each of the four
read-only SQL observers: twelve metadata entries across an origin's lifetime,
unary and paired memos. Exact SQL-connection, data/schema/change, policy-clock
and source-identity stamps still gate every reuse. These entries retain neither
SQL custody nor executable authority; packet IO reacquires its complete current
file interval. Projection copies run after SQL and cache-mutex release. The
controlled regression and its Linux qualification limits are recorded in
[the metadata-observer evidence](../evidence/gate-6/linux-media-metadata-observers.json).

The canonical server connects its installed Core counter source to the existing bounded `OperationalReadiness` media snapshot provider. The provider retains numeric counters, not the Core owner or a permission grant. Empty queue/forwarding observations are unmeasured stages, not proof of zero loss or latency. Browser fixtures retain this domain snapshot independently from decoded-content and network-path evidence; it does not change the HTTP health surface.
