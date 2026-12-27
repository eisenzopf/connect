# Connect architecture

Connect is a local communications server with a durable application model over
UCTP/QUIC. The same typed application operations are available through the Rust client,
Python/TypeScript native-helper SDKs, and an explicit loopback HTTP/JSON facade.
A loopback WebSocket parity listener exercises the same control profile; it is
not a native QUIC SDK or telephone media endpoint.

## Ownership

| Layer | Responsibility |
|---|---|
| connect-protocol | Profile, operations, outcomes, errors and limits; no transport/storage |
| connect-orchestration | Lifecycle rules generated from `orchestration/connect.yaml` |
| connect-session-runtime | In-memory owner of each live Session; no storage, clock, network or media dependency |
| connect-store | SQLite transactions, identity/credentials, immutable receipts, journal, Session records, context, availability, artifacts, provider jobs and recovery |
| connect-service | Authenticated operation dispatch and application authorization |
| connect-connector-api | Storage-independent message/voice requests and provider observations |
| connect-connectors | Telnyx/Vapi provider adapters and callback validation |
| connect-client | Rust native UCTP/QUIC authentication and request exchange |
| connect-mcp | Official MCP SDK transport, current identity or optional grant tool projection, service-only dispatch |
| connect-server | Listeners, CLI lifecycle, explicit durable-job→adapter mapping and bounded workers |
| sdk/python, sdk/typescript | Public operations, validated types/results, helper/HTTP transports and stable errors |

The adapters do not import the store. They attempt provider actions and classify
rejection versus uncertainty; the server owns durable intent, retry decisions,
correlation and journal publication. Third-party adapters currently register in
server composition at build time; a dynamic plugin loader is not implemented.

## One operation

The transport authenticates a credential and hands a request to the service.
The store checks current authority and either commits effect+receipt+journal
atomically or rejects without acceptance. Replays use the actor's logical request
ID and return the original result only under current authority. Inbox notification
is a wake hint. SQLite is authoritative for durable results; the Session owner is
authoritative for live state. Provider workers consume durable intents
and store observations. Unknown creation outcomes are not automatically repeated.

Worker shutdown cancels intake, drains every owned worker under a shared deadline,
reports returned errors/panics, and aborts stalled tasks. Cancelling the drain also
aborts its tasks. This is not a claim of automatic worker supervision/restart.

## Voice boundary

The Gate 2 verified route is handset ↔ Telnyx ↔ Vapi. Connect provisions, initiates,
observes, correlates and terminates those provider calls; it does not carry their audio.
The assistant can answer while Connect is offline, and inbound discovery catches
up later. The Gate 3 native QUIC→Connect→Vapi WebSocket bridge is implemented
and proven against a loopback duplex provider. A separate rvoip SIP path admits
configured inbound calls and originates SDK-requested calls inside a durable
Session. The recorded Telnyx telephone topology is live-qualified; general carrier/NAT reachability is not inferred.

## Gate 3 session and native media boundary

Connect remains authoritative for persistent Conversations and durable Session
intent. An authenticated UCTP resolver rechecks current credential authority and
projects exact installation-namespaced conversation/session IDs into rvoip.
rvoip owns live Connections, Streams, subscription routing and media pumps. The
projection is disposable; restart records interruption and never pretends to
restore a socket.

The Rust SDK separates correlated replies from unsolicited UCTP events and
maintains one peer-global media router. Two independent clients can publish and
subscribe to PCMU/8 kHz streams through the local server. HTTP and native control
share the same durable session, context, availability and artifact state.

Vapi duplex attachment, bounded context delivery, transcript/outcome import and
restart continuity pass account-free integration tests. Local SIP and WebRTC
adapters exchange duplex media with Vapi; WebRTC also exchanges duplex media
with native QUIC and SIP connections in the same Session. Managed external blobs
are integrity checked and included in consistent backup/restore. Native Vapi, Telnyx telephone, Chrome WebRTC and installed-candidate
qualification pass in the recorded local scope. Read the [qualification report](evidence/gate-3/acceptance.html) for source provenance, failures and limits. See
[decision 006](decisions/006-gate-3-contracts.html) and
[decision 007](decisions/007-gate-3-media-profile.html).

Schema 11 adds Gate 4 task tables; schema 12 adds protected effect authority and
provider-resource correlation without rebuilding earlier tables. These extend
the Gate 3 durable model, SIP-leg intent and SMS eligibility. Existing installations, backups,
provider credentials and remote resources are not modified by source checks.
Presence/contact preferences remain backlog decision B-001. Recorded live SMS
qualification is separate from offline source checks. [Wire contract](../contracts/connect-control-v1.md) ·
Contributor workflow (`CONTRIBUTING.md` in the matching source archive) · [Connector guide](CONNECTORS.md).

## Gate 4 task boundary

The approved [task runtime decision](decisions/009-task-runtime.md) extends the
application contract with `connect-task/1`. A task belongs to one durable
conversation; ending voice or a model turn never closes that conversation.
Current authority is checked before effects and receipt replay. A durable effect
identity survives uncertainty; an expired worker lease cannot justify a resend.

Conversational provider jobs retain the original task effect's context ceiling.
Their claims select bounded task recall under current authority and omit the
route's remote chat continuation. Provider replies reuse the recipient reply
transaction, deriving the task and question from the durable job/effect link;
they cannot select a task from provider text or sender matching.

These are implementation boundaries. The numbered plan records which components
are actually delivered; research and typed fixtures are not runtime qualification.

```mermaid
flowchart LR
  host[Codex / Vapi] --> mcp[connect-mcp: official SDK transport]
  native[Public clients and SDK runner] --> service[connect-service: authorization and bounded waits]
  mcp --> service
  service --> store[connect-store: task / grant / effect / inbox transactions]
  server[connect-server: composition and verified bindings] --> mcp
  server --> providers[Provider adapters]
  providers --> observations[Verified observations]
  observations --> service
```

The MCP adapter imports protocol/service interfaces, never SQLite. Its default
local authentication establishes an opaque verified identity handle, then each
operation uses the same current-authorized service/store path as public clients.
Normal tools select authorized conversations and optional owned tasks. The
[identity-access decision](decisions/010-agent-identity-access.md) records this
boundary. The host adapter keeps an exact model session and protected credential
installation; examples use public clients.

Optional scoped installations keep task-to-session mapping and protected grant
refresh. Ordinary identity access does not mint or renew those grants. No full Thelve registry or connector framework replacement
is required. [Reuse provenance and owner authorization](evidence/gate-4/reuse-map.json)
and [host selection](evidence/gate-4/host-selection.json) distinguish selected
interfaces from future qualification.

The application HTTP listener owns a separate protected developer exchange,
`connect-task-access/1`, for local grant installation and explicit revocation.
Current backing credentials authorize it; model grants cannot mint more authority.
The store commits local binding registration and issuance atomically. The CLI
retains issuance intent before dispatch and writes the bearer only to a protected
file. The default independent local MCP listener accepts normal communication
credentials; the [agent installer](AGENT_ACCESS.md) rejects operator credentials
and keeps master provider keys separate. In optional grant mode the listener
derives each Native/HostSession task from its signed grant row. Fixed-binding
configuration remains available. Provider origins
still need a verified adapter. The exchange is absent from the webhook listener.
See [installation](TASK_ACCESS.md) and the [wire contract](../contracts/connect-task-access-v1.md).
Both access modes require their own source-linked installed-host qualification.

## Connect orchestration contract

The canonical [VoIP 3 / UCTP v2 orchestration design](developer/connect-voip3-uctp-design.html)
and [workplan](developer/connect-orchestration-state-machine-plan.html) replace
distributed lifecycle policy with one contract. See the
[verification ledger and gate impact](developer/connect-orchestration-verification.html).
Native Rvoip protocol state machines remain; Connect owns communication policy,
and admitted media runs independently of control/Store work.

The server runs on this design since December 26, 2026. A Rust owner holds each
live Session in memory. SQLite keeps durable results for replay and recovery. The
[boundary exceptions](developer/runtime-boundary-exceptions.md) record the approved
exceptions to this separation as of December 13, 2026, during the migration. They
are not a current inventory of SQL reads.
The [Gate 6 transport matrix](developer/gate-6-matrix-execution.md) has not yet
exercised this runtime.
