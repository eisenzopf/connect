# Owned public assistant hosting

Protected Rust composition can install `PublicVapiCoordinator` on the canonical
Service with explicit `PublicVapiTarget` profiles. Each target names its own
signed native peer, verified Vapi voice Endpoint, provider/model/application
profile, constructed routing runtime and reachability policy. Installation adds
no wire permission, provider installation command or model execution tool.
Canonical TOML can install the same coordinator before public intake, using the explicit configuration below.

The shared Service registers hosts with
`install_session_initializer(name, host)`. Distinct local names permit public AI
and telephone coordinators to coexist. The registry is bounded by sixteen hosts
and the configured Connection limit. Notifications carry only committed Session
metadata; each host still checks its own exact configured target and current
source authority. A blocked or failed notification does not skip another host.
Cancellation closes registration under the registry lock, refuses later
notifications, and reaches every host before parallel draining begins. A queued
snapshot rechecks closure before entering the owned work set. One cleanup
failure does not prevent joining another host. Host registrations and their owned
job handles remain available for a later drain after uncertainty.

A completed `session.accept` from any current credential of the configured AI
queues hosting metadata. An application that accepts for the assistant uses a
credential of its own; it needs none of the host's. The server's job reads with
the credential of the host's own native peer, never with the one that accepted. The same hook serves signed QUIC and HTTP commands.
Invitation alone never auto-accepts. The host selects the exact current active
AI Participant and membership epoch; it does not choose the first invitee,
borrow the Session owner's credentials or treat a provider reference as identity.
A Session receipt confirms the participant decision, not provider/audio readiness.

The host opens a fresh signed native peer, prepares its own mono PCMU Connection,
and selects audio only from its authorized current public audience. Other
Participants retain their independent subscriptions. The host rechecks its
configured provider Endpoint through ordinary Participant routing, including
current verified ownership, route/configuration, capabilities, secret references,
availability and reachability. Nothing outside this server can observe an Endpoint
that this server hosts, so for the one Endpoint bound to a configured host the
binding stands for the missing observation: a hosted assistant needs no
reachability setting. The binding names that Endpoint only. It replaces no route,
no known offline or busy state and no other prerequisite, and it makes no other
Endpoint eligible (the rule is stated in [routing](routing.md)). `AllowUnknown` remains an explicit host policy for an Endpoint
without such a binding; it never reports the provider reachable. Missing profiles
and strict unknown reachability refuse before provider I/O.

A refused selection names its cause with a closed word, in the log and in the
job's status: `assistant-not-assigned` when no route gives the Conversation this
assistant, `reachability-refused` when Connect's own reachability policy refuses the
Endpoint before the provider is asked (it is no failure of the provider),
and `endpoint-unavailable` for every other prerequisite. No word names a right
that somebody lacks.

Initial routing policy stays with the captured provider context. The Store
rechecks it when preparing the durable context and before the first possible
creation under the actual native source's current authority interval. An incoming
availability hint does not erase an already owned remote call. Existing provider
memory and every export still require the original current credential, recipient
ceiling, membership epochs, actual native activation and exact Endpoint binding.
Public hosting cannot use a private consultation's purpose or export its memory.

One bounded registry owns jobs by Conversation, Session, AI Identity and
membership epoch. Native offer, subscription and provider context operation IDs
are deterministic for that job. Exact acceptance replay cannot create another
provider instance. The existing durable provider attempt and exact context ACK
still govern creation, readiness, uncertainty and cleanup. A successor must not
adopt an old physical incarnation or retry uncertain creation under a new ID.

One acceptance keeps the assistant in the Session until it leaves, through
changes of the group around it. When somebody leaves, the same provider call goes
on as soon as the smaller group passes a fresh check. When somebody joins, the
provider may not keep what it remembers. The host ends that call and waits for
the provider to confirm it. Only then does it select a new context for the people
now present and create the next call, through the same native Connection. Several
changes before that selection lead to one new call. Its operation IDs carry the
number of the call, so each call has its own receipt. An old call never resumes,
also not when the person who joined has left again. Without a confirmed end no
new call starts, and the job stops as unconfirmed.

After a server crash, Connect does not end the old provider call and does not
know whether it ended. A new invitation starts a new one.

If the new call cannot start, the assistant stays present and silent and the job
reports `Paused` with the problem code. The host does not retry by itself; the
next change of the group starts a new attempt. A first call that cannot start
still stops the job.

The assistant may accept before anybody can be heard, as in a call placed to
it. A member has no sound before a connection of theirs is published, so the
host listens only to members who have one. With nobody to hear it stays
`Preparing`, writes `Hosted assistant waits for the first sound` once and
creates no provider call. The publication of the first connection is the event
it goes on at; nothing is asked again on a timer, and the wait ends when the
assistant leaves or its Session ends. When a member of the call's group gets
their first connection during a call, that call ends as for somebody who
joined and the next one hears them too, so two people who connect one after
the other cost two provider calls. Somebody the call already hears who drops
and comes back on a new connection stays in the same call. People who are still connecting hold
the Conversation for moments; a call that finds it held is tried again after
that step has finished, at most eight times and five seconds each; the
job's stop ends that wait at once.

An assistant that joins after a person moved to a phone cannot hear that phone:
its sound goes to the person of the move only. The host says so with the word
that refuses the same sound to a person who joins later,
`incompatible-capabilities`: the job reports `HearsPartly` instead of
`ContextReady`, and the server writes `Hosted assistant cannot hear somebody in
the call` with the number of such people. An assistant that was the other end of
the move keeps hearing the phone and reports nothing. The status is set once for
each provider call, so it can stay `HearsPartly` after that phone has left. An
assistant is never alone with such a phone: when the person who stayed at the
move leaves, the phone is hung up. The host does not yet tell this about a phone
that the server dialled for an invitation.

When a hosted assistant's work stops, the server writes one line with target
`connect_server::assistant_vapi`: `Hosted assistant stopped` with a closed
`reason` word (at info level `finished` for an assistant that left and
`session-ended` for a Session that ended for everybody), and before it
`Hosted assistant step failed` with the `step` (`native-peer`, `selection`,
`preparation`, `provider-context`, `provider-call` or `cleanup`). A line never
carries the provider's text, an address, a provider reference or a key. An AI
that accepts in a Conversation without a route for it stops at `selection`
with reason `endpoint-unavailable`.

A job reports `Preparing`, `ContextReady`, `HearsPartly`, `Paused` or `Stopped`
with a bounded problem code. Known initialization refusal is separate from unconfirmed physical cleanup.
The server cancels and drains public jobs before closing peers or retiring Store
authority. Drain has one ten-second budget and retains original task handles on
timeout for another join; it does not detach them. Unconfirmed cleanup remains an
error. Native audio is closed and joined when context preparation refuses too.

The job's operation result and its cleanup proof are separate. Authority loss
still reports a stopped job with its original problem. Drain succeeds only when
a known lack of provider submission (or an authenticated, recorded terminal
provider outcome) and the owned native endpoint drain are confirmed. A failed
operation alone neither proves nor disproves resource cleanup. Missing provider
terminal evidence remains an error on repeated drains; joining a completed task
cannot erase that uncertainty. Peer/context/profile refusal also closes and joins
the exact supplied native peer after releasing its context reader.


This is an optional programmatic hosting component. It does not complete the
full G6-044 provider/endpoint mapping, automatic acceptance policy, canonical
telephone workflow migration, whole fixture matrix or
named live-provider qualification. The retired public voice fixture remains an
explicit unresolved test set. Live Vapi voice initialization, uncertain creation,
duplicate admission, withdrawal/restart and teardown must rerun under the concrete
G6-093 configuration and designated endpoints. Defaults remain isolated fixtures.

[The local verification report](../evidence/gate-6/provider-public-supervision.json)
records 759 fresh passed tests: the full Store suite, server units, five actual
hosting fixtures and existing general Session/private AI regressions. Three Store
subprocess helpers remain explicitly ignored as standalone harness entries. The
hosting fixtures cover signed and HTTP acceptance, exact context acknowledgment,
actual native audio into the provider, duplicate acceptance, joined shutdown and
zero provider I/O for missing context, missing runtime and strict unknown
reachability. They do not qualify production startup, discovery parity, public
hosting restart/uncertainty or the full provider matrix.

## Canonical startup configuration

`CanonicalServerConfig.public_vapi` selects protected native peer and secret
reference files; it contains no provider secret values or participant-supplied
model settings. Relative paths below resolve from the server TOML directory.
Paths inside the native peer file resolve from that file's own directory.

```toml
[public_vapi]
secret_references = "private/provider-secrets.toml"

[[public_vapi.targets]]
native_peer = "private/assistant.native.toml"
provider_endpoint = "the_verified_vapi_voice_endpoint_id"
secret_ref = "PUBLIC_VAPI"
api_base = "https://provider-api.example.invalid/"
websocket_origin = "wss://provider-media.example.invalid/"
model = "operator-selected-model"
application_prompt = "Use only the supplied authorized public history."
context_timing = "after-creation"
reachability = "require_fresh"
```

The `.invalid` origins are placeholders. Select the exact authorized API and
WebSocket origins from the bounded provider configuration. Plain HTTP/WS requires
an explicitly enabled numeric loopback fixture. `context_timing` is
`after-creation` or `initialization`. `allow_unknown` is an explicit attempt policy
for unavailable reachability observations; it never marks a provider reachable.

The references file uses the existing strict `SecretReferences` format:

```toml
version = 1
[references.PUBLIC_VAPI]
storage = "environment"
variable = "OPERATOR_SELECTED_VAPI_KEY"
```

An explicit `keychain` reference is also supported on macOS. The references/native
credential/private signing-key files must be regular protected files with no group/other access (normally 0600
on Unix). Server target entries accept paths/references, never inline provider
keys or peer credentials; symlinks and unknown fields are refused. Missing,
locked or absent selected references cannot use another entry or an ambient
provider key. Unselected entries are validated as descriptors, never resolved.
Secret values are checked at startup and resolved again through the selected
reference for actual jobs; changing target or reference configuration requires
restart. A native peer's local socket address is rebound to this exact listener,
while its pinned server key, algorithm, validity window and certificate must
match. Its private key must match its current enrolled credential/Device key.

The credential of a host's native peer needs these operations, and no others
for hosting: `availability_get`, `connection.offer`, `context_view`,
`operation.get`, `resolve`, `session.accept`, `session_accept` and
`stream.subscribe` (and `session.observation.publish` when `observations` is
set). When one is missing the server does not start; the refusal names the
credential by its id and every missing operation. A credential of the assistant
that an application uses to answer invitations needs `inbox`,
`conversation.get`, `session.accept`, `session_accept`, `session.reject` and
`health`; the server cannot know that credential at start and checks each of its
commands as usual.

Startup checks the current AI Identity, credential scopes, native Device/key,
exactly one verified native QUIC Endpoint supporting audio and the exact verified Vapi voice Endpoint/secret binding
before installation. The resulting discovery runtime is shared by the public
`participant_route` and capability reads and provider admission. It advertises
constructed native QUIC media profiles and only configured Vapi Endpoint IDs.
Another Endpoint sharing the same Vapi transport or secret reference remains
unconfigured. Multiple verified QUIC Endpoints on the configured Device are
ambiguous even if the extra Endpoint supports only data; configuration refuses
that ambiguity before provider IO. Current credential/key/Device/Endpoint checks
repeat on discovery and admission; revocation cannot retain a configured Vapi
route. These are configuration observations, not successful provider probes.
Messaging, PSTN control, SIP initial-call, video-provider and remote profiles are
not implicitly enabled by a public native voice host.

Optional `observations` declares transcript/speech capability and up to sixteen
unique client proposal action names; it requires the configured native credential's
current `session.observation.publish` permission. These are untrusted typed
observations, not server execution tools. Opaque task question bindings cannot be
manufactured by TOML fields.

The startup/discovery checkpoint and its exact local fixture scope are recorded
in [`provider-public-startup.json`](../evidence/gate-6/provider-public-startup.json).
It covers TOML startup and current configuration refusals; broader provider
operation integration and Gate 6 acceptance remain open.
