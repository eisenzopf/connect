# SDK functions for every HTTP endpoint

Made by `python3 scripts/check-sdk-http-parity.py --write` from `scripts/lib/sdk_http_functions.py`; do not edit by hand. The same table is in `docs/developer/sdk-http-parity.json` (for programs) and in [the SDK guide](../SDK.md).

The rule (owner, 2027-01-01): the SDK and the HTTP interface match. Every HTTP endpoint has one SDK function, with the same name and parameters in Rust, Node and Python, and in the browser where the row says so.

## Rules every function follows

1. **One place in every language: the current client and its handles.** Rust `sdk::Client`, `Conversation`, `Participant`, `Session`, `AdministrativeClient`; Node `NodeClient`; Python `Client`; browser `BrowserClient`. No new HTTP class, and nothing on the old clients (ConnectClient, NativeClient, HttpClient), which stay untouched.
2. **How a call travels.** Rust: one crate-internal entry on `sdk::Client` that executes one application operation (writes included) through the existing application HTTP owner (`sdk/application_reads.rs`) and returns its outcome. Node and Python: ONE helper verb, `{"type":"application","operation":<the exact /v1/operations body>}`, answered with the server's outcome object unchanged (`helper/application.rs`). The named functions in Node and Python are thin wrappers over that verb that check the outcome kind. Browser: `browser_application_reads.ts` extended (fetch to /v1/operations, the same for WebTransport and WSS).
3. **No `[application]` part in the configuration:** refused before anything is sent, exactly as `Conversation.receipts` is today (Rust `ErrorKind::Unsupported`; Node and Python the code their `receipts` gives). Not a new error kind. Never a fall back to the signed connection.
4. **Tasks:** no `negotiate` function and no local guard on this path. `task.command` is one request; a server without connect-task/1 refuses it itself and that answer reaches the caller (condition 4).
5. **Changing calls** take `MutationOptions`; its operation id is sent as the endpoint's `request_id` (membership: `operation_id`), so the caller's saved id is the parameter. `extensions` must be absent, else a validation error before sending. They return the result itself, not an `Operation`: these are not journalled canonical commands and `operation.get` does not know them. A caller who got no answer repeats the call with the same id; the SDK does not.
6. **Reads** take `RequestOptions`. One request for one call: a page is one call, the caller follows cursors.
7. **Parameters:** the same names in the three languages, camelCase in TypeScript, snake_case in Python and Rust. Rust takes the `input` object as a struct named after the function (`BeginFile`, `SetAvailability`, ...). Options are always last.
8. **Results** are the protocol's existing types. Node, Python and the browser reuse the types and validators the old clients already have (`types.ts`, `tasks.ts`, `contacts.ts`; Python `*_validation.py`, `task_types.py`); move or import, do not copy. An answer of another kind than the row's is a `protocol` error.
9. **Local checks** only form the request: types, non-empty identifiers, the numeric bounds the old clients already check. Everything else is the server's to refuse, and its public problem (code, category, reason) reaches the caller unchanged; the SDK's error has no message text.
10. **Every HTTP path is in scope.** Paths outside /v1/operations: file bytes pass the helper as a second verb `application_bytes` (`direction`, `conversation_id`, `artifact_id`, optional `link`, `offset`, `limit` or base64 `data`, `request_id`); base64 exists only inside the helper's own framing, the HTTP body stays raw. Administration paths (record delete and redact, incoming contacts, credentials, delegations, enrollments, task access) sit on `AdministrativeClient` and pass its helper as one verb `administration_http` (`route`, `body`).
11. **Capability name:** a client with an application part reports the feature `application-functions` beside `message-receipts`.
12. **Tests (one name pattern).** Each language its own connect-server test program that starts a real server and drives an installed-package consumer: programs `gate6_sdk_http_rust`, `gate6_sdk_http_node`, `gate6_sdk_http_python`, `gate6_sdk_http_browser`; one test function for each group named `<rust|node|python|browser>_sdk_<group>_functions_match_http` (groups are the headings below, with `_` for `-`); consumers `sdk/tests/node_application_server_consumer.mjs`, `sdk/tests/python_application_server_consumer.py`, browser page `application-browser.mjs`, Rust `tests/support/sdk_application/<group>.rs`. The consumer spells each call literally as in the table (`.files.begin(`, `.begin_file(`), because the parity check searches for it. For each function: the result, a refusal without the right with its public code unchanged, one refusal for wrong input; changing calls also an exact repeat under the same id and a changed body under the same id. For each group one planted fault (the function sent to a neighbouring endpoint) that turns the test red. Files, in each language, one more test that forces the busy answer of a read by holding the file check (see "An answer the caller repeats").

## The functions

### An answer the caller repeats

File reads (`file.read`, `file.download`, `file.link.read`, `file.link.download`): The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. The test forces the answer (`<rust|node|python|browser>_sdk_file_read_is_refused_while_a_file_check_is_held`, in the test program of the language). The Rust test code that started the server holds the tenant's one file check: it begins a second file in the same tenant, appends it in two pieces, sets `server.store.set_artifact_verification_hook_for_test` (it exists; no server change) to block on that file's id, starts the finish of that file and waits until the hook was entered. Only then the SDK function under test reads the first file once: the call must fail after one request with the server's public problem unchanged (code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`; the SDK's error carries these three and no message text, as for every existing call). The test code then releases the hook, waits for the held finish to answer `ready`, takes the hook away and lets the same SDK call be repeated: it returns the right bytes. An installed consumer reports the refusal as one line on its standard output and repeats the call after one line on its standard input; nothing in the test sleeps or repeats until it works.


### A request that is too large

No SDK has a size limit of its own for a file chunk below the server's hard maximum of 1 MiB (`crates/connect-server/src/config.rs:238`). The server's real bound is configured (`limits.artifact_chunk_bytes`) and a client cannot know it, so a chunk of up to 1 MiB is sent and the server's refusal is what the application sees; only a chunk above 1 MiB is refused before anything is sent (`validation`, not submitted). A request the listener cuts off for its size, also when the answer is a bare 413 without a problem object, is reported in all four SDKs as the public problem code 413, category `validation`, reason `request_too_large` (row 413 of `contracts/fixtures/problem-status-kinds.json`; the server codes `request-too-large` and `payload-too-large` both map to it, `canonical_http.rs:55-56`), kind `validation`, certainty `refused` for a changing call (every upload and append is one) and `read-only` for a read. No SDK invents another word for it, and none repeats the request.


### Files, tasks, inbox, availability, contact pairing, context


#### files

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `file.download` | GET /v1/conversations/{conversation_id}/artifacts/{artifact_id} · artifact_get | `Conversation.files.download` | `Conversation.files.download` | `Conversation::download_file` | fileId: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk (raw bytes) | rust node python browser | HttpClient.download_artifact_chunk | The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. Byte route, not /v1/operations. Same bounds as the old HttpClient method. |
| `file.upload` | PUT /v1/conversations/{conversation_id}/artifacts/{artifact_id} · artifact_append | `Conversation.files.upload` | `Conversation.files.upload` | `Conversation::upload_file` | fileId: string, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser | HttpClient.upload_artifact_chunk | Byte route. The operation id travels as the request_id query value, as the old HttpClient method sends it. |
| `file.link.download` | GET /v1/conversations/{conversation_id}/artifacts/{artifact_id}/links/{token} · artifact_link_get | `Conversation.files.downloadByLink` | `Conversation.files.download_by_link` | `Conversation::download_file_by_link` | link: ArtifactLink, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk (raw bytes) | rust node python browser | none | The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. Byte route whose address carries the link token by the server's design (no sign-in token). The reviewer accepts that; the SDK must never write the address of a link into a log or an error text. |
| `file.link.upload` | PUT /v1/conversations/{conversation_id}/artifacts/{artifact_id}/links/{token} · artifact_link_append | `Conversation.files.uploadByLink` | `Conversation.files.upload_by_link` | `Conversation::upload_file_by_link` | link: ArtifactLink, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser | none | As file.link.download. |
| `file.begin` | POST /v1/operations · artifact_begin | `Conversation.files.begin` | `Conversation.files.begin` | `Conversation::begin_file` | input: {name: string, mediaType: string, size: integer, sha256: string, to: MessageAudience, expiresAt?: integer}, options: MutationOptions | Artifact | rust node python browser | artifact_begin |  |
| `file.append` | POST /v1/operations · artifact_append | `Conversation.files.append` | `Conversation.files.append` | `Conversation::append_file` | fileId: string, offset: integer, data: bytes (at most 32 KiB; the SDK encodes base64), options: MutationOptions | Artifact | rust node python browser | artifact_append |  |
| `file.finish` | POST /v1/operations · artifact_finish | `Conversation.files.finish` | `Conversation.files.finish` | `Conversation::finish_file` | fileId: string, options: MutationOptions | Artifact | rust node python browser | artifact_finish |  |
| `file.read` | POST /v1/operations · artifact_get | `Conversation.files.read` | `Conversation.files.read` | `Conversation::read_file` | fileId: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk | rust node python browser | artifact_get | The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. |
| `file.inspect` | POST /v1/operations · artifact_inspect | `Conversation.files.inspect` | `Conversation.files.inspect` | `Conversation::inspect_file` | fileId: string, options: RequestOptions | Artifact | rust node python browser | artifact_inspect |  |
| `file.upload-link.issue` | POST /v1/operations · artifact_upload_link | `Conversation.files.issueUploadLink` | `Conversation.files.issue_upload_link` | `Conversation::issue_file_upload_link` | fileId: string, expiresIn: integer (seconds), options: RequestOptions | ArtifactLink | rust node python browser | artifact_upload_link |  |
| `file.download-link.issue` | POST /v1/operations · artifact_download_link | `Conversation.files.issueDownloadLink` | `Conversation.files.issue_download_link` | `Conversation::issue_file_download_link` | fileId: string, messageId: string, expiresIn: integer (seconds), options: RequestOptions | ArtifactLink | rust node python browser | artifact_download_link |  |
| `file.link.read` | POST /v1/operations · artifact_link_get | `Conversation.files.readByLink` | `Conversation.files.read_by_link` | `Conversation::read_file_by_link` | fileId: string, link: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk | rust node python browser | artifact_link_get | The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. The link is a secret: never in an error text or a log line. |
| `file.link.append` | POST /v1/operations · artifact_link_append | `Conversation.files.appendByLink` | `Conversation.files.append_by_link` | `Conversation::append_file_by_link` | fileId: string, link: string, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser | artifact_link_append | The link is a secret: never in an error text or a log line. |
| `file.delete` | POST /v1/operations · artifact_delete | `Conversation.files.delete` | `Conversation.files.delete` | `Conversation::delete_file` | fileId: string, options: MutationOptions | Artifact | rust node python browser | artifact_delete |  |

#### contacts

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `contact.pairing.start` | POST /v1/operations · contact_pairing_start | `Client.contacts.startPairing` | `Client.contacts.start_pairing` | `Client::start_contact_pairing` | peerIdentityId: string, expiresAt: integer, options: MutationOptions | ContactPairing | rust node python browser | contact_pairing_start | The answer holds the one-use challenge: never logged. |
| `contact.pairing.complete` | POST /v1/operations · contact_pairing_complete | `Client.contacts.completePairing` | `Client.contacts.complete_pairing` | `Client::complete_contact_pairing` | pairingId: string, challenge: string, options: MutationOptions | ContactPairing | rust node python browser | contact_pairing_complete |  |
| `contact.pairing.revoke` | POST /v1/operations · contact_pairing_revoke | `Client.contacts.revokePairing` | `Client.contacts.revoke_pairing` | `Client::revoke_contact_pairing` | pairingId: string, options: MutationOptions | ContactPairing | rust node python browser | contact_pairing_revoke |  |
| `contact.state` | POST /v1/operations · contact_state | `Client.contacts.state` | `Client.contacts.state` | `Client::contact_state` | peerIdentityId: string, options: RequestOptions | ContactState | rust node python browser | contact_state |  |

#### tasks

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `task.command` | POST /v1/operations · task | `Client.tasks.command` | `Client.tasks.command` | `Client::task` | command: TaskCommand (the typed union of connect-task/1; it carries its own request id), options: RequestOptions | TaskOutcome | rust node python browser | task, negotiate_task, negotiate_tasks | Decision 4: no negotiate function and no local guard. Every call sends the connect-task/1 marker and the server refuses by itself if it lacks the profile. The old negotiate_task is this function with a `get` command; the old negotiate_tasks is directory.capabilities. |

#### context

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `context.deliveries` | POST /v1/operations · context_deliveries | `Conversation.context.deliveries` | `Conversation.context.deliveries` | `Conversation::context_deliveries` | input: {before?: string, limit: integer}, options: RequestOptions | ContextDeliveryPage | rust node python browser | context_deliveries |  |
| `context.view` | POST /v1/operations · context_view | `Conversation.context.view` | `Conversation.context.view` | `Conversation::context_view` | limit: integer, options: RequestOptions | ContextView | rust node python browser | context_view |  |

#### inbox

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `inbox.read` | POST /v1/operations · inbox | `Client.inbox.read` | `Client.inbox.read` | `Client::read_inbox` | input: {cursor?: string, limit: integer, waitMs: integer (0 to 5000)}, options: RequestOptions | InboxPage {events, cursor} | rust node python browser | inbox | One request. The wait is held by the server; the SDK does not loop. waitMs must be below the options timeout, else validation error before sending. |

#### availability

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `availability.set` | POST /v1/operations · availability_set | `Client.availability.set` | `Client.availability.set` | `Client::set_availability` | input: {state: AvailabilityState, preferredRoute?: string, expiresAt: integer}, options: MutationOptions | Availability | rust node python browser | availability_set |  |
| `availability.get` | POST /v1/operations · availability_get | `Client.availability.get` | `Client.availability.get` | `Client::availability` | identityId: string, options: RequestOptions | Availability | rust node python browser | availability_get |  |

### Other participant functions


#### directory

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `session.observations` | POST /v1/operations · session_observations | `Session.observations` | `Session.observations` | `Session::observations` | query: ObservationQuery, options: RequestOptions | ObservationPage | rust node python browser | session_observations |  |
| `participant.route` | POST /v1/operations · participant_route | `Participant.route` | `Participant.route` | `Participant::route` | input: {purpose: RoutePurpose, direction: RouteDirection, media: RouteMedium[], transports: EndpointTransport[], preferredDeviceId?: string, failover: FailoverPolicy, reachability?: ReachabilityPolicy}, options: RequestOptions | ParticipantRoute | rust node python browser | participant_route (Rust only) | failover (none or other_available_device) has no default: the caller chooses, the SDK never does. reachability (require_fresh or allow_unknown) is left out of the request when absent, so the server's default applies. |
| `directory.resolve` | POST /v1/operations · resolve | `Client.resolve` | `Client.resolve` | `Client::resolve` | address: string, options: RequestOptions | Identity | rust node python browser | resolve |  |
| `directory.capabilities` | POST /v1/operations · capabilities | `Client.capabilitiesOf` | `Client.capabilities_of` | `Client::capabilities_of` | address: string, conversationId?: string, options: RequestOptions | PeerCapabilities (protocol type Capabilities) | rust node python browser | capabilities, negotiate_tasks | Not Client.capabilities, which reports what this package can do. |
| `directory.browser-binding` | POST /v1/operations · browser_binding | `Client.browserBinding` | `Client.browser_binding` | `Client::browser_binding` | input: {conversationId?: string, sessionId?: string}, options: RequestOptions | BrowserBinding | rust node python browser | browser_binding |  |
| `conversation.provider-status` | POST /v1/operations · provider_status | `Conversation.providerStatus` | `Conversation.provider_status` | `Conversation::provider_status` | options: RequestOptions | ProviderStatus | rust node python browser | provider_status |  |
| `directory.health` | POST /v1/operations · health | `Client.health` | `Client.health` | `Client::health` | options: RequestOptions | Health | rust node python browser | health |  |

#### membership

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `membership.invite` | POST /v1/operations · membership.invite | `Conversation.membership.invite` | `Conversation.membership.invite` | `Conversation::invite_member` | input: {identityId: string, kind: IdentityKind, role: string, expiresAt: integer}, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.join` | POST /v1/operations · membership.join | `Conversation.membership.join` | `Conversation.membership.join` | `Conversation::join` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.decline` | POST /v1/operations · membership.decline | `Conversation.membership.decline` | `Conversation.membership.decline` | `Conversation::decline_invitation` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.invitation.cancel` | POST /v1/operations · membership.cancel_invitation | `Conversation.membership.cancelInvitation` | `Conversation.membership.cancel_invitation` | `Conversation::cancel_member_invitation` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.leave` | POST /v1/operations · membership.leave | `Conversation.membership.leave` | `Conversation.membership.leave` | `Conversation::leave` | expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.history.share` | POST /v1/operations · membership.share_history | `Conversation.membership.shareHistory` | `Conversation.membership.share_history` | `Conversation::share_history` | input: {resources: ContentRef[], participants: string[], provenance: string}, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.history.revoke` | POST /v1/operations · membership.revoke_history_share | `Conversation.membership.revokeHistoryShare` | `Conversation.membership.revoke_history_share` | `Conversation::revoke_history_share` | sharingId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser | change_membership |  |
| `membership.snapshot` | POST /v1/operations · membership_snapshot | `Conversation.membership.snapshot` | `Conversation.membership.snapshot` | `Conversation::membership_snapshot` | options: RequestOptions | MembershipSnapshot | rust node python browser | membership_snapshot |  |
| `membership.invitations` | POST /v1/operations · membership_invitations | `Client.membershipInvitations` | `Client.membership_invitations` | `Client::membership_invitations` | input: {after?: string, limit: integer}, options: RequestOptions | InvitationPage | rust node python browser | membership_invitations | Not Client.incomingInvitations, which is the live stream of Session invitations. |

#### receipts

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `message.delivered` | POST /v1/operations · message_receipt.delivered | `Conversation.reportDelivered` | `Conversation.report_delivered` | `Conversation::report_delivered` | messageId: string, options: MutationOptions | ReceiptAcknowledgement | rust node python browser | message_receipt |  |
| `receipt-preferences.get` | POST /v1/operations · receipt_preferences_get | `Conversation.receiptPreferences.get` | `Conversation.receipt_preferences.get` | `Conversation::receipt_preferences` | options: RequestOptions | ReceiptPreferences | rust node python browser | receipt_preferences |  |
| `receipt-preferences.set` | POST /v1/operations · receipt_preferences_set | `Conversation.receiptPreferences.set` | `Conversation.receipt_preferences.set` | `Conversation::set_receipt_preferences` | input: {delivery: boolean, read: boolean}, options: MutationOptions | ReceiptPreferences | rust node python browser | set_receipt_preferences |  |

#### calls

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `call.status` | POST /v1/operations · call_status | `Conversation.calls.status` | `Conversation.calls.status` | `Conversation::call_status` | callId: string, options: RequestOptions | Call | rust node python browser | call_status |  |
| `call.release` | POST /v1/operations · call_release | `Conversation.calls.release` | `Conversation.calls.release` | `Conversation::release_call` | callId: string, release: CopiedCallRelease, options: MutationOptions | Call | rust node python browser | call_release | Operation.releaseLostCall stays: it is the canonical operation.reconcile, another endpoint. |
| `phone-leg.status` | POST /v1/operations · sip_status | `Conversation.phoneLegs.status` | `Conversation.phone_legs.status` | `Conversation::phone_leg_status` | sipLegId: string, options: RequestOptions | SipLeg | rust node python browser | sip_status |  |
| `phone-leg.release` | POST /v1/operations · sip_release | `Conversation.phoneLegs.release` | `Conversation.phone_legs.release` | `Conversation::release_phone_leg` | sipLegId: string, release: CopiedCallRelease, options: MutationOptions | SipLeg | rust node python browser | sip_release |  |

#### conversations

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `conversation.list` | POST /v2/commands · conversation.list | `Client.conversations.list` | `Client.conversations.list` | `Client::list_conversations` | query: {filter: ListFilter, cursor?: string, limit?: integer} (exactly the payload of conversation.list), options: RequestOptions | ConversationListPage {conversations, next_cursor}: the page of the acknowledgement as it is | rust node python browser | list_conversations | A canonical command, POST /v2/commands over HTTP: in the SDK it travels like the 28 (signed connection; Node and Python through the helper's canonical path), one conversation.list for one call, one page. It works without the application part of the configuration. Rust: as CanonicalClient::list_conversations checks it today. |

### Trusted administration, records, enrollment, discovery


#### records

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `recording.fetch` | POST /v2/commands · recording.vcon-fetch | `Session.recordings.fetch` | `Session.recordings.fetch` | `Session::fetch_recording` | selector: {uuid?: string, url?: string, contentHash?: string} (uuid or url is required), options: RequestOptions | RecordingDelivery: the recording.vcon-fetched payload, either the record itself or a reference with delivery "url" | rust node python browser | CanonicalClient::fetch_record (Rust), which also downloads | Closed 23:10 UTC. On the Session handle: the command needs conversation and session scope. It travels on the signed connection like the 28 and works without the application part of the configuration. One request; a "url" delivery is fetched with record.download by the caller. Browser: an inline delivery works; a "url" delivery is told to the page as a typed refusal, because record.download is not offered there. |
| `record.redact` | POST /v2/records/{id}/mutations · redact | `AdministrativeClient.records.redact` | `AdministrativeClient.records.redact` | `AdministrativeClient::redact_record` | recordId: string, input: the redact body of contracts/openapi-record-mutations.json, options: MutationOptions | RecordMutationReceipt | rust node python only | ApplicationClient::mutate_record (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `record.delete` | POST /v2/records/{id}/mutations · delete | `AdministrativeClient.records.delete` | `AdministrativeClient.records.delete` | `AdministrativeClient::delete_record` | recordId: string, input: the delete body of contracts/openapi-record-mutations.json, options: MutationOptions | RecordMutationReceipt | rust node python only | ApplicationClient::mutate_record (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `record.download` | GET /v2/record-references/{token} · downloadRecordReference | `Client.records.download` | `Client.records.download` | `Client::download_record` | reference: RecordingDelivery with delivery "url" (from recording.fetch), options: RequestOptions | bytes with media type | rust node python only | CanonicalHttpClient::fetch_record (Rust) | Works without the application part: it reads from the record listener with the client's own sign-in. browser: not offered: the server refuses browser sign-ins on the record listener (record_https.rs:238, answered 401) and that listener sends no CORS headers. Separate record listener. Wrap the existing fetch_record. The token in the address is the server's design: never logged. A record is at most 16 MiB (the bound of fetch_record). Node and Python: the helper's answer line for this one verb may be 24 MiB (16 MiB as base64 and the envelope); every other verb keeps 2 MiB. The reference is an opaque handle that lives as long as the client that fetched it. |

#### directory

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `transport.discovery` | GET /v2/discovery · canonicalTransportDiscovery | `Client.discoverTransports` | `Client.discover_transports` | `Client::discover_transports` | options: RequestOptions | TransportDiscovery | rust node python browser | CanonicalHttpClient::transport_discovery | The server answers this route only to a signed-in caller (401 without a bearer), so it is a function of the client and uses the [application] part like the others: one GET with that bearer. Rust wraps CanonicalHttpClient::transport_discovery; Node and Python pass the helper as verb `application_route` (`route: "discovery"`). |

#### enrollment

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `enrollment.claim` | POST /v2/enrollments/{id}/claim · claimEnrollment | `Enrollment.claim` | `Enrollment.claim` | `EnrollmentClient::claim` | enrollmentId: string, input: the claim body of contracts/openapi-enrollment.json, options: RequestOptions | EnrollmentClaim | rust node python browser | EnrollmentClient::claim (Rust), BrowserEnrollment (browser) | Rust and the browser have it today under these names; Node and Python are new. No sign-in: the claim is the proof. Node and Python: no client exists yet at a claim, so the package runs the one-shot command `connect sdk-enrollment-claim` (see "Commands of the connect executable"). |

#### tasks

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `task-access.issue` | POST /v1/task-access · issue | `Client.tasks.issueAccess` | `Client.tasks.issue_access` | `Client::issue_task_access` | input: the issue form of TaskAccessRequest (connect_protocol::tasks), options: MutationOptions | TaskAccessResponse | rust node python only | CLI connect task-access only | Closed 23:10 UTC. The route takes the caller's own credential (the developer who owns the task), not an administrator, so it sits on Client.tasks and uses the application part of the configuration. Helper: verb `application_route` (`route: "task-access"`, `body`). browser: no, the server refuses any request that carries an Origin header (transports/task_access.rs). The answer holds a bearer: never logged. |
| `task-access.revoke` | POST /v1/task-access · revoke | `Client.tasks.revokeAccess` | `Client.tasks.revoke_access` | `Client::revoke_task_access` | input: the revoke form of TaskAccessRequest, options: MutationOptions | TaskAccessResponse | rust node python only | CLI connect task-access only | As task-access.issue. |

#### administration

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients | replaces in the older clients | notes |
|---|---|---|---|---|---|---|---|---|---|
| `credential.issue` | POST /v2/credentials · issueScopedCredential | `AdministrativeClient.credentials.issue` | `AdministrativeClient.credentials.issue` | `AdministrativeClient::issue_scoped_credential` | input: the body of contracts/openapi-provisioning.json issueScopedCredential, options: MutationOptions | ScopedCredential | rust node python only | ApplicationClient::issue_scoped_credential (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). The answer holds a secret: never logged. |
| `enrollment.approve` | POST /v2/enrollments · approveEnrollment | `AdministrativeClient.enrollments.approve` | `AdministrativeClient.enrollments.approve` | `AdministrativeClient::approve_enrollment` | input: the body of contracts/openapi-enrollment.json approveEnrollment, options: MutationOptions | EnrollmentApproval | rust node python only | none | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `enrollment.revoke` | POST /v2/enrollments/{id}/revoke · revokeEnrollment | `AdministrativeClient.enrollments.revoke` | `AdministrativeClient.enrollments.revoke` | `AdministrativeClient::revoke_enrollment` | enrollmentId: string, options: MutationOptions | EnrollmentRevocation | rust node python only | none | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `incoming-contact.list` | POST /v2/incoming-contacts · list | `AdministrativeClient.incomingContacts.list` | `AdministrativeClient.incoming_contacts.list` | `AdministrativeClient::list_incoming_contacts` | input: the list command of contracts/openapi-incoming-contacts.json without its operation id, options: RequestOptions | IncomingContactOutcome | rust node python only | ApplicationClient::incoming_contact_command (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `incoming-contact.get` | POST /v2/incoming-contacts · get | `AdministrativeClient.incomingContacts.get` | `AdministrativeClient.incoming_contacts.get` | `AdministrativeClient::incoming_contact` | input: the get command of contracts/openapi-incoming-contacts.json without its operation id, options: RequestOptions | IncomingContactOutcome | rust node python only | ApplicationClient::incoming_contact_command (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `incoming-contact.resolve` | POST /v2/incoming-contacts · resolve | `AdministrativeClient.incomingContacts.resolve` | `AdministrativeClient.incoming_contacts.resolve` | `AdministrativeClient::resolve_incoming_contact` | input: the resolve command of contracts/openapi-incoming-contacts.json without its operation id, options: MutationOptions | IncomingContactOutcome | rust node python only | ApplicationClient::incoming_contact_command (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `incoming-contact.reject` | POST /v2/incoming-contacts · reject | `AdministrativeClient.incomingContacts.reject` | `AdministrativeClient.incoming_contacts.reject` | `AdministrativeClient::reject_incoming_contact` | input: the reject command of contracts/openapi-incoming-contacts.json without its operation id, options: MutationOptions | IncomingContactOutcome | rust node python only | ApplicationClient::incoming_contact_command (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). |
| `delegation.issue` | POST /v2/user-delegations · issueUserDelegation | `AdministrativeClient.delegations.issue` | `AdministrativeClient.delegations.issue` | `AdministrativeClient::issue_user_delegation` | input: the body of issueUserDelegation, options: MutationOptions | UserDelegation | rust node python only | ApplicationClient::issue_user_delegation (Rust) | browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration"). The answer holds a secret: never logged. |

### Commands of the connect executable

The Node and Python packages reach the server through these commands of the `connect` executable. They are not for people.

| command | what it does |
|---|---|
| `connect sdk-stdio` | Existing. The helper of a Node or Python client: one JSON line in, one out, for one owned Rust client (`--config`). Its profile stays `connect-sdk-helper/4`: the new lines (`application`, `application_bytes`, `application_route`, `recording_fetch`, `record_download`) are additions, no existing line changed, and package and executable are installed together. |
| `connect sdk-admin-stdio` | Existing. The same for an administrative client in a trusted backend (`--config`). Its profile stays `connect-sdk-administration/2`; the new line `administration_http` is an addition. |
| `connect sdk-validate-envelope` | Existing. Checks one frozen envelope from standard input locally; opens no configuration and no endpoint. |
| `connect sdk-validate-provisioning` | Existing. Checks one provisioning request locally; opens no client and no configuration. |
| `connect sdk-enrollment-claim` | New with `enrollment.claim` for Node and Python, where no client exists yet. One JSON object on standard input (at most 65,536 bytes, unknown keys refused): `{"endpoint": "<origin, for example https://host:8443>", "trust": null or "<path of a PEM root certificate>", "enrollment_id": "…", "body": <the claim body of contracts/openapi-enrollment.json>, "timeout_ms": 1..60000}`. `enrollment_id` must equal `body.enrollment_id`; `trust` null is the platform's trust; plain http only for loopback, as the enrollment client rules today. It sends one `POST /v2/enrollments/{id}/claim` to that endpoint with no sign-in, no retry and no configuration file, and writes one JSON object to standard output: `{"profile": "connect-sdk-enrollment-claim/1", "result": <EnrollmentCredential>}` or `{"profile": …, "error": {kind, certainty, operation, problem, observation}}`; a refused claim has certainty `refused` and an operation key with the command `enrollment.claim`. The result holds a credential: the command and the packages never write it to a log or to standard error. The command does not check that the credential belongs to the caller's key; the package compares `enrollment_id`, `device_id` and `key_id` with what it asked for before it keeps the credential. |

### Endpoints whose function the packages already had

| HTTP endpoint | id | function (TypeScript / Rust) |
|---|---|---|
| POST /v1/operations · message_receipts | `message.receipts` | `Conversation.receipts` / `Conversation::receipts` |
| POST /v2/commands · conversation.create | `conversation.create` | `Client.conversations.create` / `Client::create_conversation` |
| POST /v2/commands · conversation.get | `conversation.snapshot` | `Conversation.refresh` / `Conversation::refresh` |
| POST /v2/commands · conversation.close | `conversation.close` | `Conversation.close` / `Conversation::close` |
| POST /v2/commands · conversation.subscribe | `events` | `Conversation.events` / `Conversation::events` |
| POST /v2/commands · conversation.participant.add | `participant.add` | `Conversation.participants.add` / `Conversation::add_participant` |
| POST /v2/commands · conversation.participant.update | `participant.update` | `Participant.update` / `Participant::update` |
| POST /v2/commands · conversation.participant.remove | `participant.remove` | `Participant.remove` / `Participant::remove` |
| POST /v2/commands · message.send | `message.private` | `Conversation.send` / `Conversation::send` |
| POST /v2/commands · message.history | `message.history` | `Conversation.history` / `Conversation::history` |
| POST /v2/commands · message.read | `message.read` | `Conversation.reportRead` / `Conversation::report_read` |
| POST /v2/commands · operation.get | `operation.status` | `Operation.status` / `Operation::status` |
| POST /v2/commands · operation.cancel | `operation.cancel` | `Operation.cancel` / `Operation::cancel` |
| POST /v2/commands · operation.reconcile | `operation.reconcile` | `Operation.reconcile` / `Operation::reconcile` |
| POST /v2/commands · session.invite | `session.invite` | `Conversation.sessions.invite` / `Conversation::invite` |
| POST /v2/commands · session.accept | `session.accept` | `Session.accept` / `Session::accept` |
| POST /v2/commands · session.reject | `session.reject` | `Session.reject` / `Session::reject` |
| POST /v2/commands · session.cancel | `session.cancel` | `Session.cancelInvitation` / `Session::cancel_invitation` |
| POST /v2/commands · session.update | `session.update` | `Session.update` / `Session::update` |
| POST /v2/commands · session.end | `session.end` | `Session.end` / `Session::end` |
| POST /v2/commands · session.consult | `session.consult` | `Session.consult` / `Session::consult` |
| POST /v2/commands · session.consult.return | `session.consult.return` | `ConsultationOperation.returnToRetained` / `Operation<ConsultationResult>::return_to_retained` |
| POST /v2/commands · session.handoff | `session.handoff` | `Session.handoff` / `Session::handoff` |
| POST /v2/commands · connection.replace | `connection.replace` | `Connection.replaceDevice` / `Connection::replace_device` |
| POST /v2/conversations/{id}/participants · participant.provision | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/credentials/{id}/revoke · credential.revoke | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/devices/{id}/revoke · device.revoke | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/endpoints/{id}/revoke · endpoint.revoke | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/endpoints/{id}/verify · endpoint.verify | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/identities · identity.provision | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/identities/{id}/endpoints · endpoint.provision | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/identities/{id}/record-read-role · record-read-role.configure | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/identities/{id}/revoke · identity.revoke | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/identities/{id}/signing-keys · signing-key.enroll | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |
| POST /v2/signing-keys/{id}/revoke · signing-key.revoke | `administration.provision` | `AdministrativeClient.provision` / `AdministrativeClient::provision` |

### Endpoints without a function

| HTTP endpoint | reason |
|---|---|
| POST /webhooks/telnyx · message.received | The provider calls this address; no client of ours ever does. A function would only imitate the provider. |
| POST /webhooks/telnyx · message.finalized | As message.received. |
| GET /healthz · hostedHttpsReadiness | A readiness probe for the hosting platform on its own listener, with no sign-in and no API content. |

### Named exceptions

| SDK function | exception |
|---|---|
| `connection.offer` | SDK only. HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map's list of what HTTP refuses). |
| `connection.update` | SDK only. HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map's list of what HTTP refuses). |
| `connection.end` | SDK only. HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map's list of what HTTP refuses). |
| `stream.subscribe` | SDK only. HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map's list of what HTTP refuses). |
| `stream.unsubscribe` | SDK only. HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map's list of what HTTP refuses). |
| `conversation.subscribe live:true` | Refused over HTTP. Live events are a mode of the frozen function `events`, whose finite reads are at the endpoint conversation.subscribe. |
| `dtmf.send` | Refused over HTTP. Key tones have no function on the current clients; they exist one layer below (Rust CanonicalClient::send_native_dtmf) and as an MCP tool. |
| `message.receipts` | Several requests for one call. Conversation.receipts follows the pages of one message inside one call; it is older than the one-request rule and stays as it is for v0.1.1. |

### What HTTP refuses

From the same map as the endpoints:

- POST /v1/operations: connection_prepare, session_control, session_decision, conversation_snapshot, conversation_events, transition, durable_operation, create, membership.add, membership.remove, membership.update_role, conversations, send, message_receipt.read, history, request_status, close, call_start, call_end, session_invite, session_accept, session_reject, session_cancel, session_end, session_get, sip_dial, sip_end. application_api::response_kind rejects these operations before application execution. Select an installed canonical command or the appropriate dedicated operation.
- POST /v2/commands: connection.offer, connection.update, connection.end, capability.advertise, dtmf.send, stream.subscribe, stream.unsubscribe, message.send with session or connection scope. CanonicalHandler::execute_command excludes these controls. Authenticated peer and media custody are required.
- POST /v2/commands: signed assertions, reply-scoped requests, conversation.subscribe live:true. Bearer HTTP carries unsigned commands and finite reads. Signed transport correlation and live subscriptions stay with authenticated peers.
