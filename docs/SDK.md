# Connect development SDKs

There are two generations of clients in the packages.

The **current clients** are `connect_client::sdk::Client` (Rust), `NodeClient` and `BrowserClient` (TypeScript) and `Client` (Python), with their Conversation, Participant, Session, Connection, Stream and Operation handles and a separate `AdministrativeClient` for a trusted backend. Their contract is [SDK_COMPATIBILITY.md](SDK_COMPATIBILITY.md). The SDK and the HTTP interface match: every HTTP endpoint has one function on these clients, under the same name and parameters in every language. The table below is generated from the same source as the check that demands it ([rules and notes](developer/sdk-http-functions.md), `docs/developer/sdk-http-parity.json`).

The **older clients** (`ConnectClient` in Rust, `NativeClient` and `HttpClient` in TypeScript and Python) are described from "Older clients" on. They stay in the packages for this release, and the server answers several of their commands with `unsupported-command`.

## Functions of the current clients for every HTTP endpoint

The functions below that are not canonical commands use the optional `[application]` part of the client configuration (the HTTP endpoint and the same credential). Without it they are refused before anything is sent. Reads take `RequestOptions`; changing calls take `MutationOptions`, whose operation id is the request id the server deduplicates on, and return the result itself.

<!-- sdk-http-functions:begin (made by scripts/check-sdk-http-parity.py --write) -->

### An answer the caller repeats

File reads (`file.read`, `file.download`, `file.link.read`, `file.link.download`): The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`. The test forces the answer (`<rust|node|python|browser>_sdk_file_read_is_refused_while_a_file_check_is_held`, in the test program of the language). The Rust test code that started the server holds the tenant's one file check: it begins a second file in the same tenant, appends it in two pieces, sets `server.store.set_artifact_verification_hook_for_test` (it exists; no server change) to block on that file's id, starts the finish of that file and waits until the hook was entered. Only then the SDK function under test reads the first file once: the call must fail after one request with the server's public problem unchanged (code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`; the SDK's error carries these three and no message text, as for every existing call). The test code then releases the hook, waits for the held finish to answer `ready`, takes the hook away and lets the same SDK call be repeated: it returns the right bytes. An installed consumer reports the refusal as one line on its standard output and repeats the call after one line on its standard input; nothing in the test sleeps or repeats until it works.


### A request that is too large

No SDK has a size limit of its own for a file chunk below the server's hard maximum of 1 MiB (`crates/connect-server/src/config.rs:238`). The server's real bound is configured (`limits.artifact_chunk_bytes`) and a client cannot know it, so a chunk of up to 1 MiB is sent and the server's refusal is what the application sees; only a chunk above 1 MiB is refused before anything is sent (`validation`, not submitted). A request the listener cuts off for its size, also when the answer is a bare 413 without a problem object, is reported in all four SDKs as the public problem code 413, category `validation`, reason `request_too_large` (row 413 of `contracts/fixtures/problem-status-kinds.json`; the server codes `request-too-large` and `payload-too-large` both map to it, `canonical_http.rs:55-56`), kind `validation`, certainty `refused` for a changing call (every upload and append is one) and `read-only` for a read. No SDK invents another word for it, and none repeats the request.


### Files, tasks, inbox, availability, contact pairing, context


#### files

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `file.download` | GET /v1/conversations/{conversation_id}/artifacts/{artifact_id} · artifact_get | `Conversation.files.download` | `Conversation.files.download` | `Conversation::download_file` | fileId: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk (raw bytes) | rust node python browser |
| `file.upload` | PUT /v1/conversations/{conversation_id}/artifacts/{artifact_id} · artifact_append | `Conversation.files.upload` | `Conversation.files.upload` | `Conversation::upload_file` | fileId: string, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser |
| `file.link.download` | GET /v1/conversations/{conversation_id}/artifacts/{artifact_id}/links/{token} · artifact_link_get | `Conversation.files.downloadByLink` | `Conversation.files.download_by_link` | `Conversation::download_file_by_link` | link: ArtifactLink, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk (raw bytes) | rust node python browser |
| `file.link.upload` | PUT /v1/conversations/{conversation_id}/artifacts/{artifact_id}/links/{token} · artifact_link_append | `Conversation.files.uploadByLink` | `Conversation.files.upload_by_link` | `Conversation::upload_file_by_link` | link: ArtifactLink, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser |
| `file.begin` | POST /v1/operations · artifact_begin | `Conversation.files.begin` | `Conversation.files.begin` | `Conversation::begin_file` | input: {name: string, mediaType: string, size: integer, sha256: string, to: MessageAudience, expiresAt?: integer}, options: MutationOptions | Artifact | rust node python browser |
| `file.append` | POST /v1/operations · artifact_append | `Conversation.files.append` | `Conversation.files.append` | `Conversation::append_file` | fileId: string, offset: integer, data: bytes (at most 32 KiB; the SDK encodes base64), options: MutationOptions | Artifact | rust node python browser |
| `file.finish` | POST /v1/operations · artifact_finish | `Conversation.files.finish` | `Conversation.files.finish` | `Conversation::finish_file` | fileId: string, options: MutationOptions | Artifact | rust node python browser |
| `file.read` | POST /v1/operations · artifact_get | `Conversation.files.read` | `Conversation.files.read` | `Conversation::read_file` | fileId: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk | rust node python browser |
| `file.inspect` | POST /v1/operations · artifact_inspect | `Conversation.files.inspect` | `Conversation.files.inspect` | `Conversation::inspect_file` | fileId: string, options: RequestOptions | Artifact | rust node python browser |
| `file.upload-link.issue` | POST /v1/operations · artifact_upload_link | `Conversation.files.issueUploadLink` | `Conversation.files.issue_upload_link` | `Conversation::issue_file_upload_link` | fileId: string, expiresIn: integer (seconds), options: RequestOptions | ArtifactLink | rust node python browser |
| `file.download-link.issue` | POST /v1/operations · artifact_download_link | `Conversation.files.issueDownloadLink` | `Conversation.files.issue_download_link` | `Conversation::issue_file_download_link` | fileId: string, messageId: string, expiresIn: integer (seconds), options: RequestOptions | ArtifactLink | rust node python browser |
| `file.link.read` | POST /v1/operations · artifact_link_get | `Conversation.files.readByLink` | `Conversation.files.read_by_link` | `Conversation::read_file_by_link` | fileId: string, link: string, offset: integer, limit: integer, options: RequestOptions | ArtifactChunk | rust node python browser |
| `file.link.append` | POST /v1/operations · artifact_link_append | `Conversation.files.appendByLink` | `Conversation.files.append_by_link` | `Conversation::append_file_by_link` | fileId: string, link: string, offset: integer, data: bytes, options: MutationOptions | Artifact | rust node python browser |
| `file.delete` | POST /v1/operations · artifact_delete | `Conversation.files.delete` | `Conversation.files.delete` | `Conversation::delete_file` | fileId: string, options: MutationOptions | Artifact | rust node python browser |

#### contacts

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `contact.pairing.start` | POST /v1/operations · contact_pairing_start | `Client.contacts.startPairing` | `Client.contacts.start_pairing` | `Client::start_contact_pairing` | peerIdentityId: string, expiresAt: integer, options: MutationOptions | ContactPairing | rust node python browser |
| `contact.pairing.complete` | POST /v1/operations · contact_pairing_complete | `Client.contacts.completePairing` | `Client.contacts.complete_pairing` | `Client::complete_contact_pairing` | pairingId: string, challenge: string, options: MutationOptions | ContactPairing | rust node python browser |
| `contact.pairing.revoke` | POST /v1/operations · contact_pairing_revoke | `Client.contacts.revokePairing` | `Client.contacts.revoke_pairing` | `Client::revoke_contact_pairing` | pairingId: string, options: MutationOptions | ContactPairing | rust node python browser |
| `contact.state` | POST /v1/operations · contact_state | `Client.contacts.state` | `Client.contacts.state` | `Client::contact_state` | peerIdentityId: string, options: RequestOptions | ContactState | rust node python browser |

#### tasks

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `task.command` | POST /v1/operations · task | `Client.tasks.command` | `Client.tasks.command` | `Client::task` | command: TaskCommand (the typed union of connect-task/1; it carries its own request id), options: RequestOptions | TaskOutcome | rust node python browser |

#### context

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `context.deliveries` | POST /v1/operations · context_deliveries | `Conversation.context.deliveries` | `Conversation.context.deliveries` | `Conversation::context_deliveries` | input: {before?: string, limit: integer}, options: RequestOptions | ContextDeliveryPage | rust node python browser |
| `context.view` | POST /v1/operations · context_view | `Conversation.context.view` | `Conversation.context.view` | `Conversation::context_view` | limit: integer, options: RequestOptions | ContextView | rust node python browser |

#### inbox

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `inbox.read` | POST /v1/operations · inbox | `Client.inbox.read` | `Client.inbox.read` | `Client::read_inbox` | input: {cursor?: string, limit: integer, waitMs: integer (0 to 5000)}, options: RequestOptions | InboxPage {events, cursor} | rust node python browser |

#### availability

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `availability.set` | POST /v1/operations · availability_set | `Client.availability.set` | `Client.availability.set` | `Client::set_availability` | input: {state: AvailabilityState, preferredRoute?: string, expiresAt: integer}, options: MutationOptions | Availability | rust node python browser |
| `availability.get` | POST /v1/operations · availability_get | `Client.availability.get` | `Client.availability.get` | `Client::availability` | identityId: string, options: RequestOptions | Availability | rust node python browser |

### Other participant functions


#### directory

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `session.observations` | POST /v1/operations · session_observations | `Session.observations` | `Session.observations` | `Session::observations` | query: ObservationQuery, options: RequestOptions | ObservationPage | rust node python browser |
| `participant.route` | POST /v1/operations · participant_route | `Participant.route` | `Participant.route` | `Participant::route` | input: {purpose: RoutePurpose, direction: RouteDirection, media: RouteMedium[], transports: EndpointTransport[], preferredDeviceId?: string, failover: FailoverPolicy, reachability?: ReachabilityPolicy}, options: RequestOptions | ParticipantRoute | rust node python browser |
| `directory.resolve` | POST /v1/operations · resolve | `Client.resolve` | `Client.resolve` | `Client::resolve` | address: string, options: RequestOptions | Identity | rust node python browser |
| `directory.capabilities` | POST /v1/operations · capabilities | `Client.capabilitiesOf` | `Client.capabilities_of` | `Client::capabilities_of` | address: string, conversationId?: string, options: RequestOptions | PeerCapabilities (protocol type Capabilities) | rust node python browser |
| `directory.browser-binding` | POST /v1/operations · browser_binding | `Client.browserBinding` | `Client.browser_binding` | `Client::browser_binding` | input: {conversationId?: string, sessionId?: string}, options: RequestOptions | BrowserBinding | rust node python browser |
| `conversation.provider-status` | POST /v1/operations · provider_status | `Conversation.providerStatus` | `Conversation.provider_status` | `Conversation::provider_status` | options: RequestOptions | ProviderStatus | rust node python browser |
| `directory.health` | POST /v1/operations · health | `Client.health` | `Client.health` | `Client::health` | options: RequestOptions | Health | rust node python browser |

#### membership

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `membership.invite` | POST /v1/operations · membership.invite | `Conversation.membership.invite` | `Conversation.membership.invite` | `Conversation::invite_member` | input: {identityId: string, kind: IdentityKind, role: string, expiresAt: integer}, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.join` | POST /v1/operations · membership.join | `Conversation.membership.join` | `Conversation.membership.join` | `Conversation::join` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.decline` | POST /v1/operations · membership.decline | `Conversation.membership.decline` | `Conversation.membership.decline` | `Conversation::decline_invitation` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.invitation.cancel` | POST /v1/operations · membership.cancel_invitation | `Conversation.membership.cancelInvitation` | `Conversation.membership.cancel_invitation` | `Conversation::cancel_member_invitation` | invitationId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.leave` | POST /v1/operations · membership.leave | `Conversation.membership.leave` | `Conversation.membership.leave` | `Conversation::leave` | expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.history.share` | POST /v1/operations · membership.share_history | `Conversation.membership.shareHistory` | `Conversation.membership.share_history` | `Conversation::share_history` | input: {resources: ContentRef[], participants: string[], provenance: string}, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.history.revoke` | POST /v1/operations · membership.revoke_history_share | `Conversation.membership.revokeHistoryShare` | `Conversation.membership.revoke_history_share` | `Conversation::revoke_history_share` | sharingId: string, expectedRevision: integer, options: MutationOptions | MembershipOutcome | rust node python browser |
| `membership.snapshot` | POST /v1/operations · membership_snapshot | `Conversation.membership.snapshot` | `Conversation.membership.snapshot` | `Conversation::membership_snapshot` | options: RequestOptions | MembershipSnapshot | rust node python browser |
| `membership.invitations` | POST /v1/operations · membership_invitations | `Client.membershipInvitations` | `Client.membership_invitations` | `Client::membership_invitations` | input: {after?: string, limit: integer}, options: RequestOptions | InvitationPage | rust node python browser |

#### receipts

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `message.delivered` | POST /v1/operations · message_receipt.delivered | `Conversation.reportDelivered` | `Conversation.report_delivered` | `Conversation::report_delivered` | messageId: string, options: MutationOptions | ReceiptAcknowledgement | rust node python browser |
| `receipt-preferences.get` | POST /v1/operations · receipt_preferences_get | `Conversation.receiptPreferences.get` | `Conversation.receipt_preferences.get` | `Conversation::receipt_preferences` | options: RequestOptions | ReceiptPreferences | rust node python browser |
| `receipt-preferences.set` | POST /v1/operations · receipt_preferences_set | `Conversation.receiptPreferences.set` | `Conversation.receipt_preferences.set` | `Conversation::set_receipt_preferences` | input: {delivery: boolean, read: boolean}, options: MutationOptions | ReceiptPreferences | rust node python browser |

#### calls

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `call.status` | POST /v1/operations · call_status | `Conversation.calls.status` | `Conversation.calls.status` | `Conversation::call_status` | callId: string, options: RequestOptions | Call | rust node python browser |
| `call.release` | POST /v1/operations · call_release | `Conversation.calls.release` | `Conversation.calls.release` | `Conversation::release_call` | callId: string, release: CopiedCallRelease, options: MutationOptions | Call | rust node python browser |
| `phone-leg.status` | POST /v1/operations · sip_status | `Conversation.phoneLegs.status` | `Conversation.phone_legs.status` | `Conversation::phone_leg_status` | sipLegId: string, options: RequestOptions | SipLeg | rust node python browser |
| `phone-leg.release` | POST /v1/operations · sip_release | `Conversation.phoneLegs.release` | `Conversation.phone_legs.release` | `Conversation::release_phone_leg` | sipLegId: string, release: CopiedCallRelease, options: MutationOptions | SipLeg | rust node python browser |

#### conversations

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `conversation.list` | POST /v2/commands · conversation.list | `Client.conversations.list` | `Client.conversations.list` | `Client::list_conversations` | query: {filter: ListFilter, cursor?: string, limit?: integer} (exactly the payload of conversation.list), options: RequestOptions | ConversationListPage {conversations, next_cursor}: the page of the acknowledgement as it is | rust node python browser |

### Trusted administration, records, enrollment, discovery


#### records

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `recording.fetch` | POST /v2/commands · recording.vcon-fetch | `Session.recordings.fetch` | `Session.recordings.fetch` | `Session::fetch_recording` | selector: {uuid?: string, url?: string, contentHash?: string} (uuid or url is required), options: RequestOptions | RecordingDelivery: the recording.vcon-fetched payload, either the record itself or a reference with delivery "url" | rust node python browser |
| `record.redact` | POST /v2/records/{id}/mutations · redact | `AdministrativeClient.records.redact` | `AdministrativeClient.records.redact` | `AdministrativeClient::redact_record` | recordId: string, input: the redact body of contracts/openapi-record-mutations.json, options: MutationOptions | RecordMutationReceipt | rust node python only |
| `record.delete` | POST /v2/records/{id}/mutations · delete | `AdministrativeClient.records.delete` | `AdministrativeClient.records.delete` | `AdministrativeClient::delete_record` | recordId: string, input: the delete body of contracts/openapi-record-mutations.json, options: MutationOptions | RecordMutationReceipt | rust node python only |
| `record.download` | GET /v2/record-references/{token} · downloadRecordReference | `Client.records.download` | `Client.records.download` | `Client::download_record` | reference: RecordingDelivery with delivery "url" (from recording.fetch), options: RequestOptions | bytes with media type | rust node python only |

#### directory

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `transport.discovery` | GET /v2/discovery · canonicalTransportDiscovery | `Client.discoverTransports` | `Client.discover_transports` | `Client::discover_transports` | options: RequestOptions | TransportDiscovery | rust node python browser |

#### enrollment

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `enrollment.claim` | POST /v2/enrollments/{id}/claim · claimEnrollment | `Enrollment.claim` | `Enrollment.claim` | `EnrollmentClient::claim` | enrollmentId: string, input: the claim body of contracts/openapi-enrollment.json, options: RequestOptions | EnrollmentClaim | rust node python browser |

#### tasks

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `task-access.issue` | POST /v1/task-access · issue | `Client.tasks.issueAccess` | `Client.tasks.issue_access` | `Client::issue_task_access` | input: the issue form of TaskAccessRequest (connect_protocol::tasks), options: MutationOptions | TaskAccessResponse | rust node python only |
| `task-access.revoke` | POST /v1/task-access · revoke | `Client.tasks.revokeAccess` | `Client.tasks.revoke_access` | `Client::revoke_task_access` | input: the revoke form of TaskAccessRequest, options: MutationOptions | TaskAccessResponse | rust node python only |

#### administration

| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |
|---|---|---|---|---|---|---|---|
| `credential.issue` | POST /v2/credentials · issueScopedCredential | `AdministrativeClient.credentials.issue` | `AdministrativeClient.credentials.issue` | `AdministrativeClient::issue_scoped_credential` | input: the body of contracts/openapi-provisioning.json issueScopedCredential, options: MutationOptions | ScopedCredential | rust node python only |
| `enrollment.approve` | POST /v2/enrollments · approveEnrollment | `AdministrativeClient.enrollments.approve` | `AdministrativeClient.enrollments.approve` | `AdministrativeClient::approve_enrollment` | input: the body of contracts/openapi-enrollment.json approveEnrollment, options: MutationOptions | EnrollmentApproval | rust node python only |
| `enrollment.revoke` | POST /v2/enrollments/{id}/revoke · revokeEnrollment | `AdministrativeClient.enrollments.revoke` | `AdministrativeClient.enrollments.revoke` | `AdministrativeClient::revoke_enrollment` | enrollmentId: string, options: MutationOptions | EnrollmentRevocation | rust node python only |
| `incoming-contact.list` | POST /v2/incoming-contacts · list | `AdministrativeClient.incomingContacts.list` | `AdministrativeClient.incoming_contacts.list` | `AdministrativeClient::list_incoming_contacts` | input: the list command of contracts/openapi-incoming-contacts.json without its operation id, options: RequestOptions | IncomingContactOutcome | rust node python only |
| `incoming-contact.get` | POST /v2/incoming-contacts · get | `AdministrativeClient.incomingContacts.get` | `AdministrativeClient.incoming_contacts.get` | `AdministrativeClient::incoming_contact` | input: the get command of contracts/openapi-incoming-contacts.json without its operation id, options: RequestOptions | IncomingContactOutcome | rust node python only |
| `incoming-contact.resolve` | POST /v2/incoming-contacts · resolve | `AdministrativeClient.incomingContacts.resolve` | `AdministrativeClient.incoming_contacts.resolve` | `AdministrativeClient::resolve_incoming_contact` | input: the resolve command of contracts/openapi-incoming-contacts.json without its operation id, options: MutationOptions | IncomingContactOutcome | rust node python only |
| `incoming-contact.reject` | POST /v2/incoming-contacts · reject | `AdministrativeClient.incomingContacts.reject` | `AdministrativeClient.incoming_contacts.reject` | `AdministrativeClient::reject_incoming_contact` | input: the reject command of contracts/openapi-incoming-contacts.json without its operation id, options: MutationOptions | IncomingContactOutcome | rust node python only |
| `delegation.issue` | POST /v2/user-delegations · issueUserDelegation | `AdministrativeClient.delegations.issue` | `AdministrativeClient.delegations.issue` | `AdministrativeClient::issue_user_delegation` | input: the body of issueUserDelegation, options: MutationOptions | UserDelegation | rust node python only |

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
<!-- sdk-http-functions:end -->

## Older clients

`ConnectClient` in the `connect-client` crate is the older native Rust client. It uses existing rvoip UCTP/QUIC with
mandatory certificate/hostname verification. The WS parity peer is a test
harness, not this SDK or a TypeScript native package.

The configuration, native exchange lifecycle, typed errors and application
facade have separate modules. Consumers import protocol types from
`connect_client`; they do not need the server or storage crate.

| Method | Result / behavior |
|---|---|
| `open(ClientConfig)` | Verified TLS, required profile and credential-subject binding |
| `resolve(address)` | Scoped durable identity and declared capabilities |
| `contact_pairing_start(request_id, peer_identity_id, expires_at)` | Private one-use native ownership challenge, bounded to ten minutes |
| `contact_pairing_complete(request_id, pairing_id, challenge)` | Intended peer proves possession of its current Connect credential |
| `contact_pairing_revoke(request_id, pairing_id)` | Initiating owner revokes native pairing and completion replay |
| `contact_state(peer_identity_id)` | Current native ownership observation; `sms_consent` remains false |
| `create(request_id, participants)` | Saved conversation, caller included |
| `send(request_id, conversation_id, body)` | Durable `SendReceipt`; not proof of peer processing |
| `history(conversation_id, after, limit)` | Ordered `HistoryPage`; follow next until empty |
| `inbox(cursor, limit, wait_ms)` | Resumable `InboxPage`; at-least-once events |
| `request_status(request_id)` | Accepted saved outcome, Rejected, or NotFound |
| `close_conversation(request_id, conversation_id)` | Blocks new work and ends its live Sessions; history/receipts remain |
| `health()` | Network installation/profile/schema facts |
| `request(Operation)` | Full typed application operation |
| `request_cancelled(operation, token)` | Explicit cancellation; closes physical peer |
| `close()` | Bounded physical-peer shutdown |
| `session_invite/accept/reject/cancel/end/get` | Durable bounded legs under an existing conversation |
| `sip_status/release` | Read an outbound SIP leg, or end the hold on one that another copy of the installation accepted. The server answers the older `sip_dial` and `sip_end` with `unsupported-command` |
| `open_native_audio` | Negotiated PCMU/8 kHz UCTP/QUIC datagram stream |
| `subscribe_native_audio` | Authorized publisher subscription on the same Session |
| `open_native_video` | Separate authenticated PCMU audio and VP8 video streams for an accepted AV Session |
| `subscribe_native_video_participant` | Current-authorized subscription to a named native participant's two publishers |
| `availability_set/get` | Expiring availability and preferred-route hint |
| `context_view` | Authorized 32 KiB conversation projection with provenance and provider-delivery outcomes |
| `artifact_begin/append/finish/get/delete` | Offset-checked, digest-verified reliable transfer operations |

Client requests are serialized per client. Timeout/cancellation closes that
physical peer; reopen it to continue. A transaction might already have committed,
so retain the original logical ID and inputs. The SDK does not silently retry or
mint replacement IDs. `NotFound` is not proof a concurrent uncertain request
cannot still finish. Exact replay and request lookup use current authority.

Configuration timeout is bounded to 1–60,000 ms per exchange (10,000 default).
An inbox wait is at most 5,000 ms. The caller may choose shorter limits; an inbox
wait longer than its deadline predictably returns a timeout. Trust material is
required. This local profile accepts loopback endpoints only. The config's stable
identity metadata does not override the server's authenticated sender; examples
also resolve their own alias and verify its ID before opening their work state.

Persist mutations **before** sending. Persist each business effect, handled event
ID, any pending reply command and cursor atomically in the app's own store.
A restored server snapshot may be older than the app cursor; that is an explicit
error requiring reconciliation, not an instruction to reset app history.

A compiling native example is in the crate's Rust documentation; the runnable
process journey is [packaged review-loop guide](review-loop.md).
Verify them with:

```sh
cargo test --locked -p connect-client --doc
cargo test --locked -p connect-server --test sdk_facade
python3 scripts/check-examples.py
python3 scripts/check-example-recovery.py
```

The deterministic examples prove the transport/recovery interface without
provider keys. Gate 3's native two-peer and native-to-Vapi audio paths are implemented in Rust.
Python and TypeScript expose the control, context, availability, artifact and
bounded PCMU media operations through the native helper. MCP and the installable
skill remain Gate 4.

## Gate 2 interfaces

The Rust client also exposes `provider_status(conversation_id)`. The TypeScript
SDK is in `sdk/typescript`; Python is in `sdk/python/connect_sdk`. Both provide
`NativeClient` through a persistent Rust helper, and a separate loopback
`HttpClient`. They share identities, logical request IDs, outcomes and cursors.
Neither uses WebSocket as a substitute for native QUIC. These are development
sources, not published npm/PyPI packages.

The messaging sample and provider setup instructions are in
[examples/agent-presence](../examples/agent-presence/README.md). Gate 2 requires real Vapi chat and telephone voice in both directions. Reviewed SMS
enrollment, conversation and keyword enforcement have
[entry qualification evidence](connect-pre-gate-4-entry.html). Historical
[task/SMS controls](evidence/gate-4/sms-0737-rehearsal.json) and
[voice-to-chat/SMS continuity](evidence/gate-4/live-voice-continuity.json)
retain their actual tested sources. The frozen dc73996 package and full local
qualification are recorded in the [source reconciliation](evidence/gate-4/final-source-composition.json).
Owner-review repairs are qualified at 709cf82 in the [numbered plan](connect-gate-4-implementation.html).
MCP tools and the installable skill are delivered Gate 4 interfaces;
HTTP/JSON alone is not MCP.

The default [agent installation](AGENT_ACCESS.md) uses one regular revocable
communication credential across its authorized conversations, with optional
owned task tracking. A separate [protected local developer exchange](TASK_ACCESS.md)
supports optional Native/HostSession task grants. The CLI retains the original issuance ID and
exports the bearer into a private file for MCP host setup. It cannot issue
provider-origin grants, and model grants cannot refresh themselves. Native SDK
grant authentication is implemented as described below. It is an optional
narrow mode, not a prerequisite for ordinary communication. The
[actual normal-agent journey](evidence/gate-4/real-model-agent-dc73996.json)
qualifies explicit exact-session continuation at dc73996. Current repair-cycle qualification passes at 709cf82 and is tracked in the [Gate 4 plan](connect-gate-4-implementation.html#G4-021).

Gate 5 adds the [native contact-pairing contract](../contracts/contact-pairing-v1.md)
to Rust, Python/TypeScript native-helper and HTTP clients, the JSON request CLI,
and ordinary identity MCP tools `connect_contact_pairing_start`,
`connect_contact_pairing_complete`, `connect_contact_pairing_revoke` and
`connect_contact_state`. TypeScript uses camelCase convenience names. These
operations require current `resolve` authority and permitted peers; they need
no conversation or optional task. Task-bound invocation intentionally omits them.
Preserve each mutation ID and the start expiry across retries. Return the private
challenge only to the initiating owner; pass it through standard input to the
CLI, never a process argument or diagnostics. A completed pairing proves native
credential possession and supplies no phone ownership, route readiness, membership
or SMS enrollment. Replays recheck current pairing and credential authority.
Source qualification lives in `gate5_contact_interface_parity` and
`sdk/tests/contact_probe.py` / `contact_probe.mjs`; these source tests do not
establish installed-package, actual-model or browser-reference qualification.

## Gate 5 qualified local video interface

Rust's `NativeVideoSession` sends one externally encoded VP8 frame with `send_vp8`
and one 20 ms PCMU frame with `send_pcmu`. `receive` returns identified audio or
validated RTP video packets; `VideoFrameAssembler` reconstructs only complete
bounded encoded frames. Its numeric diagnostics record assembly occupancy,
peaks, expiry and discard counts without media content. Encoding, decoding and
playout belong to the application. The [native example](../examples/native-video/README.md)
uses explicit external FFmpeg tools; generated-media checks acquire no personal
camera or microphone.

Camera and microphone mute independently. `is_ended` observes cancellation and
remote hangup without requiring an application's receive loop. `end` stops owned
local media and bounds reliable connection teardown to five seconds; conversation
history persists. Fatal negotiation timeout/protocol/transport failures disconnect
the physical client because stream-handle state may be uncertain. Reopen with
current authority; an application/profile rejection preserves control access.

The browser entry point exports `BrowserVideoSession`. It negotiates active
duplex audio and VP8 video, enforces the selected capture/send constraints, owns
local/remote preview attachment and releases captured tracks on failure/hangup.
Supplying `inputStream` transfers track ownership; clone tracks first to retain
an application's original source. Numeric codec/decoder diagnostics include
frames, dimensions, packet/byte counts, loss and jitter, excluding SDP and addresses.

These media facades are Rust native QUIC and browser WebRTC interfaces. Python,
TypeScript native-helper, HTTP/JSON and MCP retain their existing control and
PCMU interfaces; they do not acquire a VP8 byte-stream API by importing a browser
facade. The [media contract](../contracts/connect-media-vp8-v1.md) and
[numbered Gate 5 plan](connect-gate-5-implementation.html) distinguish implemented
source interfaces and the exact local decoded, operating and installed qualification.
The [current media proof](evidence/gate-5/complete-installed-284cef1.json) records
all nine clean, impaired and mute conditions under the approved impairment-only
quality policy; physical speaker/display latency remains unmeasured.

Tracked reply consumption is an explicit owner operation, separate from reads,
waits and follow-up sends. The native `consume_reply` task command and the ordinary
MCP `connect_task_consume_reply` tool use the selected task, stable request ID,
received conversation journal event ID and expected task revision. The normal
MCP result wraps the task record as `kind: task` → `kind: record`; optional narrow
grant catalogs do not expose that owner tool. See
[agent access](AGENT_ACCESS.md) for the reply-reference and replay contract.
The newly exposed MCP parity path is qualified at 709cf82 in
[G4-017 repair qualification](connect-gate-4-implementation.html#G4-017).

## Gate 2 telephone call control

Implemented methods are `call_start(request_id, conversation_id, route_id, destination)`,
`call_status(conversation_id, call_id)` and
`call_end(request_id, conversation_id, call_id)`. TypeScript uses camelCase
method names; Python and Rust use snake_case.

They control Vapi telephone calls; they do not carry client audio. New voice
routes restrict destinations and bind a Vapi assistant/phone ID to a conversation.
Voice credentials require an explicit grant; messaging credentials do not gain
voice access. Call receipt replay must not redial, and uncertain creation must
not be automatically repeated. Private provider control URLs remain server-side.

[Voice samples](../examples/agent-presence/voice.md) include persistent request
receipts and inbound setup. The supported Vapi native Telnyx integration provides
the Gate 2 telephone route. The separately tested BYO SIP credential path still
returns Vapi HTTP 400. Connect's own SIP calls are real rvoip SIP connections
inside an accepted Connect Session; they do not reuse Vapi call control.

Carrier origination is an operator concern. `[sip.outbound]` supplies a proxy,
asserted identity and authentication username while referring to a password
environment variable by name. Provider credentials never enter an SDK request,
receipt, journal event, or committed configuration example. A successful local
SIP peer test proves Connect's media path; Telnyx/PSTN is claimed only after the
same path passes live qualification. A wildcard signaling bind requires a
concrete `sip.media_bind_ip` for local RTP allocation; `sip.advertised` and
`sip.media_public` describe public mappings and are never assumed to exist on
the host.
An optional `sip.outbound.registrar_uri` registers the credential trunk before
startup reports ready. rvoip handles refresh and unregister on graceful shutdown;
the Contact identifies the trunk username, separately from caller identity.

Schema 6 preserves call direction, inbound bindings, discovery watermarks and
the credential that requested a call end. End intent survives concurrent polls
and restart; an uncertain end is reconciled by reads rather than blindly repeated.
Dispatch rechecks the requesting credential's current voice authority.

Inbound records appear through the existing inbox after authenticated polling.
Discovery scans bounded updated-time windows with pagination, provider-ID
deduplication and a durable watermark. See the sample for scan limits and delay.
Caller ID is a routing hint, never an authorization grant. Current verification
and live audio results are linked from the Gate 2 implementation checklist.

## Gate 3 native media boundary

`open_native_audio` binds an already accepted durable Session to the stock UCTP
session/connection/stream lifecycle. Audio is PCMU, 8 kHz, mono and 20 ms per
frame. The client owns a peer-global media router and processes unsolicited
`stream.opened` announcements independently from correlated application
requests, so history or artifact control cannot consume media-control events.

When an accepted Session targets an identity with one enabled Vapi phone or connector route,
the initiator's native connection can attach the saved assistant through the
pinned `rvoip-vapi` duplex WebSocket adapter. Connect injects the authorized
bounded context as explicitly untrusted history, records pending/delivered/failed
delivery state, and keeps provider credentials and WebSocket URLs server-side.
Final provider transcripts and bounded end reports are appended as
source-attributed `voice_transcript` and `voice_outcome` context items in the
same durable conversation. Exact replays are idempotent; changed content for a
stable provider reference becomes an explicit source-linked correction. The
bridge drains queued observations on teardown within a two-second deadline.
Missing end reports and detected transcript-event loss produce explicit
`voice_context_status` items attributed to Connect; these are not provider
transcripts or inferred successful outcomes. The
loopback provider test proves PCMU in both directions, restart, and delivery of
the earlier spoken decision to a subsequent assistant Session. The separately
recorded real-account native proof carried three spoken turns over UCTP/QUIC and
Vapi; independent returned-audio qualification and owner browser confirmation are recorded in the [Gate 3 report](evidence/gate-3/acceptance.html).
The [native microphone example](../examples/conversation-client/README.md#native-microphone-and-speaker)
uses optional local audio-device support. Python helper diagnostics inherit
stderr by default, or can be directed to a caller-owned file via the `stderr`
argument, so an unread internal diagnostics pipe cannot stall media.

`sip_dial` and `sip_end` are older commands. The SDKs still have them, but the
server answers them with `unsupported-command`; `sip_status` and `sip_release`
still work. To move a call to a phone, use `connection.replace`, as in
[telephone replacement](developer/telephone-replacement.md). For a phone call
that the server itself starts, intent is stored before signaling. A committed rvoip SIP connection is
registered before it becomes peer-visible, then bound to the durable Session.
Busy, local cancellation, no-answer, restart, and authority loss have stable
terminal outcomes. SIP, WebRTC and native QUIC connections that name the same
accepted Session can be paired through the rvoip media graph. Configured inbound
routes may set `session_id`; when omitted, Connect creates a bounded inbound
Session, and the assistant accepts it with its own credential. A voice route
names no credential, so with a voice route alone the caller gets 403: see
[Gate 3 interfaces](LOCAL_RELEASE.md#gate-3-interfaces). Caller ID and SIP
headers never select a conversation.

The browser entry point uses authenticated WebRTC signaling and does not load
the Node helper or claim browser-native QUIC. The configured WebRTC route accepts
only its selected credential; another valid credential, including a different
grant for the same identity, cannot assume that route's authority. Its HTTP
control facade permits
credentialed CORS only from loopback HTTP origins; webhook-only listeners do
not receive that layer. Microphone acquisition, ICE and signaling are bounded,
and a stream that resolves after its deadline is stopped. The local
interoperability suite proves WebRTC↔native QUIC and WebRTC↔SIP duplex audio.
HTTP/JSON does not carry real-time audio. Artifact operations use bounded base64
chunks on reliable UCTP control and raw authenticated HTTP bytes; limits are 16
MiB per file, 256 MiB per installation and 32 KiB decoded chunks. Blob storage,
current authorization, resume, deletion, expiry and backup/restore are
implemented.

`BrowserVoiceSession.ended` settles after either side ends the leg and microphone
capture stops. Applications should use it to reset their call controls and
detach playback. A server hangup retains the parent conversation; joining again
creates a new bounded Session in that conversation.

Vapi text chat receives the same authorized projection, including final voice
transcripts, through `assistantOverrides.variableValues.connect_context`.
Connect-created assistants include `{{connect_context}}` in their system prompt.
An existing assistant must include that placeholder; the connector checks its
configuration and rejects a context-bearing chat when it is absent. Connect
does not edit an existing assistant's prompt automatically. It submits the
current message separately, with a 10,000-character provider limit. Full context
delivery is journaled before dispatch; a successful response records delivery,
while an interrupted request remains uncertain. Actual model use requires a
separate observed reply. See [Vapi's dynamic-variable guide](https://docs.vapi.ai/chat/quickstart).

For a definite rejected Vapi job, a local administrator may stop the server and use
`connect discard-failed-chat --config OPERATOR_CONFIG --server-config SERVER_CONFIG --job-id JOB_ID`
with the installation's `operator.toml` and `server.toml`. The `provider_status`
operation of the application API lists the jobs of a Conversation with their state.
This records an acknowledgement and retains the failed context selection. It
never retries that job, and cannot discard an uncertain remote outcome. New
work needs a new explicit message and mutation ID.

## Qualified scope and context limits

Gate 3 qualifies local macOS arm64, native PCMU/QUIC, recorded Telnyx SIP/RTP
telephone routes and Chrome host/host UDP ICE. The public browser facade owns
accepted input tracks during negotiation and closes them on failure or hangup.
Native provider hangup reports `media-ended`; it is a terminal media state.
Physical QUIC closure, including credential expiry or Session revocation, reports
a transport error promptly instead of waiting for the audio receive deadline.
Reconnect using a currently authorized credential to continue the Conversation.

Provider context selects up to 1000 newest candidates within a 32 KiB item
budget. Python/TypeScript context-read conveniences default to 100 items;
ordinary MCP `connect_context_view` defaults to 30 when its limit is omitted.
Explicit MCP limits remain 1–100. Omitted sources remain in
authorized history; automatic summaries, pinned-fact retrieval and perfect
ASR/model spelling are not claimed. A voice transcript can render a written
name phonetically; both sources retain their attribution. See the
[continuity evidence](evidence/gate-3/autonomous-continuity.json).

## Native task grants

For optional narrow delegation, use a signed Native invocation grant through
the same UCTP/QUIC task facade.
`ClientConfig::with_task_grant` replaces the parent token; the developer-only
`connect task-access export-native` produces a private language-helper/CLI config.
See [protected installation](TASK_ACCESS.md) for the actual command sequence.

Rust applications can sample metadata through
`application::ApplicationClient::task_diagnostics(task_id, cursors, limit)`. The independent
`connect task-diagnostics` CLI uses the same public application client and an
explicit `ApplicationClientConfig`; a native config is not accepted. See
[task diagnostics](TASK_DIAGNOSTICS.md) for cursor lanes, optional denied sections,
read-only behavior and the distinction between journal observations and current
effect receipts. This convenience does not add a wire command or permission.

Negotiate one explicit task with Rust/Python `negotiate_task(task_id)` or
TypeScript `negotiateTask(taskId)`. Unlike directory capability discovery, this
requires no resolve permission. A matching task record is required before later
task commands. The JSON CLI uses `--task-id`; it retains `--task-address` for
capability discovery under a permitted backing credential.

A Native model grant admits task commands under its current stored binding;
communication uses `TaskCommand::Invoke`. Primitive control, administrator,
raw artifact HTTP and raw media signaling do not inherit parent authority.
Host/provider grants require their own admission. Revocation, expiry, cancellation
and backing-credential changes are checked even on already authenticated peers
and accepted-operation replay. Native media attachment and installed-host/provider
tool behavior have separate evidence and limits in the
[Gate 4 implementation](connect-gate-4-implementation.html).

The Python/TypeScript control helper returns correlated typed errors for both
startup and later requests. Invalid configuration returns `configuration`;
authentication rejection, including grant expiry on an existing peer, returns
`unauthorized`. The Rust client retains the verified UCTP `auth.session` expiry
and rejects expired sessions before dispatch. Expiry after dispatch does not
reclassify an unknown result as a rejection. A transport failure or deadline still returns
`transport-uncertain`: preserve the logical mutation ID and reconcile acceptance.
After fixing configuration or explicitly renewing a grant, close the helper and
create a new client. It never reloads credentials or falls back to an owner token.

Historical Gate 4 owner-review qualification: Runtime 709cf82 passes 42 offline phases, 17 installed checks and 32 actual MCP calls with no errors. Qualification controls d64f1b9 combine the reviewed fixtures at 7bdd534 with all 3 hosted jobs. Local macOS arm64 owner review only; Gate 5, community publication and remote deployment remain separate.

[offline-709cf82](evidence/gate-4/offline-709cf82.json), [package-709cf82](evidence/gate-4/package-709cf82.json), [real-model-agent-709cf82](evidence/gate-4/real-model-agent-709cf82.json), [review-remediation-709cf82](evidence/gate-4/review-remediation-709cf82.json), [qualification-controls-d64f1b9](evidence/gate-4/qualification-controls-d64f1b9.json)

Current Gate 5 local technical qualification is recorded for the unpublished
`284cef1` candidate: [complete installed proof](evidence/gate-5/complete-installed-284cef1.json),
[actual-model evidence composition](evidence/gate-5/actual-model-composition-284cef1.json), and
[six bounded provider compatibility claims](evidence/gate-5/provider-claims-ab843b8.json).
Independent human walkthroughs and final documentation, quality, seal and owner
acceptance remain open. Historical provider receipts do not imply a fresh carrier,
Vapi or account-readiness check on this candidate.


## Gate 5 interfaces and qualification boundary

These APIs have matching source-component and complete installed qualification
on the exact unpublished `284cef1` candidate. All three clean and impaired
60-second media routes and separate 20-second mute scenarios passed. Human
usability, final review and owner acceptance remain required before Gate 5 closes.
Rust supports `browser_binding_for(conversation_id, session_id)`; Python supports
`browser_binding(conversation_id, session_id)` and TypeScript supports
`browserBinding(conversationId, sessionId)`. Omitting both IDs preserves legacy
discovery. Supplying only one is invalid. A selected accepted/ready audio/video
Session must belong to the configured browser pair under current authority.
Discovery does not allocate a media leg or grant permission.

The canonical browser facade borrows an authenticated WSS `BrowserClient`:

```ts
const video = await BrowserVideoSession.open(signedClient, {
  conversationId, sessionId, connectionId, operationId, expectedRevision,
  participantId, audioStreamId, videoStreamId,
});
video.setCameraMuted(true);
video.setMicrophoneMuted(false);
// Receive selection is an explicit signed stream.subscribe operation.
await video.end(endOperationId, currentConnectionRevision);
await video.close();
```

All scope/stream IDs and the initial revision are explicit and snapshotted before
capture. Capture, ICE, offer/answer and sender configuration share one deadline.
The fixed profile is mono Opus audio plus optional VP8 camera. An explicit
`videoCanvas` can supply a canvas with audio-only `inputStream`; the SDK owns its
30fps capture and retires on intrinsic resize. Camera capture keeps native
constraints. Supplied tracks
transfer ownership after validation; clone them to retain a source. Device IDs
stay in capture constraints. The shared client remains caller-owned. `close()`
only retires local capture/worker/peer; `end()` submits one original Connection
end and observes journal status. Repeated identical end calls share one result;
a replacement operation/revision refuses. Failed open exposes original private
SDP/intent through `BrowserVoiceOpenError.savedOffer`; retain it privately and
inspect the original operation under current authorization. No automatic retry,
transport change or replacement mutation is implied. Signaling/playback startup
alone does not prove received or decoded media.

The former `browserBinding` discovery is not a canonical media credential or
signaling owner. See [canonical WebRTC](developer/canonical-webrtc-signaling.md#public-browser-session-api)
for signed configuration, explicit receive selection and qualification scope.

Rust `NativeVideoSession` owns independently bounded PCMU and encoded VP8 media
receivers. It retains a private original binding for receive, subscribe and
teardown; changing public diagnostic ID strings cannot retarget media or cleanup.
Calling `end` through another client rejects before releasing the original
session. `media_diagnostics()` returns a bounded numeric Rust snapshot of local
audio/video channel samples and the shared physical QUIC byte buffer. Video
packets older than 200 ms are discarded before delivery to the SDK caller; sampled
queue depth includes any sender reservations and is not an exact peak.
Encoded media Debug output contains metadata rather than payload bytes.
The native example supplies an independently selected FFmpeg codec; the server
forwards encoded media and does not need FFmpeg. Python/TypeScript control uses
the documented native helper. It does not become an independent native-video
codec API, and tools/HTTP do not carry live camera frames.

Browser `diagnostics()` also retains optional encoder time, packet-send delay,
frame rate and a fixed quality-limit enum when the browser reports them. Missing
observations stay absent; these numbers are separate from remote decoding.

Authenticated `health().readiness.media` optionally reports process-local media
queue, forwarding and QUIC byte-buffer observations. TypeScript exports the
`MediaDiagnostics` types; Python and TypeScript validate the bounded numeric
shape. Older health responses without media remain valid. Queue high-water is
sampled; logarithmic p50/p95 values are bucket upper bounds and may exceed the
exact maximum. QUIC acceptance is local enqueue, not remote delivery. Shared
DATAGRAM byte-buffer eviction and packet age are unobserved, with explicit false
flags. These diagnostics cannot replace independent decoding or end-to-end
latency evidence. See the [wire/media contract](../contracts/connect-media-vp8-v1.md).
